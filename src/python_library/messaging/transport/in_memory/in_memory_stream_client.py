import bisect
import math
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from typing import ClassVar

from python_library.messaging.protocol import Address
from python_library.messaging.transport.stream_client import IStreamClient
from python_library.messaging.transport.stream_entry import StreamEntry


@dataclass
class _Pending:
    consumer: str
    delivered_at: float
    delivery_count: int = 1
    released: bool = False


@dataclass(frozen=True)
class _Entry:
    fields: dict[str, str]
    appended_at: float


@dataclass
class _Group:
    last_delivered_id: int = 0
    pending: dict[int, _Pending] = field(default_factory=dict)


class InMemoryStreamClient(IStreamClient):
    """여러 전송 객체가 함께 쓰는 메모리 버스. 테스트에서 여러 인스턴스를 흉내 낼 때 쓰고, LOCAL 버스(``LocalBusServer``)가 서버 프로세스 안에 둔다.

    ``clock``은 회수 대기 시간과 보존 기간을 잴 때 쓰는 테스트용 인자다. 가짜 시계를 넣으면 기다리지 않는 receive(``timeout=0``)로 회수를 확인할 수 있다.
    가짜 시계를 움직여도 이미 기다리고 있는 receive는 깨어나지 않는다.
    새 그룹은 주소에 남아 있는 메시지를 처음부터 받는다.
    ``retention``이 ``None``이면 ack한 항목도 지우지 않는다. 테스트에서 주소의 항목을 원본 그대로 확인할 수 있어야 하기 때문이다(``entries()``).
    ``retention``을 주면 모든 그룹이 처리를 마쳤고 ``retention``보다 오래된 항목을 지운다(``trim()``). 규칙은 ``RedisStreamClient``와 같다.
    """

    MIN_WAIT_SECONDS: ClassVar[float] = 0.001
    # fetch가 주소마다 이 간격에 한 번만 trim한다. RedisStreamClient와 같은 값이다.
    TRIM_INTERVAL: ClassVar[timedelta] = timedelta(minutes=1)

    def __init__(
        self,
        clock: Callable[[], float] | None = None,
        retention: timedelta | None = None,
    ) -> None:
        """``retention``이 음수면 ``ValueError``를 던진다."""
        if retention is not None and retention < timedelta(0):
            raise ValueError("retention must not be negative")
        self._clock = time.monotonic if clock is None else clock
        self._retention = retention
        # 넣어 준 시계는 실제 시간과 따로 움직이는 테스트용 가짜 시계로 본다.
        self._real_clock = clock is None
        self._lock = threading.Lock()
        self._conditions: dict[str, threading.Condition] = {}
        self._streams: dict[str, dict[int, _Entry]] = {}
        self._entry_ids: dict[str, list[int]] = {}
        self._groups: dict[str, dict[str | None, _Group]] = {}
        self._trimmed_at: dict[str, float] = {}
        self._last_id = 0

    def append(self, address: str, fields: Mapping[str, str]) -> None:
        with self._lock:
            self._append(address, fields)

    def entries(self, address: str) -> list[dict[str, str]]:
        """주소에 쌓인 필드를 그룹 상태와 상관없이 그대로 돌려준다. 코덱을 거치지 않고 확인할 때 쓴다."""
        with self._lock:
            return [
                dict(entry.fields) for entry in self._streams.get(address, {}).values()
            ]

    def trim(self, address: str) -> int:
        """모든 그룹이 처리를 마쳤고 ``retention``보다 오래된 항목을 지우고, 지운 항목 수를 돌려준다.

        ``retention``이 ``None``이면 아무것도 지우지 않는다. 지우는 규칙은 ``RedisStreamClient.trim()``과 같다.
        한 그룹이라도 ack하지 않았거나 아직 전달받지 않은 항목과 그 뒤의 항목은 남는다. release한 항목도 ack 전이므로 남는다.
        그룹이 없는 주소와 DLQ 주소는 지우지 않는다.
        ``fetch()``가 읽은 뒤에 주소마다 ``TRIM_INTERVAL``에 한 번 부르므로 보통은 직접 부르지 않아도 된다.
        """
        with self._lock:
            return self._trim(address)

    def trim_all(self) -> int:
        """모든 주소를 ``trim()``과 같은 규칙으로 자르고, 지운 항목 수의 합을 돌려준다.

        더 이상 아무도 읽지 않는 주소는 ``fetch()``가 자르지 않으므로, 오래 도는 서버(``LocalBusServer``)가 주기적으로 부른다.
        """
        with self._lock:
            return sum(self._trim(address) for address in self._streams)

    def fetch(
        self,
        address: str,
        group: str | None,
        consumer: str,
        max_count: int,
        claim_idle: timedelta,
        wait: timedelta,
    ) -> list[StreamEntry]:
        deadline = time.monotonic() + wait.total_seconds()
        with self._lock:
            first_state = self._group(address, group)
            while True:
                # 기다리는 사이에 주소가 지워지면 조건 변수와 그룹이 새로 생기므로 깨어날 때마다 다시 찾는다.
                condition = self._condition(address)
                state = self._group(address, group)
                taken = self._take(address, state, consumer, max_count, claim_idle)
                remaining = deadline - time.monotonic()
                if taken or remaining <= 0:
                    # 읽은 뒤에 자른다. 먼저 자르면 주소를 처음 읽는 그룹이 받을 항목을, 다른 그룹이 처리를 마쳤다고 지울 수 있다.
                    self._trim_if_due(address)
                    # 기다리는 사이에 지워진 주소에 그 뒤로 아무것도 오지 않았으면, 이 fetch가 다시 만든 상태를 남기지 않는다.
                    # LOCAL 버스에서는 클라이언트가 죽어도 서버의 대기가 남아 있어, 지운 주소를 되살릴 수 있다.
                    if state is not first_state and address not in self._streams:
                        self._forget(address)
                    return taken
                # 시간이 지나 넘겨받을 수 있게 된 메시지는 append가 깨워 주지 않으므로 그 시점까지만 기다린다.
                # 가짜 시계는 실제 시간이 흘러도 움직이지 않아 그 시점이 오지 않으므로, 실제 시계일 때만 대기를 줄인다.
                until_claimable = self._until_claimable(state, claim_idle)
                if until_claimable is not None and self._real_clock:
                    # 부동소수점 오차로 아직 넘겨받을 수 없는데 남은 시간이 0 이하로 나오면 빈 루프를 돌게 되므로 최솟값을 둔다.
                    remaining = min(
                        remaining, max(until_claimable, self.MIN_WAIT_SECONDS)
                    )
                # Condition.wait는 threading.TIMEOUT_MAX보다 긴 시간을 받으면 OverflowError를 던진다.
                condition.wait(min(remaining, threading.TIMEOUT_MAX))

    def recover(
        self,
        address: str,
        group: str | None,
        consumer: str,
        after: str | None,
        max_count: int,
    ) -> list[StreamEntry]:
        after_id = 0 if after is None else int(after)
        with self._lock:
            state = self._group(address, group)
            own = [
                entry_id
                for entry_id in sorted(state.pending)
                if entry_id > after_id and state.pending[entry_id].consumer == consumer
            ]
            return [
                self._redeliver(address, state, entry_id, consumer)
                for entry_id in own[:max_count]
            ]

    def acknowledge(self, address: str, group: str | None, entry_id: str) -> None:
        with self._lock:
            # 지운 주소의 전달을 늦게 ack해도 그룹이 다시 생기지 않도록 있는 그룹만 찾는다.
            state = self._groups.get(address, {}).get(group)
            if state is not None:
                state.pending.pop(int(entry_id), None)

    def touch(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> bool:
        with self._lock:
            pending = self._current(address, group, int(entry_id), delivery_count)
            if pending is None:
                return False
            pending.delivered_at = self._clock()
            return True

    def release(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        with self._lock:
            pending = self._current(address, group, int(entry_id), delivery_count)
            if pending is not None:
                pending.released = True
                self._condition(address).notify_all()

    def discard(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        with self._lock:
            if self._current(address, group, int(entry_id), delivery_count) is not None:
                del self._group(address, group).pending[int(entry_id)]

    def dead_letter(
        self,
        address: str,
        group: str | None,
        entry_id: str,
        delivery_count: int,
        dlq_address: str,
        fields: Mapping[str, str],
    ) -> None:
        with self._lock:
            if self._current(address, group, int(entry_id), delivery_count) is None:
                return
            self._append(dlq_address, fields)
            del self._group(address, group).pending[int(entry_id)]

    def delete_address(self, address: str) -> None:
        with self._lock:
            self._forget(address)

    def _forget(self, address: str) -> None:
        self._streams.pop(address, None)
        self._entry_ids.pop(address, None)
        self._groups.pop(address, None)
        self._trimmed_at.pop(address, None)
        # 기다리던 fetch가 버린 조건 변수에 남지 않도록 깨워서 새 조건 변수로 옮겨 가게 한다.
        condition = self._conditions.pop(address, None)
        if condition is not None:
            condition.notify_all()

    def _append(self, address: str, fields: Mapping[str, str]) -> None:
        self._last_id += 1
        self._streams.setdefault(address, {})[self._last_id] = _Entry(
            dict(fields), self._clock()
        )
        self._entry_ids.setdefault(address, []).append(self._last_id)
        self._condition(address).notify_all()

    def _condition(self, address: str) -> threading.Condition:
        condition = self._conditions.get(address)
        if condition is None:
            condition = self._conditions[address] = threading.Condition(self._lock)
        return condition

    def _group(self, address: str, group: str | None) -> _Group:
        return self._groups.setdefault(address, {}).setdefault(group, _Group())

    def _current(
        self, address: str, group: str | None, entry_id: int, delivery_count: int
    ) -> _Pending | None:
        # release한 전달은 이미 그룹에 돌려준 것이므로, 그 뒤의 touch, release, reject는 아무것도 하지 않는다.
        state = self._groups.get(address, {}).get(group)
        pending = None if state is None else state.pending.get(entry_id)
        if (
            pending is None
            or pending.delivery_count != delivery_count
            or pending.released
        ):
            return None
        return pending

    def _take(
        self,
        address: str,
        state: _Group,
        consumer: str,
        max_count: int,
        claim_idle: timedelta,
    ) -> list[StreamEntry]:
        now = self._clock()
        claimable = [
            entry_id
            for entry_id, pending in sorted(state.pending.items())
            if pending.released
            or pending.delivered_at + claim_idle.total_seconds() <= now
        ]
        taken = [
            self._redeliver(address, state, entry_id, consumer)
            for entry_id in claimable[:max_count]
        ]

        entry_ids = self._entry_ids.get(address, [])
        start = bisect.bisect_right(entry_ids, state.last_delivered_id)
        for entry_id in entry_ids[start : start + max_count - len(taken)]:
            state.last_delivered_id = entry_id
            state.pending[entry_id] = _Pending(consumer, now)
            taken.append(
                StreamEntry(str(entry_id), self._streams[address][entry_id].fields, 1)
            )

        return taken

    def _redeliver(
        self, address: str, state: _Group, entry_id: int, consumer: str
    ) -> StreamEntry:
        delivery_count = state.pending[entry_id].delivery_count + 1
        state.pending[entry_id] = _Pending(consumer, self._clock(), delivery_count)
        return StreamEntry(
            str(entry_id), self._streams[address][entry_id].fields, delivery_count
        )

    def _trim_if_due(self, address: str) -> None:
        now = self._clock()
        if now - self._trimmed_at.get(address, -math.inf) < (
            self.TRIM_INTERVAL.total_seconds()
        ):
            return
        self._trimmed_at[address] = now
        self._trim(address)

    def _trim(self, address: str) -> int:
        if self._retention is None or Address.is_dlq(address):
            return 0
        groups = self._groups.get(address, {}).values()
        # 그룹이 없으면 아직 아무도 읽지 않은 주소다. 서비스가 뜨기 전에 보낸 메시지를 지우지 않는다.
        if not groups:
            return 0
        # 그룹마다 ack하지 않은 가장 오래된 항목, 없으면 마지막으로 전달한 항목의 다음이 기준점이다.
        keep_from = min(
            min(state.pending) if state.pending else state.last_delivered_id + 1
            for state in groups
        )
        cutoff = self._clock() - self._retention.total_seconds()
        stream = self._streams.get(address, {})
        entry_ids = self._entry_ids.get(address, [])
        removed = 0
        # 항목 ID와 추가 시각은 함께 늘어나므로 앞에서부터 조건이 깨질 때까지만 지운다.
        for entry_id in entry_ids:
            if entry_id >= keep_from or stream[entry_id].appended_at >= cutoff:
                break
            del stream[entry_id]
            removed += 1
        del entry_ids[:removed]
        return removed

    # _take와 같은 식(delivered_at + claim_idle)으로 계산해야 경계에서 두 판단이 어긋나지 않는다.
    def _until_claimable(self, state: _Group, claim_idle: timedelta) -> float | None:
        if not state.pending:
            return None
        earliest = min(pending.delivered_at for pending in state.pending.values())
        return earliest + claim_idle.total_seconds() - self._clock()
