import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

from python_library.messaging.store.state_store import IStateStore
from python_library.messaging.store.state_ttl import StateTtl


@dataclass(frozen=True)
class _Entry:
    value: bytes
    expires_at: float


class InMemoryStateStore(IStateStore):
    """테스트용 메모리 저장소. 여러 스레드가 함께 써도 된다.

    ``clock``은 만료를 잴 때 쓰는 초 단위 시계다. 가짜 시계를 넣으면 만료를 기다리지 않고 확인할 수 있다.
    만료된 키는 읽거나 훑을 때 지운다.
    """

    def __init__(self, clock: Callable[[], float] | None = None) -> None:
        self._clock = time.monotonic if clock is None else clock
        self._lock = threading.Lock()
        self._entries: dict[str, _Entry] = {}

    def put(self, key: str, value: bytes, ttl: timedelta) -> None:
        expires_at = self._expires_at(ttl)
        with self._lock:
            self._entries[key] = _Entry(value, expires_at)

    def put_if_absent(self, key: str, value: bytes, ttl: timedelta) -> bool:
        expires_at = self._expires_at(ttl)
        with self._lock:
            if self._live(key) is not None:
                return False
            self._entries[key] = _Entry(value, expires_at)
            return True

    def get(self, key: str) -> bytes | None:
        with self._lock:
            entry = self._live(key)
            return None if entry is None else entry.value

    def delete(self, key: str) -> None:
        with self._lock:
            self._entries.pop(key, None)

    def delete_if_equals(self, key: str, value: bytes) -> bool:
        with self._lock:
            entry = self._live(key)
            if entry is None or entry.value != value:
                return False
            del self._entries[key]
            return True

    def refresh_if_equals(self, key: str, value: bytes, ttl: timedelta) -> bool:
        expires_at = self._expires_at(ttl)
        with self._lock:
            entry = self._live(key)
            if entry is None or entry.value != value:
                return False
            self._entries[key] = _Entry(value, expires_at)
            return True

    def scan(self, prefix: str) -> dict[str, bytes]:
        with self._lock:
            # 순회 중에 지우면 dict 크기가 바뀌므로 키 목록을 먼저 복사한다.
            keys = [key for key in self._entries if key.startswith(prefix)]
            found: dict[str, bytes] = {}
            for key in keys:
                entry = self._live(key)
                if entry is not None:
                    found[key] = entry.value
            return found

    def _expires_at(self, ttl: timedelta) -> float:
        return self._clock() + StateTtl.to_milliseconds(ttl) / 1000

    def _live(self, key: str) -> _Entry | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        # Redis도 TTL이 다 된 시점부터 키를 없는 것으로 본다.
        if entry.expires_at <= self._clock():
            del self._entries[key]
            return None
        return entry
