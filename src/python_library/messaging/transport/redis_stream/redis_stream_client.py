import logging
import math
import threading
import time
from collections.abc import Callable, Mapping
from datetime import timedelta
from typing import Any, ClassVar, Self

from redis import Redis
from redis.exceptions import RedisError, ResponseError

from python_library.messaging.protocol.address import Address
from python_library.messaging.redis_url import RedisUrl
from python_library.messaging.transport.stream_client import IStreamClient
from python_library.messaging.transport.stream_entry import StreamEntry

logger = logging.getLogger(__name__)


class RedisStreamClient(IStreamClient):
    """Redis Streams 명령을 모은 redis-py 어댑터. 여러 전송 객체가 하나를 함께 써도 된다.

    주소 하나가 스트림 하나이고, 그룹은 Redis 소비자 그룹이다. 주소 앞에 ``key_prefix``를 붙인 이름을 스트림 키로 쓴다.
    Redis 6.2·Valkey 7.2 이상에서 동작한다. 클러스터는 지원하지 않는다(DLQ로 옮길 때 키 두 개를 한 스크립트에서 쓴다).
    모든 그룹이 처리를 마쳤고 ``retention``보다 오래된 항목은 지운다(``trim()``). 그룹이 없는 주소와 DLQ 주소는 지우지 않는다.
    """

    # XREADGROUP BLOCK은 새 항목에만 깨어나므로, 기다리는 동안 이 간격으로 넘겨받을 항목을 확인한다.
    # claim_idle이 지난 항목을 찾으려고 PEL 전체를 훑는 일도 주소·그룹마다 이 간격(claim_idle이 더 짧으면 claim_idle)에
    # 한 번만 한다. receive마다 훑으면 PEL 크기 × 소비자 수 × 폴링 빈도만큼 서버를 막는다.
    CLAIM_CHECK_INTERVAL: ClassVar[timedelta] = timedelta(seconds=1)
    # 넘겨받을 항목을 찾을 때 스크립트 한 번에 훑는 PEL 항목 수. 클수록 왕복이 줄고 서버를 오래 막는다.
    CLAIM_SCAN_COUNT: ClassVar[int] = 100
    # 처리가 끝난 항목도 디버깅용으로 이 기간만큼 남긴다.
    DEFAULT_RETENTION: ClassVar[timedelta] = timedelta(days=1)
    # fetch가 주소마다 이 간격에 한 번만 trim한다. 보존 기간이 길어 자주 지울 필요가 없고, 그룹 수만큼 XPENDING을 부르므로 매번 하지 않는다.
    TRIM_INTERVAL: ClassVar[timedelta] = timedelta(minutes=1)
    # 그룹을 만든 직후에 주소가 다시 지워질 수 있어(여러 곳에서 delete_address를 부를 때) 이 횟수까지 다시 만든다.
    MAX_GROUP_CREATIONS: ClassVar[int] = 5
    # 그룹 없이 읽는 소비자(inbox, inst 주소)도 Redis에서는 그룹이 있어야 ack와 재시작 복구를 할 수 있어 이 이름으로 읽는다.
    UNGROUPED: ClassVar[str] = "__ungrouped__"
    # release한 항목은 이 이름의 소비자로 넘겨 둔다. 받았던 전달로 다시 touch·release·reject하면 소유자가 달라 무시된다.
    RELEASED_CONSUMER: ClassVar[str] = "__released__"
    _REQUIRED_OPTIONS: ClassVar[dict[str, Any]] = {
        "decode_responses": True,
        "protocol": 2,
    }
    # redis-py 8에만 있는 옵션이라 값을 넘기면 그보다 낮은 버전에서 TypeError가 나므로, 빼서 기본값(True)을 쓰게 한다.
    # False면 XREADGROUP 응답이 RESP2에서도 dict로 바뀌어 읽지 못한다.
    _DEFAULTED_OPTIONS: ClassVar[tuple[str, ...]] = ("legacy_responses",)

    # 전달 횟수와 소유자를 확인한 뒤 바꾸는 동작은 그 사이에 다른 소비자가 넘겨받지 못하도록 스크립트 하나로 실행한다.
    # 전달 횟수는 넘겨받기·재시작 복구마다 오르므로 같은 전달인지 가리는 값으로 쓴다.
    _CURRENT_OWNER: ClassVar[str] = """
local function current_owner(key, group, id, delivery_count, released)
  local pending = redis.call('XPENDING', key, group, id, id, 1)
  if #pending == 0 then return nil end
  local entry = pending[1]
  if entry[4] ~= tonumber(delivery_count) or entry[2] == released then return nil end
  return entry[2]
end
"""

    _TOUCH_SCRIPT: ClassVar[str] = (
        _CURRENT_OWNER
        + """
local owner = current_owner(KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4])
if not owner then return 0 end
-- 지워진 항목은 7.x의 XCLAIM이 PEL에서 빼고 돌려주지 않는다. 6.2는 돌려주므로 XRANGE로 한 번 더 확인한다.
local claimed = redis.call('XCLAIM', KEYS[1], ARGV[1], owner, 0, ARGV[2], 'JUSTID')
if #claimed == 0 or #redis.call('XRANGE', KEYS[1], ARGV[2], ARGV[2]) == 0 then return 0 end
return 1
"""
    )

    # TIME 0은 마지막 전달 시각을 아주 오래전으로 돌려, claim_idle이 얼마든 곧바로 넘겨받을 수 있게 한다.
    # JUSTID라 전달 횟수는 오르지 않고, 다음에 넘겨받을 때 오른다.
    _RELEASE_SCRIPT: ClassVar[str] = (
        _CURRENT_OWNER
        + """
if not current_owner(KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4]) then return 0 end
redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[4], 0, ARGV[2], 'TIME', 0, 'JUSTID')
return 1
"""
    )

    _DISCARD_SCRIPT: ClassVar[str] = (
        _CURRENT_OWNER
        + """
if not current_owner(KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4]) then return 0 end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
return 1
"""
    )

    _DEAD_LETTER_SCRIPT: ClassVar[str] = (
        _CURRENT_OWNER
        + """
if not current_owner(KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4]) then return 0 end
redis.call('XADD', KEYS[2], '*', unpack(ARGV, 5))
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
return 1
"""
    )

    # XREADGROUP로 이 소비자의 PEL을 다시 읽으면 전달 횟수가 오르므로, 오른 값을 같은 스크립트 안에서 XPENDING으로 읽는다.
    _RECOVER_SCRIPT: ClassVar[str] = """
local key, group, consumer = KEYS[1], ARGV[1], ARGV[2]
local reply = redis.call('XREADGROUP', 'GROUP', group, consumer, 'COUNT', ARGV[4], 'STREAMS', key, ARGV[3])
local result = {}
if not reply then return result end
for _, entry in ipairs(reply[1][2]) do
  local id = entry[1]
  if entry[2] then
    local pending = redis.call('XPENDING', key, group, id, id, 1)[1]
    table.insert(result, {id, entry[2], pending[4]})
  else
    redis.call('XACK', key, group, id)
    table.insert(result, {id, false, 0})
  end
end
return result
"""

    # 스크립트가 도는 동안 서버 전체가 멈추므로 PEL을 CLAIM_SCAN_COUNT건씩만 훑고, 다음 시작 위치('(' + 마지막 ID)를 돌려준다.
    # 끝까지 훑었으면 빈 문자열을 돌려준다. ARGV[8]에 소비자 이름을 주면 그 소비자의 PEL만 훑는다.
    # XAUTOCLAIM은 6.2에서 한 번에 훑는 양에 한도가 없고 지워진 항목을 ID 없이 nil로 돌려주어 그 항목이 PEL에 남으므로 쓰지 않는다.
    # 지워진 항목은 7.x의 XCLAIM이 PEL에서 빼고 돌려주지 않으며, 6.2는 돌려주므로 XRANGE로 확인해 ack한다.
    _CLAIM_SCRIPT: ClassVar[str] = """
local key, group, consumer = KEYS[1], ARGV[1], ARGV[2]
local min_idle, start = tonumber(ARGV[3]), ARGV[4]
local count, scan, released = tonumber(ARGV[5]), tonumber(ARGV[6]), ARGV[7]
local pending
if ARGV[8] == '' then
  pending = redis.call('XPENDING', key, group, start, '+', scan)
else
  pending = redis.call('XPENDING', key, group, start, '+', scan, ARGV[8])
end
local result = {}
local last = nil
local stopped = false
for _, entry in ipairs(pending) do
  if #result >= count then
    stopped = true
    break
  end
  local id = entry[1]
  last = id
  -- release한 항목은 claim_idle과 상관없이 넘겨받는다. TIME 0으로 둔 대기 시간도 아주 긴 claim_idle보다는 짧을 수 있다.
  local is_released = entry[2] == released
  if is_released or entry[3] >= min_idle then
    local deliveries = entry[4] + 1
    -- 큰 수를 Lua 숫자로 넘기면 지수 표기로 바뀌어 XCLAIM이 거부하므로 받은 문자열을 그대로 넘긴다.
    local claim_idle_arg = is_released and '0' or ARGV[3]
    local claimed = redis.call('XCLAIM', key, group, consumer, claim_idle_arg, id, 'RETRYCOUNT', deliveries, 'JUSTID')
    if #claimed > 0 then
      local found = redis.call('XRANGE', key, id, id)[1]
      if found then
        table.insert(result, {id, found[2], deliveries})
      else
        redis.call('XACK', key, group, id)
      end
    end
  end
end
if stopped or #pending == scan then return {'(' .. last, result} end
return {'', result}
"""

    # 기준점 계산과 XTRIM 사이에 그룹이 새로 생기면 그 그룹이 받을 항목을 지우게 되므로 스크립트 하나로 실행한다.
    # 그룹의 기준점은 ack하지 않은 가장 오래된 항목, 없으면 마지막으로 전달한 항목의 바로 다음이다. 그 앞은 그 그룹이 모두 ack했다.
    # 시각은 서버 시계(TIME)로 잰다. 항목 ID의 밀리초도 서버가 정하므로 클라이언트 시계가 어긋나도 보존 기간이 맞다.
    # 큰 수를 Lua 숫자 그대로 문자열로 바꾸면 지수 표기가 될 수 있어 string.format('%d')로 쓴다.
    # XTRIM ... ACKED(8.2)는 이 일을 한 번에 하지만 지원 하한(6.2)에 없어 쓰지 않는다.
    _TRIM_SCRIPT: ClassVar[str] = """
local key = KEYS[1]
if redis.call('EXISTS', key) == 0 then return 0 end
local groups = redis.call('XINFO', 'GROUPS', key)
-- 그룹이 없으면 아직 아무도 읽지 않은 주소다. 서비스가 뜨기 전에 보낸 메시지를 지우지 않는다.
if #groups == 0 then return 0 end
local function parse(id)
  local dash = string.find(id, '-', 1, true)
  return tonumber(string.sub(id, 1, dash - 1)), tonumber(string.sub(id, dash + 1))
end
local now = redis.call('TIME')
local min_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) - tonumber(ARGV[1])
local min_seq = 0
for _, info in ipairs(groups) do
  local fields = {}
  for i = 1, #info, 2 do fields[info[i]] = info[i + 1] end
  local ms, seq
  if tonumber(fields['pending']) > 0 then
    ms, seq = parse(redis.call('XPENDING', key, fields['name'])[2])
  else
    ms, seq = parse(fields['last-delivered-id'])
    seq = seq + 1
  end
  if ms < min_ms or (ms == min_ms and seq < min_seq) then
    min_ms, min_seq = ms, seq
  end
end
if min_ms < 0 then return 0 end
return redis.call('XTRIM', key, 'MINID', string.format('%d-%d', min_ms, min_seq))
"""

    def __init__(
        self, redis: Redis, key_prefix: str = "", retention: timedelta | None = None
    ) -> None:
        """``redis``는 ``decode_responses=True``, ``protocol=2``로 만들고 ``legacy_responses``를 끄지 않은 클라이언트여야 한다.

        블로킹 읽기가 ``CLAIM_CHECK_INTERVAL``까지 기다리므로 ``socket_timeout``을 두면 그 두 배 이상이어야 한다.
        ``retention``은 처리가 끝난 항목을 남길 기간이고, ``None``이면 ``DEFAULT_RETENTION``(1일)이다.
        이 조건을 어기거나 ``retention``이 음수면 ``ValueError``를 던진다. 넘겨준 ``redis``는 ``close()``가 닫지 않으므로 만든 쪽이 닫는다.
        """
        retention = self.DEFAULT_RETENTION if retention is None else retention
        if retention < timedelta(0):
            raise ValueError("retention must not be negative")
        connection = redis.get_connection_kwargs()
        if not connection.get("decode_responses"):
            raise ValueError("redis client must be created with decode_responses=True")
        # RESP3는 명령과 스크립트의 응답 형태가 달라 읽는 코드를 따로 두어야 하므로 받지 않는다.
        # redis-py 8부터 protocol을 주지 않으면 RESP3로 붙으므로 2를 명시했는지 확인한다.
        if str(connection.get("protocol")) != "2":
            raise ValueError("redis client must be created with protocol=2 (RESP2)")
        if not connection.get("legacy_responses", True):
            raise ValueError("redis client must not disable legacy_responses")
        # 블로킹 읽기 시간에 네트워크 왕복까지 더해지므로 딱 맞는 값으로는 부족하다. 여유를 두 배로 잡는다.
        socket_timeout = connection.get("socket_timeout")
        if (
            socket_timeout is not None
            and socket_timeout < 2 * self.CLAIM_CHECK_INTERVAL.total_seconds()
        ):
            raise ValueError(
                "socket_timeout must be at least twice CLAIM_CHECK_INTERVAL"
            )
        self._redis = redis
        self._owns_redis = False
        self._key_prefix = key_prefix
        self._touch = redis.register_script(self._TOUCH_SCRIPT)
        self._release = redis.register_script(self._RELEASE_SCRIPT)
        self._discard = redis.register_script(self._DISCARD_SCRIPT)
        self._dead_letter = redis.register_script(self._DEAD_LETTER_SCRIPT)
        self._recover = redis.register_script(self._RECOVER_SCRIPT)
        self._claim = redis.register_script(self._CLAIM_SCRIPT)
        self._trim = redis.register_script(self._TRIM_SCRIPT)
        # XTRIM MINID는 밀리초 단위다. 내림하면 보존 기간보다 일찍 지우므로 올림한다.
        self._retention_ms = math.ceil(retention / timedelta(milliseconds=1))
        self._trim_lock = threading.Lock()
        self._trimmed_at: dict[str, float] = {}
        self._scan_lock = threading.Lock()
        self._scan_started: dict[tuple[str, str, int], float] = {}
        self._scan_cursors: dict[tuple[str, str, int], str] = {}

    @classmethod
    def from_url(
        cls,
        url: str,
        key_prefix: str = "",
        retention: timedelta | None = None,
        **kwargs: Any,
    ) -> Self:
        """``kwargs``는 redis-py ``Redis.from_url``에 넘긴다. ``retention``은 생성자와 같다.

        ``decode_responses``와 ``protocol``은 URL과 ``kwargs``에 있어도 이 클래스가 정한 값으로 덮고, ``legacy_responses``는 무시한다.
        """
        # 풀을 만든 뒤 옵션을 바꾸면 redis-py 8이 RESP3 기준으로 켠 기능과 어긋나 연결이 깨지므로, 만들 때 정한 값으로 만든다.
        options = {
            name: value
            for name, value in kwargs.items()
            if name not in cls._DEFAULTED_OPTIONS
        }
        redis = Redis.from_url(
            RedisUrl.without_options(
                url, {*cls._REQUIRED_OPTIONS, *cls._DEFAULTED_OPTIONS}
            ),
            **{**options, **cls._REQUIRED_OPTIONS},
        )
        try:
            client = cls(redis, key_prefix, retention)
        except ValueError:
            redis.close()
            raise
        client._owns_redis = True
        return client

    def close(self) -> None:
        """``from_url``로 만든 redis-py 클라이언트만 닫는다."""
        if self._owns_redis:
            self._redis.close()

    def append(self, address: str, fields: Mapping[str, str]) -> None:
        # redis-py의 fields 타입은 dict의 키·값 타입이 고정(invariant)이라 dict[str, str]을 받지 못한다.
        encodable: dict[Any, Any] = dict(fields)
        self._redis.xadd(self._key(address), encodable)

    def entries(self, address: str) -> list[dict[str, str]]:
        """주소에 쌓인 필드를 그룹 상태와 상관없이 그대로 돌려준다. 읽을 수 없어 DLQ에 남은 메시지를 확인할 때 쓴다."""
        reply: Any = self._redis.xrange(self._key(address))
        return [dict(fields) for _, fields in reply]

    def trim(self, address: str) -> int:
        """모든 그룹이 처리를 마쳤고 ``retention``보다 오래된 항목을 지우고, 지운 항목 수를 돌려준다.

        한 그룹이라도 ack하지 않았거나 아직 전달받지 않은 항목과 그 뒤의 항목은 남는다. release한 항목도 ack 전이므로 남는다.
        그룹이 없는 주소는 지우지 않는다. 아직 읽기 시작하지 않은 서비스가 받을 메시지이기 때문이다.
        DLQ 주소도 지우지 않는다. 원본을 저장소에서 직접 조회해야 하므로 운영자가 정리한다.
        ``fetch()``가 읽은 뒤에 주소마다 ``TRIM_INTERVAL``에 한 번 부르므로 보통은 직접 부르지 않아도 된다.
        """
        if Address.is_dlq(address):
            return 0
        return int(
            self._trim(keys=[self._key(address)], args=[str(self._retention_ms)])
        )

    def fetch(
        self,
        address: str,
        group: str | None,
        consumer: str,
        max_count: int,
        claim_idle: timedelta,
        wait: timedelta,
    ) -> list[StreamEntry]:
        entries = self._fetch_entries(
            address, group, consumer, max_count, claim_idle, wait
        )
        # 읽은 뒤에 자른다. 먼저 자르면 주소를 처음 읽는 그룹은 아직 그룹이 없어 기준점에 들지 못하고,
        # 다른 그룹이 처리를 마친 항목이 이 그룹이 받기 전에 지워진다.
        self._trim_if_due(address)
        return entries

    def _fetch_entries(
        self,
        address: str,
        group: str | None,
        consumer: str,
        max_count: int,
        claim_idle: timedelta,
        wait: timedelta,
    ) -> list[StreamEntry]:
        # XCLAIM의 min-idle-time은 밀리초 정수다. 내림하면 claim_idle보다 일찍 넘겨받게 되므로 올림한다.
        claim_idle_ms = math.ceil(claim_idle / timedelta(milliseconds=1))
        check_interval = min(claim_idle, self.CLAIM_CHECK_INTERVAL).total_seconds()
        deadline = time.monotonic() + wait.total_seconds()
        while True:
            entries = self._claim_released(address, group, consumer, max_count)
            if len(entries) < max_count:
                entries += self._claim_idle_entries(
                    address,
                    group,
                    consumer,
                    claim_idle_ms,
                    max_count - len(entries),
                    check_interval,
                )
            if len(entries) < max_count:
                entries += self._read_new(
                    address, group, consumer, max_count - len(entries), None
                )
            if entries:
                return entries
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return []
            # BLOCK 0은 무한 대기라서 1밀리초보다 짧게 남아도 1밀리초는 기다린다.
            block_ms = max(1, math.ceil(min(remaining, check_interval) * 1000))
            entries = self._read_new(address, group, consumer, max_count, block_ms)
            if entries:
                return entries

    def recover(
        self,
        address: str,
        group: str | None,
        consumer: str,
        after: str | None,
        max_count: int,
    ) -> list[StreamEntry]:
        return self._run_entries(
            self._recover,
            address,
            group,
            consumer,
            "0" if after is None else after,
            str(max_count),
        )

    def acknowledge(self, address: str, group: str | None, entry_id: str) -> None:
        self._redis.xack(self._key(address), self._group(group), entry_id)

    def touch(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> bool:
        return bool(
            self._run_checked(self._touch, address, group, entry_id, delivery_count)
        )

    def release(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        self._run_checked(self._release, address, group, entry_id, delivery_count)

    def discard(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        self._run_checked(self._discard, address, group, entry_id, delivery_count)

    def dead_letter(
        self,
        address: str,
        group: str | None,
        entry_id: str,
        delivery_count: int,
        dlq_address: str,
        fields: Mapping[str, str],
    ) -> None:
        self._run_checked(
            self._dead_letter,
            address,
            group,
            entry_id,
            delivery_count,
            extra_keys=[self._key(dlq_address)],
            extra_args=[item for pair in fields.items() for item in pair],
        )

    def delete_address(self, address: str) -> None:
        # 그룹과 PEL은 스트림 키에 들어 있어 함께 사라진다. 긴 스트림을 지우는 동안 서버를 막지 않도록 DEL 대신 UNLINK를 쓴다.
        key = self._key(address)
        self._redis.unlink(key)
        with self._trim_lock:
            self._trimmed_at.pop(address, None)
        with self._scan_lock:
            self._scan_started = {
                scan_key: started
                for scan_key, started in self._scan_started.items()
                if scan_key[0] != key
            }
            self._scan_cursors = {
                scan_key: cursor
                for scan_key, cursor in self._scan_cursors.items()
                if scan_key[0] != key
            }

    def _read_new(
        self,
        address: str,
        group: str | None,
        consumer: str,
        count: int,
        block_ms: int | None,
    ) -> list[StreamEntry]:
        key = self._key(address)

        def read(block: int | None) -> Any:
            return self._redis.xreadgroup(
                self._group(group), consumer, {key: ">"}, count=count, block=block
            )

        # 그룹을 다시 만든 뒤에는 기다리지 않고 읽는다. 다시 블로킹하면 receive가 timeout을 넘겨 기다린다.
        reply: Any = self._with_group(
            key, group, lambda: read(block_ms), retry=lambda: read(None)
        )
        if not reply:
            return []
        [[_, entries]] = reply
        return [StreamEntry(entry_id, dict(fields), 1) for entry_id, fields in entries]

    def _claim_released(
        self, address: str, group: str | None, consumer: str, count: int
    ) -> list[StreamEntry]:
        # Redis는 소비자마다 PEL을 따로 두므로 release한 항목만 그 건수만큼의 비용으로 찾는다. 그래서 매번 확인한다.
        entries: list[StreamEntry] = []
        start = "-"
        while start and len(entries) < count:
            found, start = self._claim_entries(
                address,
                group,
                consumer,
                0,
                start,
                count - len(entries),
                self.RELEASED_CONSUMER,
            )
            entries += found
        return entries

    def _claim_idle_entries(
        self,
        address: str,
        group: str | None,
        consumer: str,
        min_idle_ms: int,
        count: int,
        interval: float,
    ) -> list[StreamEntry]:
        # 넘겨받을 항목을 찾을 때까지 PEL을 이어 훑는다. 새 항목을 먼저 읽으면 새 메시지가 계속 들어올 때
        # PEL 뒤쪽의 넘겨받을 항목에 영영 닿지 못한다. 찾은 곳에서 멈추면 다음 호출이 그 뒤부터 곧바로 이어 훑는다.
        # claim_idle이 다른 전송 객체끼리 한 클라이언트를 함께 쓸 때, claim_idle이 긴 쪽의 훑기가 짧은 쪽의 훑기를 막지 않도록 키에 넣는다.
        scan_key = (self._key(address), self._group(group), min_idle_ms)
        start = self._next_scan_start(scan_key, interval)
        while start:
            entries, start = self._claim_entries(
                address, group, consumer, min_idle_ms, start, count
            )
            self._save_scan_cursor(scan_key, start)
            if entries:
                return entries
        return []

    def _trim_if_due(self, address: str) -> None:
        if not self._is_trim_due(address):
            return
        try:
            self.trim(address)
        except RedisError:
            # 읽은 항목은 이미 이 소비자의 PEL에 들어가 있어, 여기서 던지면 claim_idle이 지날 때까지 아무도 처리하지 못한다.
            # 길이 관리는 부가 작업이므로 권한 오류(ACL)든 연결 오류든 로그만 남기고 읽은 항목을 돌려준다.
            logger.warning(
                "failed to trim stream %s", self._key(address), exc_info=True
            )

    def _is_trim_due(self, address: str) -> bool:
        with self._trim_lock:
            now = time.monotonic()
            last = self._trimmed_at.get(address, -math.inf)
            if now - last < self.TRIM_INTERVAL.total_seconds():
                return False
            self._trimmed_at[address] = now
            return True

    def _next_scan_start(self, scan_key: tuple[str, str, int], interval: float) -> str:
        """이어 훑던 위치, 새로 훑을 때가 됐으면 ``"-"``, 아니면 빈 문자열을 돌려준다."""
        with self._scan_lock:
            cursor = self._scan_cursors.get(scan_key)
            if cursor:
                return cursor
            now = time.monotonic()
            if now - self._scan_started.get(scan_key, -math.inf) < interval:
                return ""
            self._scan_started[scan_key] = now
            return "-"

    def _save_scan_cursor(self, scan_key: tuple[str, str, int], cursor: str) -> None:
        # 여러 스레드가 같은 위치를 함께 훑거나 앞선 위치로 되돌려도, XCLAIM이 이미 넘겨받은 항목을 건너뛰므로 다시 훑을 뿐이다.
        with self._scan_lock:
            if cursor:
                self._scan_cursors[scan_key] = cursor
            else:
                self._scan_cursors.pop(scan_key, None)

    def _claim_entries(
        self,
        address: str,
        group: str | None,
        consumer: str,
        min_idle_ms: int,
        start: str,
        count: int,
        only_consumer: str = "",
    ) -> tuple[list[StreamEntry], str]:
        """``start``부터 PEL을 훑어 넘겨받은 항목과 다음 시작 위치를 돌려준다. 끝까지 훑었으면 위치는 빈 문자열이다."""
        key = self._key(address)
        next_start, reply = self._with_group(
            key,
            group,
            lambda: self._claim(
                keys=[key],
                args=[
                    self._group(group),
                    consumer,
                    str(min_idle_ms),
                    start,
                    str(count),
                    str(self.CLAIM_SCAN_COUNT),
                    self.RELEASED_CONSUMER,
                    only_consumer,
                ],
            ),
        )
        return self._to_entries(reply), next_start

    def _key(self, address: str) -> str:
        return self._key_prefix + address

    def _group(self, group: str | None) -> str:
        return self.UNGROUPED if group is None else group

    def _run_checked(
        self,
        script: Callable[..., Any],
        address: str,
        group: str | None,
        entry_id: str,
        delivery_count: int,
        extra_keys: list[str] | None = None,
        extra_args: list[str] | None = None,
    ) -> int:
        try:
            return script(
                keys=[self._key(address), *(extra_keys or [])],
                args=[
                    self._group(group),
                    entry_id,
                    delivery_count,
                    self.RELEASED_CONSUMER,
                    *(extra_args or []),
                ],
            )
        except ResponseError as error:
            # 스트림이나 그룹이 지워졌으면 그 전달도 사라진 것이므로 반영하지 못한 것으로 본다. 다른 오류는 숨기지 않는다.
            if "NOGROUP" not in str(error):
                raise
            return 0

    def _run_entries(
        self,
        script: Callable[..., Any],
        address: str,
        group: str | None,
        consumer: str,
        *args: str,
    ) -> list[StreamEntry]:
        key = self._key(address)
        return self._to_entries(
            self._with_group(
                key,
                group,
                lambda: script(keys=[key], args=[self._group(group), consumer, *args]),
            )
        )

    def _to_entries(self, reply: Any) -> list[StreamEntry]:
        return [
            StreamEntry(
                entry_id,
                dict(zip(fields[::2], fields[1::2], strict=True)) if fields else None,
                delivery_count,
            )
            for entry_id, fields, delivery_count in reply
        ]

    def _with_group[T](
        self,
        key: str,
        group: str | None,
        call: Callable[[], T],
        retry: Callable[[], T] | None = None,
    ) -> T:
        # 그룹은 처음 읽을 때 만든다. 스트림이 지워져 그룹이 없어진 경우에도 같은 방법으로 다시 만든다.
        # Redis 7.0은 블로킹 읽기 중에 스트림이나 그룹이 지워지면 NOGROUP 대신 UNBLOCKED로 알린다.
        for _ in range(self.MAX_GROUP_CREATIONS):
            try:
                return call()
            except ResponseError as error:
                # 6.2는 스크립트 안의 오류 앞에 "ERR Error running script"를 붙이므로 포함 여부로 본다.
                if not any(code in str(error) for code in ("NOGROUP", "UNBLOCKED")):
                    raise
            try:
                # 0부터 만들어야 그룹이 생기기 전에 보낸 메시지도 받는다. 스트림은 남고 그룹만 지워졌어도 새 그룹으로 보고
                # 남은 항목을 처음부터 다시 받는다(계약의 "새 그룹은 처음부터"와 같다. 받는 쪽은 봉투 id로 중복을 거른다).
                self._redis.xgroup_create(
                    key, self._group(group), id="0", mkstream=True
                )
            except ResponseError as error:
                if "BUSYGROUP" not in str(error):
                    raise
            call = call if retry is None else retry
        return call()
