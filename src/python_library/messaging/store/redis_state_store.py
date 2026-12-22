from datetime import timedelta
from typing import Any, ClassVar, Self

from redis import Redis

from python_library.messaging.redis_url import RedisUrl
from python_library.messaging.store.state_store import IStateStore
from python_library.messaging.store.state_ttl import StateTtl


class RedisStateStore(IStateStore):
    """redis-py 어댑터. 여러 스레드가 함께 써도 된다(redis-py 클라이언트가 커넥션 풀을 둔다).

    키 앞에 ``key_prefix``를 붙인 이름을 Redis 키로 쓴다. ``scan``은 ``SCAN MATCH``로 키를 찾고 ``MGET``으로 값을 읽는다.
    ``scan``은 클라이언트의 ``encoding``으로 디코딩되지 않는 키(다른 프로그램이 쓴 바이너리 키 등)를 건너뛴다.
    단일 서버만 지원한다(클러스터에서는 ``SCAN``이 노드 하나만 훑는다).
    """

    # SCAN은 MATCH와 상관없이 키 공간 전체를 훑으므로, 한 번에 많이 훑어 왕복을 줄인다. 클수록 서버를 오래 막는다.
    SCAN_COUNT: ClassVar[int] = 1000
    # 값이 bytes라 응답을 문자열로 바꾸지 않아야 한다.
    _REQUIRED_OPTIONS: ClassVar[dict[str, Any]] = {"decode_responses": False}
    # 백슬래시도 이스케이프해야 키에 든 백슬래시가 그다음 문자를 이스케이프하지 않는다.
    _GLOB_SPECIALS: ClassVar[bytes] = b"\\*?[]"
    # 값을 읽어 비교하고 바꾸는 사이에 키가 만료되어 다른 쪽이 다시 잡을 수 있으므로 스크립트 하나로 실행한다.
    _DELETE_IF_EQUALS_SCRIPT: ClassVar[str] = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
"""
    _REFRESH_IF_EQUALS_SCRIPT: ClassVar[str] = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
"""

    def __init__(self, redis: Redis, key_prefix: str = "") -> None:
        """``redis``는 ``decode_responses=False``(기본값)로 만든 클라이언트여야 하고, 아니면 ``ValueError``를 던진다.

        넘겨준 ``redis``는 ``close()``가 닫지 않으므로 만든 쪽이 닫는다.
        """
        if redis.get_connection_kwargs().get("decode_responses"):
            raise ValueError("redis client must be created with decode_responses=False")
        self._redis = redis
        # redis-py가 키를 쓸 때 쓰는 인코더. scan의 패턴도 같은 바이트로 만들고, 돌려받은 키도 같은 인코딩으로 되돌린다.
        self._encoder = redis.get_encoder()
        self._owns_redis = False
        self._key_prefix = key_prefix
        self._delete_if_equals = redis.register_script(self._DELETE_IF_EQUALS_SCRIPT)
        self._refresh_if_equals = redis.register_script(self._REFRESH_IF_EQUALS_SCRIPT)

    @classmethod
    def from_url(cls, url: str, key_prefix: str = "", **kwargs: Any) -> Self:
        """``kwargs``는 redis-py ``Redis.from_url``에 넘긴다. ``decode_responses``는 URL과 ``kwargs``에 있어도 ``False``로 덮는다."""
        redis = Redis.from_url(
            RedisUrl.without_options(url, cls._REQUIRED_OPTIONS.keys()),
            **{**kwargs, **cls._REQUIRED_OPTIONS},
        )
        store = cls(redis, key_prefix)
        store._owns_redis = True
        return store

    def close(self) -> None:
        """``from_url``로 만든 redis-py 클라이언트만 닫는다."""
        if self._owns_redis:
            self._redis.close()

    def put(self, key: str, value: bytes, ttl: timedelta) -> None:
        self._redis.set(self._key(key), value, px=StateTtl.to_milliseconds(ttl))

    def put_if_absent(self, key: str, value: bytes, ttl: timedelta) -> bool:
        written = self._redis.set(
            self._key(key), value, px=StateTtl.to_milliseconds(ttl), nx=True
        )
        return bool(written)

    def get(self, key: str) -> bytes | None:
        value: Any = self._redis.get(self._key(key))
        return value

    def delete(self, key: str) -> None:
        self._redis.delete(self._key(key))

    def delete_if_equals(self, key: str, value: bytes) -> bool:
        deleted: Any = self._delete_if_equals(keys=[self._key(key)], args=[value])
        return bool(deleted)

    def refresh_if_equals(self, key: str, value: bytes, ttl: timedelta) -> bool:
        refreshed: Any = self._refresh_if_equals(
            keys=[self._key(key)], args=[value, StateTtl.to_milliseconds(ttl)]
        )
        return bool(refreshed)

    def scan(self, prefix: str) -> dict[str, bytes]:
        full_prefix = self._key(prefix)
        # Redis는 패턴을 바이트로 맞춘다. 문자 단위로 이스케이프하면 여러 바이트 인코딩(shift_jis 등)에서
        # 문자의 뒷 바이트가 glob 특수문자(0x5C 등)여도 이스케이프되지 않으므로, 인코딩한 뒤 바이트 단위로 이스케이프한다.
        pattern = self._escape_glob(self._encode(full_prefix)) + b"*"
        found: dict[str, bytes] = {}
        cursor = 0
        while True:
            reply: Any = self._redis.scan(cursor, match=pattern, count=self.SCAN_COUNT)
            cursor, keys = reply
            if keys:
                values: Any = self._redis.mget(keys)
                for raw_key, value in zip(keys, values, strict=True):
                    # SCAN과 MGET 사이에 만료되거나 지워진 키는 None이 온다.
                    key = self._decode_key(raw_key)
                    # 바이트로는 접두사가 맞아도 문자로는 아닐 수 있다(encoding_errors가 strict가 아니면
                    # 한 글자의 앞 바이트만으로 된 접두사가 그 글자로 시작하는 키에 걸린다).
                    if (
                        value is not None
                        and key is not None
                        and key.startswith(full_prefix)
                    ):
                        found[key[len(self._key_prefix) :]] = value
            if cursor == 0:
                return found

    def _key(self, key: str) -> str:
        return self._key_prefix + key

    def _encode(self, text: str) -> bytes:
        # redis-py가 str 키를 인코딩하는 방식과 같다.
        return text.encode(self._encoder.encoding, self._encoder.encoding_errors)

    def _decode_key(self, raw_key: bytes) -> str | None:
        """이 저장소가 쓸 수 있는 키, 즉 다시 인코딩하면 같은 바이트가 되는 키만 돌려준다.

        다른 프로그램이 같은 접두사 아래에 쓴 키는 디코딩되지 않거나(strict), 깨진 이름으로 디코딩된다(replace, ignore).
        그런 키 하나 때문에 scan 전체가 실패하거나 다른 키의 값을 덮어쓰지 않도록 건너뛴다.
        """
        try:
            key = raw_key.decode(self._encoder.encoding, self._encoder.encoding_errors)
            return key if self._encode(key) == raw_key else None
        except UnicodeError:
            return None

    @classmethod
    def _escape_glob(cls, pattern: bytes) -> bytes:
        escaped = bytearray()
        for byte in pattern:
            if byte in cls._GLOB_SPECIALS:
                escaped += b"\\"
            escaped.append(byte)
        return bytes(escaped)
