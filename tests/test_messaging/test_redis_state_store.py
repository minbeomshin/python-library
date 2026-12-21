from datetime import timedelta

import pytest
from redis import Redis

from python_library.messaging.store import RedisStateStore

TTL = timedelta(minutes=10)


def test_key_prefix_separates_stores_and_is_hidden_from_scan(redis_url, redis_prefix):
    first = RedisStateStore.from_url(redis_url, key_prefix=redis_prefix + "a:")
    second = RedisStateStore.from_url(redis_url, key_prefix=redis_prefix + "b:")
    try:
        first.put("seen:1", b"x", TTL)

        assert first.scan("seen:") == {"seen:1": b"x"}
        assert second.get("seen:1") is None
        assert second.scan("") == {}
    finally:
        first.close()
        second.close()


def test_key_prefix_with_glob_characters_is_matched_literally(redis_url, redis_prefix):
    store = RedisStateStore.from_url(redis_url, key_prefix=redis_prefix + "*:")
    neighbor = RedisStateStore.from_url(redis_url, key_prefix=redis_prefix + "x:")
    try:
        neighbor.put("seen:1", b"x", TTL)

        assert store.scan("") == {}
    finally:
        store.close()
        neighbor.close()


def test_from_url_forces_bytes_responses(redis_url, redis_prefix):
    separator = "&" if "?" in redis_url else "?"
    store = RedisStateStore.from_url(
        redis_url + separator + "decode_responses=True",
        key_prefix=redis_prefix,
        decode_responses=True,
    )
    try:
        store.put("flow:1", b"\xff\x00", TTL)

        assert store.get("flow:1") == b"\xff\x00"
    finally:
        store.close()


def test_rejects_client_that_decodes_responses(redis_url):
    with Redis.from_url(redis_url, decode_responses=True) as redis:
        with pytest.raises(ValueError):
            RedisStateStore(redis)


def test_scan_decodes_keys_with_client_encoding(redis_url, redis_prefix):
    store = RedisStateStore.from_url(
        redis_url, key_prefix=redis_prefix, encoding="latin-1"
    )
    try:
        store.put("café", b"1", TTL)

        assert store.scan("caf") == {"café": b"1"}
    finally:
        store.close()


def test_scan_skips_keys_it_cannot_decode(redis_url, redis_prefix):
    store = RedisStateStore.from_url(redis_url, key_prefix=redis_prefix)
    try:
        store.put("seen:1", b"1", TTL)
        with Redis.from_url(redis_url) as redis:
            redis.set(redis_prefix.encode() + b"seen:\xff", b"foreign", px=60_000)

        assert store.scan("seen:") == {"seen:1": b"1"}
    finally:
        store.close()


# "ソ"는 shift_jis로 0x83 0x5C다. 뒷 바이트가 백슬래시라 문자 단위로 이스케이프하면 패턴의 다음 바이트를 이스케이프한다.
def test_scan_escapes_glob_bytes_inside_multibyte_characters(redis_url, redis_prefix):
    store = RedisStateStore.from_url(
        redis_url, key_prefix=redis_prefix, encoding="shift_jis"
    )
    try:
        store.put("ソ:1", b"1", TTL)
        store.put("ソ[:1", b"2", TTL)

        assert store.scan("ソ") == {"ソ:1": b"1", "ソ[:1": b"2"}
        assert store.scan("ソ[") == {"ソ[:1": b"2"}
    finally:
        store.close()


# 연결하지 않고 만들 수 있으므로 REDIS_URL 없이 확인한다.
def test_from_url_keeps_unix_socket_path():
    store = RedisStateStore.from_url(
        "unix:///tmp/redis.sock?db=2&decode_responses=True"
    )
    try:
        connection = store._redis.get_connection_kwargs()
        assert connection["path"] == "/tmp/redis.sock"
        assert connection["db"] == 2
        assert not connection["decode_responses"]
    finally:
        store.close()


def test_scan_decodes_keys_with_client_encoding_errors(redis_url, redis_prefix):
    store = RedisStateStore.from_url(
        redis_url, key_prefix=redis_prefix, encoding_errors="surrogateescape"
    )
    try:
        store.put("seen:\udcff", b"1", TTL)

        assert store.scan("seen:") == {"seen:\udcff": b"1"}
    finally:
        store.close()


# 앞 바이트만으로 된 접두사 "\udcc3"(0xC3)은 바이트 패턴으로는 "é"(0xC3 0xA9)에 걸리지만 문자로는 접두사가 아니다.
def test_scan_returns_only_keys_starting_with_prefix_as_text(redis_url, redis_prefix):
    store = RedisStateStore.from_url(
        redis_url, key_prefix=redis_prefix, encoding_errors="surrogateescape"
    )
    try:
        store.put("é", b"1", TTL)

        assert store.scan("\udcc3") == {}
        assert store.scan("é") == {"é": b"1"}
    finally:
        store.close()


@pytest.mark.parametrize("encoding_errors", ["replace", "ignore"])
def test_scan_skips_foreign_keys_with_lossy_encoding_errors(
    redis_url, redis_prefix, encoding_errors
):
    store = RedisStateStore.from_url(
        redis_url, key_prefix=redis_prefix, encoding_errors=encoding_errors
    )
    try:
        store.put("seen:1", b"1", TTL)
        with Redis.from_url(redis_url) as redis:
            redis.set(redis_prefix.encode() + b"seen:\xff", b"foreign", px=60_000)
            redis.set(redis_prefix.encode() + b"seen:\xfe", b"foreign", px=60_000)

        assert store.scan("seen:") == {"seen:1": b"1"}
    finally:
        store.close()


def test_from_url_drops_fragment_like_redis_py():
    store = RedisStateStore.from_url("redis://localhost:6379/0?db=1#fragment")
    try:
        assert store._redis.get_connection_kwargs()["db"] == 1
    finally:
        store.close()
