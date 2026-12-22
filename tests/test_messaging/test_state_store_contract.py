from datetime import timedelta

import pytest

LONG_TTL = timedelta(minutes=10)


def test_get_returns_put_value_and_put_overwrites(state_store_harness):
    store = state_store_harness.store

    store.put("flow:1", b"started", LONG_TTL)
    store.put("flow:1", b"done", LONG_TTL)

    assert store.get("flow:1") == b"done"
    assert store.get("flow:2") is None


def test_key_disappears_from_get_and_scan_after_ttl(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("seen:a", b"1", ttl)
    store.put("seen:b", b"2", LONG_TTL)

    state_store_harness.pass_ttl(ttl)

    assert store.get("seen:a") is None
    assert store.scan("seen:") == {"seen:b": b"2"}


def test_put_replaces_ttl(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("heartbeat:a", b"1", ttl)

    store.put("heartbeat:a", b"2", LONG_TTL)
    state_store_harness.pass_ttl(ttl)

    assert store.get("heartbeat:a") == b"2"


def test_put_if_absent_keeps_live_value(state_store_harness):
    store = state_store_harness.store

    assert store.put_if_absent("port:8000", b"owner-a", LONG_TTL) is True
    assert store.put_if_absent("port:8000", b"owner-b", LONG_TTL) is False
    assert store.get("port:8000") == b"owner-a"


def test_put_if_absent_does_not_extend_live_ttl(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("port:8000", b"owner-a", ttl)

    store.put_if_absent("port:8000", b"owner-b", LONG_TTL)
    state_store_harness.pass_ttl(ttl)

    assert store.get("port:8000") is None


def test_put_if_absent_writes_over_expired_key(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("port:8000", b"owner-a", ttl)
    state_store_harness.pass_ttl(ttl)

    assert store.put_if_absent("port:8000", b"owner-b", LONG_TTL) is True
    assert store.get("port:8000") == b"owner-b"


def test_delete_removes_key_and_ignores_missing(state_store_harness):
    store = state_store_harness.store
    store.put("flow:1", b"x", LONG_TTL)

    store.delete("flow:1")
    store.delete("flow:1")

    assert store.get("flow:1") is None
    assert store.put_if_absent("flow:1", b"y", LONG_TTL) is True


def test_delete_if_equals_removes_only_matching_value(state_store_harness):
    store = state_store_harness.store
    store.put("port:8000", b"owner-a", LONG_TTL)

    assert store.delete_if_equals("port:8000", b"owner-b") is False
    assert store.get("port:8000") == b"owner-a"
    assert store.delete_if_equals("port:8000", b"owner-a") is True
    assert store.get("port:8000") is None
    assert store.delete_if_equals("port:8000", b"owner-a") is False


# 예약이 만료된 뒤 다른 쪽이 다시 잡은 키를 원래 주인이 풀지 못해야 한다.
def test_delete_if_equals_keeps_key_taken_over_after_expiry(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put_if_absent("port:8000", b"owner-a", ttl)
    state_store_harness.pass_ttl(ttl)
    store.put_if_absent("port:8000", b"owner-b", LONG_TTL)

    assert store.delete_if_equals("port:8000", b"owner-a") is False
    assert store.get("port:8000") == b"owner-b"


def test_delete_if_equals_returns_false_for_expired_key(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("port:8000", b"owner-a", ttl)
    state_store_harness.pass_ttl(ttl)

    assert store.delete_if_equals("port:8000", b"owner-a") is False


def test_refresh_if_equals_extends_only_matching_value(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("port:8000", b"owner-a", ttl)
    store.put("port:8001", b"owner-a", ttl)

    assert store.refresh_if_equals("port:8000", b"owner-a", LONG_TTL) is True
    assert store.refresh_if_equals("port:8001", b"owner-b", LONG_TTL) is False
    state_store_harness.pass_ttl(ttl)

    assert store.get("port:8000") == b"owner-a"
    assert store.get("port:8001") is None


def test_refresh_if_equals_can_shorten_ttl(state_store_harness):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("port:8000", b"owner-a", LONG_TTL)

    assert store.refresh_if_equals("port:8000", b"owner-a", ttl) is True
    state_store_harness.pass_ttl(ttl)

    assert store.get("port:8000") is None


def test_refresh_if_equals_does_not_revive_missing_or_expired_key(
    state_store_harness,
):
    store = state_store_harness.store
    ttl = state_store_harness.short_ttl
    store.put("port:8000", b"owner-a", ttl)
    state_store_harness.pass_ttl(ttl)

    assert store.refresh_if_equals("port:8000", b"owner-a", LONG_TTL) is False
    assert store.refresh_if_equals("port:8001", b"owner-a", LONG_TTL) is False
    assert store.get("port:8000") is None
    assert store.get("port:8001") is None


def test_scan_returns_only_keys_starting_with_prefix(state_store_harness):
    store = state_store_harness.store
    for key in ("member:a", "member:b", "members", "other:member:c"):
        store.put(key, key.encode(), LONG_TTL)

    assert store.scan("member:") == {"member:a": b"member:a", "member:b": b"member:b"}
    assert store.scan("nothing:") == {}


@pytest.mark.parametrize(
    "prefix",
    ["a*", "a?", "a[b]", "a\\", "a\\*"],
    ids=["star", "question", "bracket", "backslash", "backslash_star"],
)
def test_scan_treats_glob_characters_in_prefix_literally(state_store_harness, prefix):
    store = state_store_harness.store
    # 이스케이프하지 않으면 glob으로 해석돼 함께 걸리는 키들
    for key in ("ab:1", "a*:1", "a?:1", "a[b]:1", "ab]:1", "a\\:1", "a\\*:1", "a\\b:1"):
        store.put(key, b"v", LONG_TTL)

    assert set(store.scan(prefix)) == {
        key
        for key in ("a*:1", "a?:1", "a[b]:1", "a\\:1", "a\\*:1", "a\\b:1")
        if key.startswith(prefix)
    }


def test_scan_returns_many_keys(state_store_harness):
    store = state_store_harness.store
    keys = {f"seen:{index}" for index in range(2500)}
    for key in keys:
        store.put(key, b"1", LONG_TTL)

    assert set(store.scan("seen:")) == keys


@pytest.mark.parametrize("ttl", [timedelta(0), timedelta(milliseconds=-1)])
def test_non_positive_ttl_is_rejected(state_store_harness, ttl):
    store = state_store_harness.store

    with pytest.raises(ValueError):
        store.put("flow:1", b"x", ttl)
    with pytest.raises(ValueError):
        store.put_if_absent("flow:1", b"x", ttl)
    assert store.get("flow:1") is None
    store.put("flow:2", b"x", LONG_TTL)
    with pytest.raises(ValueError):
        store.refresh_if_equals("flow:2", b"x", ttl)
    assert store.get("flow:2") == b"x"


# 밀리초로 내림하면 0이 되어 Redis가 거부하거나 곧바로 사라진다.
def test_sub_millisecond_ttl_is_rounded_up(state_store_harness):
    store = state_store_harness.store

    store.put("flow:1", b"x", timedelta(microseconds=1))
    assert store.put_if_absent("flow:2", b"x", timedelta(microseconds=1)) is True
    store.put("flow:3", b"x", LONG_TTL)
    assert store.refresh_if_equals("flow:3", b"x", timedelta(microseconds=1)) is True
