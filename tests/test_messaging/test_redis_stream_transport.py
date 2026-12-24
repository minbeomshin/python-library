import inspect
import multiprocessing
import threading
import time
from datetime import timedelta
from typing import cast

import pytest
from redis import Redis
from redis.exceptions import ResponseError

from python_library.messaging.protocol import Address
from python_library.messaging.transport import (
    ITransport,
    RedisStreamClient,
    RedisStreamTransportInfoFactory,
    TransportFactory,
)

ADDRESS = Address.command("greeter")
GROUP = "greeter"
NO_WAIT = timedelta(0)
CLAIM_IDLE = timedelta(milliseconds=300)
CLAIM_IDLE_MARGIN = timedelta(milliseconds=50)


def _transport(
    client: RedisStreamClient, consumer: str, claim_idle: timedelta = CLAIM_IDLE
) -> ITransport:
    factory = TransportFactory(RedisStreamTransportInfoFactory(client), claim_idle)
    return factory.create_transport(consumer)


def _ids(deliveries):
    return [delivery.envelope.id for delivery in deliveries]


def _receive_then_hang(url: str, prefix: str, consumer: str, received) -> None:
    transport = _transport(RedisStreamClient.from_url(url, key_prefix=prefix), consumer)
    if transport.receive(ADDRESS, GROUP, 10, timedelta(seconds=5)):
        received.set()
    time.sleep(60)


def test_waiting_receive_returns_when_message_becomes_claimable(
    redis_client, make_message
):
    crashed = _transport(redis_client, "greeter/host-a/0")
    survivor = _transport(redis_client, "greeter/host-b/0")
    message = make_message()
    crashed.send(ADDRESS, message)
    crashed.receive(ADDRESS, GROUP, 10, NO_WAIT)

    started = time.monotonic()
    deliveries = survivor.receive(ADDRESS, GROUP, 10, timedelta(seconds=10))

    assert _ids(deliveries) == [message.envelope.id]
    assert time.monotonic() - started < 5


@pytest.mark.parametrize(
    "next_consumer",
    ["greeter/host-b/0", "greeter/host-a/0"],
    ids=["other", "restarted"],
)
def test_message_survives_consumer_killed_while_processing(
    redis_url, redis_prefix, redis_client, make_message, next_consumer
):
    message = make_message()
    _transport(redis_client, "client/host-c/0").send(ADDRESS, message)
    context = multiprocessing.get_context("spawn")
    received = context.Event()
    worker = context.Process(
        target=_receive_then_hang,
        args=(redis_url, redis_prefix, "greeter/host-a/0", received),
    )
    worker.start()
    try:
        assert received.wait(timeout=30)
    finally:
        worker.kill()
        worker.join()

    after_kill = _transport(redis_client, next_consumer)
    deliveries = after_kill.receive(ADDRESS, GROUP, 10, timedelta(seconds=5))

    assert _ids(deliveries) == [message.envelope.id]
    assert deliveries[0].envelope.attempt == 2


def test_entry_deleted_while_pending_is_dropped_instead_of_claimed_forever(
    redis_url, redis_prefix, redis_client, make_message
):
    crashed = _transport(redis_client, "greeter/host-a/0")
    survivor = _transport(redis_client, "greeter/host-b/0")
    deleted, kept = make_message("deleted"), make_message("kept")
    crashed.send(ADDRESS, deleted)
    crashed.send(ADDRESS, kept)
    first, _ = crashed.receive(ADDRESS, GROUP, 10, NO_WAIT)
    key = redis_prefix + ADDRESS
    with Redis.from_url(redis_url, decode_responses=True) as redis:
        redis.xdel(key, first.receipt.rsplit("/", 1)[0])
        time.sleep((CLAIM_IDLE + CLAIM_IDLE_MARGIN).total_seconds())

        [claimed] = survivor.receive(ADDRESS, GROUP, 10, NO_WAIT)
        survivor.ack(claimed)

        assert claimed.envelope.id == kept.envelope.id
        assert redis.xpending(key, GROUP)["pending"] == 0


class _SmallScanClient(RedisStreamClient):
    # PEL을 여러 번에 나눠 훑는 경우를 적은 메시지로 만들기 위해 한 번에 훑는 양을 줄인다.
    CLAIM_SCAN_COUNT = 5


@pytest.fixture
def small_scan_client(redis_url, redis_prefix):
    client = _SmallScanClient.from_url(redis_url, key_prefix=redis_prefix)
    yield client
    client.close()


def _stall_behind_busy_entries(client, make_message, claim_idle):
    """PEL 앞쪽은 처리 중(touch)이고 맨 뒤 하나만 넘겨받을 수 있는 상태를 만들고, 그 메시지를 돌려준다."""
    crashed = _transport(client, "greeter/host-a/0", claim_idle)
    for i in range(_SmallScanClient.CLAIM_SCAN_COUNT * 4):
        crashed.send(ADDRESS, make_message(str(i)))
    *busy, stalled = crashed.receive(ADDRESS, GROUP, 100, NO_WAIT)
    time.sleep((claim_idle + CLAIM_IDLE_MARGIN).total_seconds())
    for delivery in busy:
        assert crashed.touch(delivery)
    return stalled


# 스크립트 한 번에 PEL을 CLAIM_SCAN_COUNT건씩만 훑는다. 넘겨받을 항목이 그 뒤에 있어도 기다리지 않는 receive 한 번으로 찾아야 한다.
def test_claimable_entry_behind_long_pending_list_is_claimed_without_waiting(
    small_scan_client, make_message
):
    claim_idle = timedelta(seconds=1)
    stalled = _stall_behind_busy_entries(small_scan_client, make_message, claim_idle)
    survivor = _transport(small_scan_client, "greeter/host-b/0", claim_idle)

    [claimed] = survivor.receive(ADDRESS, GROUP, 1, NO_WAIT)

    assert claimed.envelope.id == stalled.envelope.id
    assert claimed.envelope.attempt == 2


# 새 메시지부터 돌려주면 새 메시지가 계속 들어오는 동안 PEL 뒤쪽의 넘겨받을 항목에 영영 닿지 못한다.
def test_claimable_entry_behind_long_pending_list_comes_before_new_messages(
    small_scan_client, make_message
):
    claim_idle = timedelta(seconds=1)
    stalled = _stall_behind_busy_entries(small_scan_client, make_message, claim_idle)
    survivor = _transport(small_scan_client, "greeter/host-b/0", claim_idle)
    survivor.send(ADDRESS, make_message("new"))

    [first] = survivor.receive(ADDRESS, GROUP, 1, NO_WAIT)

    assert first.envelope.id == stalled.envelope.id


# PEL은 이전 호출이 멈춘 곳부터 이어 훑으므로, release된 항목은 따로 찾지 않으면 그 앞에 있을 때 놓친다.
def test_released_entry_before_earlier_claims_is_received_without_waiting(
    redis_client, make_message
):
    claim_idle = timedelta(seconds=1)
    crashed = _transport(redis_client, "greeter/host-a/0", claim_idle)
    survivor = _transport(redis_client, "greeter/host-b/0", claim_idle)
    for i in range(3):
        crashed.send(ADDRESS, make_message(str(i)))
    *_, busy = crashed.receive(ADDRESS, GROUP, 3, NO_WAIT)
    time.sleep((claim_idle + CLAIM_IDLE_MARGIN).total_seconds())
    assert crashed.touch(busy)
    [first] = survivor.receive(ADDRESS, GROUP, 1, NO_WAIT)
    [second] = survivor.receive(ADDRESS, GROUP, 1, NO_WAIT)

    survivor.release(first)
    [again] = survivor.receive(ADDRESS, GROUP, 1, NO_WAIT)

    assert again.envelope.id == first.envelope.id
    assert second.envelope.id != first.envelope.id


class _CountingRedis(Redis):
    # 서버 전체 통계(INFO commandstats)는 같은 서버를 쓰는 다른 클라이언트의 호출까지 세므로 이 연결에서 센다.
    script_calls = 0

    def evalsha(self, *args, **kwargs):
        self.script_calls += 1
        return super().evalsha(*args, **kwargs)


# receive마다 PEL 전체를 훑으면 PEL 크기 × 소비자 수 × 폴링 빈도만큼 서버를 막는다.
def test_repeated_receive_does_not_rescan_pending_list(
    redis_url, redis_prefix, make_message
):
    # redis-py의 from_url은 cls로 만들지만 반환 타입을 Redis로 적어 두었다.
    redis = cast(
        _CountingRedis,
        _CountingRedis.from_url(redis_url, decode_responses=True, protocol=2),
    )
    client = _SmallScanClient(redis, key_prefix=redis_prefix)
    claim_idle = timedelta(seconds=10)
    busy = _transport(client, "greeter/host-a/0", claim_idle)
    poller = _transport(client, "greeter/host-b/0", claim_idle)
    pages = 10
    for i in range(_SmallScanClient.CLAIM_SCAN_COUNT * pages):
        busy.send(ADDRESS, make_message(str(i)))
    busy.receive(ADDRESS, GROUP, 100, NO_WAIT)
    receives = 5

    try:
        before = redis.script_calls
        for _ in range(receives):
            assert poller.receive(ADDRESS, GROUP, 10, NO_WAIT) == []
        calls = redis.script_calls - before
    finally:
        redis.close()

    # receive마다 release된 항목 확인 1번과 첫 receive의 재시작 복구 1번, 그리고 PEL 전체 훑기는 많아야 한 번이다.
    assert calls <= receives + 1 + pages + 1


# claim_idle이 긴 전송 객체가 먼저 훑었다고 claim_idle이 짧은 전송 객체의 훑기를 건너뛰면, 짧은 쪽이 넘겨받지 못한다.
def test_long_claim_idle_scan_does_not_hold_back_short_claim_idle(
    redis_client, make_message
):
    claim_idle = timedelta(seconds=1)
    crashed = _transport(redis_client, "greeter/host-a/0", claim_idle)
    patient = _transport(redis_client, "greeter/host-b/0", timedelta(hours=1))
    eager = _transport(redis_client, "greeter/host-c/0", claim_idle)
    message = make_message()
    crashed.send(ADDRESS, message)
    crashed.receive(ADDRESS, GROUP, 1, NO_WAIT)
    time.sleep((claim_idle + CLAIM_IDLE_MARGIN).total_seconds())

    assert patient.receive(ADDRESS, GROUP, 1, NO_WAIT) == []
    assert _ids(eager.receive(ADDRESS, GROUP, 1, NO_WAIT)) == [message.envelope.id]


# 찾은 곳에서 멈춘 훑기를 다음 확인 주기까지 미루면, 죽은 소비자의 메시지를 주기마다 max_count건씩만 넘겨받는다.
def test_claims_beyond_max_count_continue_without_waiting_for_next_scan(
    small_scan_client, make_message
):
    claim_idle = timedelta(seconds=1)
    crashed = _transport(small_scan_client, "greeter/host-a/0", claim_idle)
    survivor = _transport(small_scan_client, "greeter/host-b/0", claim_idle)
    messages = [make_message(str(i)) for i in range(12)]
    for message in messages:
        crashed.send(ADDRESS, message)
    crashed.receive(ADDRESS, GROUP, 100, NO_WAIT)
    time.sleep((claim_idle + CLAIM_IDLE_MARGIN).total_seconds())

    claimed = [survivor.receive(ADDRESS, GROUP, 5, NO_WAIT) for _ in range(3)]

    assert [len(batch) for batch in claimed] == [5, 5, 2]
    assert sorted(_ids(sum(claimed, []))) == sorted(m.envelope.id for m in messages)


def test_receive_keeps_waiting_when_stream_is_deleted_while_blocking(
    redis_url, redis_prefix, redis_client
):
    transport = _transport(redis_client, "greeter/host-a/0", timedelta(seconds=30))
    transport.receive(ADDRESS, GROUP, 1, NO_WAIT)

    def delete_stream() -> None:
        time.sleep(0.3)
        with Redis.from_url(redis_url) as redis:
            redis.delete(redis_prefix + ADDRESS)

    deleter = threading.Thread(target=delete_stream)
    deleter.start()
    try:
        assert transport.receive(ADDRESS, GROUP, 1, timedelta(seconds=1.5)) == []
    finally:
        deleter.join()


def test_touch_returns_false_after_entry_is_deleted(
    redis_url, redis_prefix, redis_client, make_message
):
    transport = _transport(redis_client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 1, NO_WAIT)
    with Redis.from_url(redis_url) as redis:
        redis.xdel(redis_prefix + ADDRESS, delivery.receipt.rsplit("/", 1)[0])

    assert transport.touch(delivery) is False


def test_touch_returns_false_after_stream_is_deleted(
    redis_url, redis_prefix, redis_client, make_message
):
    transport = _transport(redis_client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 1, NO_WAIT)
    with Redis.from_url(redis_url) as redis:
        redis.delete(redis_prefix + ADDRESS)

    assert transport.touch(delivery) is False


# 스트림 자리에 다른 타입의 값이 들어가는 설정 실수를 "반영하지 못함"으로 숨기면 reject가 아무 일 없이 끝난다.
def test_reject_raises_when_address_holds_another_type(
    redis_url, redis_prefix, redis_client, make_message
):
    transport = _transport(redis_client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 1, NO_WAIT)
    with Redis.from_url(redis_url) as redis:
        redis.delete(redis_prefix + ADDRESS)
        redis.set(redis_prefix + ADDRESS, "not a stream")

    with pytest.raises(ResponseError, match="WRONGTYPE"):
        transport.reject(delivery)


# legacy_responses는 redis-py 8에서 생겼다.
_NEEDS_LEGACY_RESPONSES = pytest.mark.skipif(
    "legacy_responses" not in inspect.signature(Redis.__init__).parameters,
    reason="redis-py without legacy_responses",
)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"decode_responses": True},
        {"decode_responses": True, "protocol": 3},
        {"protocol": 2},
        {"decode_responses": True, "protocol": 2, "socket_timeout": 1.5},
        pytest.param(
            {"decode_responses": True, "protocol": 2, "legacy_responses": False},
            marks=_NEEDS_LEGACY_RESPONSES,
        ),
    ],
    ids=[
        "protocol-unset",
        "resp3",
        "bytes",
        "short-socket-timeout",
        "legacy-responses-off",
    ],
)
def test_client_rejects_redis_it_cannot_use(kwargs):
    # redis-py는 명령을 보낼 때 접속하므로 서버 없이 확인할 수 있다.
    with pytest.raises(ValueError):
        RedisStreamClient(Redis.from_url("redis://localhost:6379/0", **kwargs))


@pytest.mark.parametrize(
    ("url", "kwargs"),
    [
        ("redis://localhost:6379/0", {"decode_responses": False, "protocol": 3}),
        ("redis://localhost:6379/0?protocol=3&decode_responses=false", {}),
        ("redis://localhost:6379/0", {"legacy_responses": False}),
        ("redis://localhost:6379/0?legacy_responses=false", {}),
    ],
    ids=["kwargs", "url-query", "legacy-responses-kwargs", "legacy-responses-url"],
)
def test_from_url_overrides_required_options(url, kwargs):
    RedisStreamClient.from_url(url, **kwargs).close()


def test_close_leaves_injected_redis_open(redis_url):
    with Redis.from_url(redis_url, decode_responses=True, protocol=2) as redis:
        RedisStreamClient(redis).close()

        assert redis.ping()


# 아래는 계약보다 강한 보장이다. 계약은 claim_idle 뒤 재전달과 DLQ 최소 한 번만 요구하지만, Redis 전송은 즉시 복구하고 DLQ에 한 번만 넣는다.
# claim_idle을 길게 두어 넘겨받기가 아니라 재시작 복구로 받았음을 확인한다.
def test_restarted_consumer_gets_own_pending_messages_at_once(
    redis_client, make_message
):
    long_idle = timedelta(seconds=30)
    before_restart = _transport(redis_client, "greeter/host-a/0", long_idle)
    message = make_message()
    before_restart.send(ADDRESS, message)
    before_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)

    after_restart = _transport(redis_client, "greeter/host-a/0", long_idle)

    [recovered] = after_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)
    assert recovered.envelope.id == message.envelope.id
    assert recovered.envelope.attempt == 2
    # 복구는 처음 읽을 때 한 번뿐이다. 매번 돌려주면 처리 중인 메시지를 다시 받게 된다.
    assert after_restart.receive(ADDRESS, GROUP, 10, NO_WAIT) == []
    other = _transport(redis_client, "greeter/host-b/0", long_idle)
    assert other.receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_restarted_consumer_recovers_pending_messages_beyond_max_count(
    redis_client, make_message
):
    long_idle = timedelta(seconds=30)
    before_restart = _transport(redis_client, "greeter/host-a/0", long_idle)
    messages = [make_message(str(i)) for i in range(3)]
    for message in messages:
        before_restart.send(ADDRESS, message)
    before_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)

    after_restart = _transport(redis_client, "greeter/host-a/0", long_idle)
    batches = [after_restart.receive(ADDRESS, GROUP, 2, NO_WAIT) for _ in range(3)]

    assert [len(batch) for batch in batches] == [2, 1, 0]
    assert _ids(batches[0] + batches[1]) == [m.envelope.id for m in messages]


def test_reject_twice_moves_message_to_dlq_once(redis_client, make_message):
    transport = _transport(redis_client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.reject(delivery)
    transport.reject(delivery)

    assert len(redis_client.entries(Address.dlq(GROUP))) == 1


def test_reject_after_another_consumer_claimed_leaves_dlq_empty(
    redis_client, make_message
):
    slow = _transport(redis_client, "greeter/host-a/0")
    claimer = _transport(redis_client, "greeter/host-b/0")
    slow.send(ADDRESS, make_message())
    [stale] = slow.receive(ADDRESS, GROUP, 10, NO_WAIT)
    time.sleep((CLAIM_IDLE + CLAIM_IDLE_MARGIN).total_seconds())
    [claimed] = claimer.receive(ADDRESS, GROUP, 10, NO_WAIT)

    slow.reject(stale)
    claimer.ack(claimed)

    assert redis_client.entries(Address.dlq(GROUP)) == []


def test_reject_after_release_leaves_dlq_empty(redis_client, make_message):
    transport = _transport(redis_client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.release(delivery)
    transport.reject(delivery)

    assert redis_client.entries(Address.dlq(GROUP)) == []


# redis-py는 명령을 보낼 때 접속하므로 서버 없이 확인할 수 있다.
def test_from_url_keeps_unix_socket_path():
    client = RedisStreamClient.from_url(
        "unix:///tmp/redis.sock?db=2&decode_responses=false&protocol=3"
    )
    try:
        connection = client._redis.get_connection_kwargs()
        assert connection["path"] == "/tmp/redis.sock"
        assert connection["db"] == 2
        assert connection["decode_responses"] is True
        assert str(connection["protocol"]) == "2"
    finally:
        client.close()


class _DeletedAfterGroupCreationRedis(Redis):
    remaining_deletes = 2

    def xgroup_create(self, name, *args, **kwargs):
        reply = super().xgroup_create(name, *args, **kwargs)
        if self.remaining_deletes > 0:
            self.remaining_deletes -= 1
            self.unlink(name)
        return reply


def test_receive_survives_address_deleted_right_after_group_creation(
    redis_url, redis_prefix, make_message
):
    with _DeletedAfterGroupCreationRedis.from_url(
        redis_url, decode_responses=True, protocol=2
    ) as redis:
        client = RedisStreamClient(redis, key_prefix=redis_prefix)
        transport = _transport(client, "greeter/host-a/0")

        assert transport.receive(ADDRESS, GROUP, 10, NO_WAIT) == []

        message = make_message()
        transport.send(ADDRESS, message)
        assert _ids(transport.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [
            message.envelope.id
        ]
