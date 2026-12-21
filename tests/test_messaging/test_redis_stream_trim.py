import time
from collections.abc import Iterator
from datetime import timedelta

import pytest
from redis import Redis
from redis.exceptions import ConnectionError, ResponseError

from python_library.messaging.protocol import Address
from python_library.messaging.transport import (
    ITransport,
    RedisStreamClient,
    RedisStreamTransportInfoFactory,
    TransportFactory,
)

ADDRESS = Address.command("greeter")
NO_WAIT = timedelta(0)


@pytest.fixture
def trimming_client(redis_url, redis_prefix) -> Iterator[RedisStreamClient]:
    """보존 기간이 0이라 처리가 끝난 항목을 곧바로 지우는 클라이언트."""
    client = RedisStreamClient.from_url(
        redis_url, key_prefix=redis_prefix, retention=timedelta(0)
    )
    yield client
    client.close()


def _transport(client: RedisStreamClient, consumer: str) -> ITransport:
    # 테스트 도중 넘겨받기가 끼어들지 않도록 claim_idle을 길게 둔다.
    factory = TransportFactory(
        RedisStreamTransportInfoFactory(client), timedelta(minutes=10)
    )
    return factory.create_transport(consumer)


def _send(transport: ITransport, make_message, count: int) -> list[str]:
    messages = [make_message(str(index)) for index in range(count)]
    for message in messages:
        transport.send(ADDRESS, message)
    return [str(message.envelope.id) for message in messages]


def _remaining(client: RedisStreamClient, address: str = ADDRESS) -> list[str]:
    return [fields["id"] for fields in client.entries(address)]


def _pass_retention() -> None:
    # 보존 기간 0은 trim한 밀리초보다 앞선 항목만 지운다. 보낸 밀리초와 같은 밀리초에 trim하면 처리가 끝난 항목도 남는다.
    time.sleep(0.01)


def _receive_and_ack_all(transport: ITransport, group: str) -> None:
    for delivery in transport.receive(ADDRESS, group, 100, NO_WAIT):
        transport.ack(delivery)


def test_trim_deletes_entries_every_group_acked(trimming_client, make_message):
    transport = _transport(trimming_client, "tester/host-a/0")
    _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    _receive_and_ack_all(transport, "group-b")
    _pass_retention()

    assert trimming_client.trim(ADDRESS) == 3
    assert _remaining(trimming_client) == []


def test_trim_keeps_entries_from_oldest_unacked_of_any_group(
    trimming_client, make_message
):
    transport = _transport(trimming_client, "tester/host-a/0")
    ids = _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    first, second, third = transport.receive(ADDRESS, "group-b", 100, NO_WAIT)
    transport.ack(first)
    transport.ack(third)
    _pass_retention()

    trimming_client.trim(ADDRESS)

    assert _remaining(trimming_client) == ids[1:]


def test_trim_keeps_entries_not_yet_delivered_to_a_group(trimming_client, make_message):
    transport = _transport(trimming_client, "tester/host-a/0")
    ids = _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    [delivery] = transport.receive(ADDRESS, "group-b", 1, NO_WAIT)
    transport.ack(delivery)
    _pass_retention()

    trimming_client.trim(ADDRESS)

    assert _remaining(trimming_client) == ids[1:]


def test_trim_keeps_released_entry(trimming_client, make_message):
    transport = _transport(trimming_client, "tester/host-a/0")
    ids = _send(transport, make_message, 1)
    [delivery] = transport.receive(ADDRESS, "group-a", 1, NO_WAIT)
    transport.release(delivery)
    _pass_retention()

    trimming_client.trim(ADDRESS)

    assert _remaining(trimming_client) == ids


def test_trim_keeps_processed_entries_within_retention(redis_client, make_message):
    transport = _transport(redis_client, "tester/host-a/0")
    ids = _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")

    assert redis_client.trim(ADDRESS) == 0
    assert _remaining(redis_client) == ids


# 서비스가 처음 뜨기 전에 보낸 COMMAND는 그 서비스의 그룹이 생겨야 읽힌다.
def test_trim_keeps_address_without_group(trimming_client, make_message):
    ids = _send(_transport(trimming_client, "tester/host-a/0"), make_message, 3)
    _pass_retention()

    assert trimming_client.trim(ADDRESS) == 0
    assert _remaining(trimming_client) == ids


# DLQ를 읽은 그룹이 ack해도 원본은 저장소에서 직접 조회해야 하므로 남긴다.
def test_trim_keeps_dlq_entries_even_after_read(trimming_client, make_message):
    transport = _transport(trimming_client, "tester/host-a/0")
    _send(transport, make_message, 1)
    [delivery] = transport.receive(ADDRESS, "group-a", 1, NO_WAIT)
    transport.reject(delivery)
    dlq = Address.dlq_for(ADDRESS, "group-a")
    for dead in transport.receive(dlq, "operator", 10, NO_WAIT):
        transport.ack(dead)
    _pass_retention()

    assert trimming_client.trim(dlq) == 0
    assert len(trimming_client.entries(dlq)) == 1


def test_fetch_trims_each_address_once_per_interval(
    trimming_client, make_message, monkeypatch
):
    transport = _transport(trimming_client, "tester/host-a/0")
    ids = _send(transport, make_message, 3)
    # 첫 receive는 받은 항목을 ack하기 전에 trim하므로 지우지 않고, 다음 receive는 간격 안이라 trim하지 않는다.
    _receive_and_ack_all(transport, "group-a")
    _pass_retention()
    transport.receive(ADDRESS, "group-a", 1, NO_WAIT)
    assert _remaining(trimming_client) == ids

    monkeypatch.setattr(RedisStreamClient, "TRIM_INTERVAL", timedelta(0))
    _pass_retention()
    transport.receive(ADDRESS, "group-a", 1, NO_WAIT)

    assert _remaining(trimming_client) == []


def test_client_rejects_negative_retention(redis_url):
    with pytest.raises(ValueError, match="retention"):
        RedisStreamClient.from_url(redis_url, retention=timedelta(seconds=-1))


# 그룹만 지우면(XGROUP DESTROY) 다음에 읽을 때 남은 항목을 처음부터 다시 받는다. 다시 만들기 전에 trim하면 지운 그룹은
# 기준점에 들지 못해 다른 그룹이 처리를 마친 항목이 지워진다. 처음 읽는 그룹은 재시작 복구가 그룹을 먼저 만들어 이 경로를 타지 않는다.
def test_destroyed_group_receives_remaining_entries_again(
    trimming_client, redis_url, redis_prefix, make_message, monkeypatch
):
    transport = _transport(trimming_client, "tester/host-a/0")
    ids = _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    _receive_and_ack_all(transport, "group-b")
    with Redis.from_url(redis_url) as redis:
        redis.xgroup_destroy(redis_prefix + ADDRESS, "group-b")
    monkeypatch.setattr(RedisStreamClient, "TRIM_INTERVAL", timedelta(0))
    _pass_retention()

    deliveries = transport.receive(ADDRESS, "group-b", 100, NO_WAIT)

    assert [str(delivery.envelope.id) for delivery in deliveries] == ids


# 읽은 항목은 이미 이 소비자에게 전달됐으므로, trim이 실패해도 돌려주지 않으면 claim_idle이 지날 때까지 처리되지 않는다.
@pytest.mark.parametrize(
    "error",
    [
        ResponseError("NOPERM this user has no permissions to run 'xtrim'"),
        ConnectionError("Connection closed by server."),
    ],
    ids=["no-permission", "connection"],
)
def test_receive_returns_messages_when_trim_fails(
    trimming_client, make_message, monkeypatch, caplog, error
):
    def fail(**_):
        raise error

    monkeypatch.setattr(trimming_client, "_trim", fail)
    transport = _transport(trimming_client, "tester/host-a/0")
    ids = _send(transport, make_message, 1)

    deliveries = transport.receive(ADDRESS, "group-a", 1, NO_WAIT)

    assert [str(delivery.envelope.id) for delivery in deliveries] == ids
    assert "failed to trim stream" in caplog.text
