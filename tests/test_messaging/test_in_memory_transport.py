import threading
import time
from datetime import timedelta

import pytest

from python_library.messaging.protocol import Address
from python_library.messaging.transport import (
    InMemoryStreamClient,
    InMemoryTransportInfoFactory,
    ITransport,
    StreamTransport,
    TransportFactory,
)

ADDRESS = Address.command("greeter")
GROUP = "greeter"
NO_WAIT = timedelta(0)
CLAIM_IDLE = timedelta(seconds=30)


class _FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _transport(
    client: InMemoryStreamClient, consumer: str, claim_idle: timedelta | None = None
) -> ITransport:
    factory = TransportFactory(InMemoryTransportInfoFactory(client), claim_idle)
    return factory.create_transport(consumer)


def _ids(deliveries):
    return [delivery.envelope.id for delivery in deliveries]


# 아래는 계약보다 강한 보장이다. 계약은 claim_idle 뒤 재전달과 DLQ 최소 한 번만 요구하지만, 메모리 전송은 즉시 복구하고 DLQ에 한 번만 넣는다.
def test_restarted_consumer_gets_own_pending_messages_at_once(make_message):
    client = InMemoryStreamClient(_FakeClock())
    before_restart = _transport(client, "greeter/host-a/0")
    message = make_message()
    before_restart.send(ADDRESS, message)
    before_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)

    after_restart = _transport(client, "greeter/host-a/0")

    assert _ids(after_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [
        message.envelope.id
    ]
    # 복구는 처음 읽을 때 한 번뿐이다. 매번 돌려주면 처리 중인 메시지를 다시 받게 된다.
    assert after_restart.receive(ADDRESS, GROUP, 10, NO_WAIT) == []
    other = _transport(client, "greeter/host-b/0")
    assert other.receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_restarted_consumer_recovers_pending_messages_beyond_max_count(make_message):
    client = InMemoryStreamClient(_FakeClock())
    before_restart = _transport(client, "greeter/host-a/0")
    messages = [make_message(str(i)) for i in range(3)]
    for message in messages:
        before_restart.send(ADDRESS, message)
    before_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)

    after_restart = _transport(client, "greeter/host-a/0")
    batches = [after_restart.receive(ADDRESS, GROUP, 2, NO_WAIT) for _ in range(3)]

    assert [len(batch) for batch in batches] == [2, 1, 0]
    assert _ids(batches[0] + batches[1]) == [m.envelope.id for m in messages]


def test_reject_twice_moves_message_to_dlq_once(make_message):
    client = InMemoryStreamClient(_FakeClock())
    transport = _transport(client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.reject(delivery)
    transport.reject(delivery)

    assert len(client.entries(Address.dlq(GROUP))) == 1


def test_reject_after_another_consumer_claimed_leaves_dlq_empty(make_message):
    clock = _FakeClock()
    client = InMemoryStreamClient(clock)
    slow = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    claimer = _transport(client, "greeter/host-b/0", CLAIM_IDLE)
    slow.send(ADDRESS, make_message())
    [stale] = slow.receive(ADDRESS, GROUP, 10, NO_WAIT)
    clock.now += CLAIM_IDLE.total_seconds()
    [claimed] = claimer.receive(ADDRESS, GROUP, 10, NO_WAIT)

    slow.reject(stale)
    claimer.ack(claimed)

    assert client.entries(Address.dlq(GROUP)) == []


def test_reject_after_release_leaves_dlq_empty(make_message):
    client = InMemoryStreamClient(_FakeClock())
    transport = _transport(client, "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.release(delivery)
    transport.reject(delivery)

    assert client.entries(Address.dlq(GROUP)) == []


def test_waiting_receive_returns_when_message_becomes_claimable(make_message):
    client = InMemoryStreamClient()
    claim_idle = timedelta(milliseconds=50)
    crashed = _transport(client, "greeter/host-a/0", claim_idle)
    survivor = _transport(client, "greeter/host-b/0", claim_idle)
    message = make_message()
    crashed.send(ADDRESS, message)
    crashed.receive(ADDRESS, GROUP, 10, timedelta(0))

    started = time.monotonic()
    deliveries = survivor.receive(ADDRESS, GROUP, 10, timedelta(seconds=10))

    assert [delivery.envelope.id for delivery in deliveries] == [message.envelope.id]
    assert time.monotonic() - started < 5


def test_subclass_default_max_deliveries_is_used(make_message):
    class _NoRetryTransport(StreamTransport):
        DEFAULT_MAX_DELIVERIES = 1

    transport = _NoRetryTransport(InMemoryStreamClient(), "greeter/host-a/0")
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 10, timedelta(0))
    transport.release(delivery)

    assert transport.receive(ADDRESS, GROUP, 10, timedelta(0)) == []


RETENTION = timedelta(minutes=5)


def _retaining_client() -> tuple[InMemoryStreamClient, _FakeClock]:
    clock = _FakeClock()
    return InMemoryStreamClient(clock, retention=RETENTION), clock


def _send(transport: ITransport, make_message, count: int) -> list[str]:
    messages = [make_message(str(index)) for index in range(count)]
    for message in messages:
        transport.send(ADDRESS, message)
    return [str(message.envelope.id) for message in messages]


def _remaining(client: InMemoryStreamClient, address: str = ADDRESS) -> list[str]:
    return [fields["id"] for fields in client.entries(address)]


def _receive_and_ack_all(transport: ITransport, group: str) -> None:
    for delivery in transport.receive(ADDRESS, group, 100, NO_WAIT):
        transport.ack(delivery)


def _pass_retention(clock: _FakeClock) -> None:
    clock.now += RETENTION.total_seconds() + 1


# 아래 trim 테스트는 RedisStreamClient의 길이 관리 테스트(test_redis_stream_trim.py)와 같은 규칙을 확인한다.
def test_trim_deletes_entries_every_group_acked_after_retention(make_message):
    client, clock = _retaining_client()
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    _receive_and_ack_all(transport, "group-b")

    assert client.trim(ADDRESS) == 0
    _pass_retention(clock)
    assert client.trim(ADDRESS) == 3
    assert _remaining(client) == []


def test_trim_keeps_entries_from_oldest_unacked_of_any_group(make_message):
    client, clock = _retaining_client()
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    ids = _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    first, second, third = transport.receive(ADDRESS, "group-b", 100, NO_WAIT)
    transport.ack(first)
    transport.ack(third)
    _pass_retention(clock)

    client.trim(ADDRESS)

    assert _remaining(client) == ids[1:]


def test_trim_keeps_entries_not_yet_delivered_to_a_group(make_message):
    client, clock = _retaining_client()
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    ids = _send(transport, make_message, 3)
    _receive_and_ack_all(transport, "group-a")
    [delivery] = transport.receive(ADDRESS, "group-b", 1, NO_WAIT)
    transport.ack(delivery)
    _pass_retention(clock)

    client.trim(ADDRESS)

    assert _remaining(client) == ids[1:]


def test_trim_keeps_released_entry(make_message):
    client, clock = _retaining_client()
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    ids = _send(transport, make_message, 1)
    [delivery] = transport.receive(ADDRESS, "group-a", 1, NO_WAIT)
    transport.release(delivery)
    _pass_retention(clock)

    client.trim(ADDRESS)

    assert _remaining(client) == ids


def test_trim_keeps_address_without_group_and_dlq(make_message):
    client, clock = _retaining_client()
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    ids = _send(transport, make_message, 1)
    [delivery] = transport.receive(ADDRESS, GROUP, 1, NO_WAIT)
    transport.reject(delivery)
    dlq = Address.dlq(GROUP)
    _transport(client, "operator/host-a/0", CLAIM_IDLE).receive(dlq, "ops", 10, NO_WAIT)
    unread = Address.command("nobody-reads-this")
    transport.send(unread, make_message())
    _pass_retention(clock)

    assert client.trim(dlq) == 0
    assert client.trim(unread) == 0
    assert [fields["id"] for fields in client.entries(dlq)] == ids
    assert len(client.entries(unread)) == 1


def test_trim_without_retention_keeps_everything(make_message):
    clock = _FakeClock()
    client = InMemoryStreamClient(clock)
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    ids = _send(transport, make_message, 2)
    _receive_and_ack_all(transport, GROUP)
    clock.now += 10**9

    assert client.trim(ADDRESS) == 0
    assert _remaining(client) == ids


def test_receive_trims_at_most_once_per_trim_interval(make_message):
    client, clock = _retaining_client()
    transport = _transport(client, "greeter/host-a/0", CLAIM_IDLE)
    _send(transport, make_message, 1)
    interval = InMemoryStreamClient.TRIM_INTERVAL.total_seconds()
    # 보존 기간이 끝나기 직전에 받아 처리한다. 이 receive가 trim 간격의 시작점이 된다.
    clock.now = RETENTION.total_seconds() - interval / 2
    _receive_and_ack_all(transport, GROUP)

    # 보존 기간은 지났지만 마지막 trim에서 간격이 지나지 않았다.
    clock.now = RETENTION.total_seconds() + 1
    transport.receive(ADDRESS, GROUP, 1, NO_WAIT)
    assert len(client.entries(ADDRESS)) == 1

    clock.now = RETENTION.total_seconds() + interval / 2
    transport.receive(ADDRESS, GROUP, 1, NO_WAIT)
    assert client.entries(ADDRESS) == []


def test_negative_retention_is_rejected():
    with pytest.raises(ValueError):
        InMemoryStreamClient(retention=timedelta(milliseconds=-1))


class _RecoverRecordingClient(InMemoryStreamClient):
    def __init__(self) -> None:
        super().__init__(_FakeClock())
        self.recovered_after: list[tuple[str, str | None]] = []

    def recover(self, address, group, consumer, after, max_count):
        self.recovered_after.append((address, after))
        return super().recover(address, group, consumer, after, max_count)


def test_delete_address_resets_recovery_of_that_address_only(make_message):
    client = _RecoverRecordingClient()
    session, other = Address.session("s-01"), Address.session("s-02")
    before_restart = _transport(client, "greeter/host-a/0")
    for address in (session, other):
        for _ in range(2):
            before_restart.send(address, make_message())
        before_restart.receive(address, GROUP, 10, NO_WAIT)
    transport = _transport(client, "greeter/host-a/0")
    for address in (session, other):
        transport.receive(address, GROUP, 1, NO_WAIT)
    client.recovered_after.clear()

    transport.delete_address(session)
    for address in (session, other):
        transport.receive(address, GROUP, 1, NO_WAIT)

    assert client.recovered_after[0] == (session, None)
    assert client.recovered_after[1][0] == other
    assert client.recovered_after[1][1] is not None


class _InterruptedFetchClient(InMemoryStreamClient):
    """첫 fetch가 시작된 뒤와 끝나기 직전에 다른 스레드가 끼어드는 순서를 스레드 없이 만든다."""

    def __init__(self) -> None:
        super().__init__(_FakeClock())
        self.before_fetch = lambda: None
        self.after_fetch = lambda: None

    def fetch(self, *args, **kwargs):
        before, self.before_fetch = self.before_fetch, lambda: None
        after, self.after_fetch = self.after_fetch, lambda: None
        before()
        entries = super().fetch(*args, **kwargs)
        after()
        return entries


def test_entry_fetched_after_delete_is_not_recovered_by_another_thread(make_message):
    client = _InterruptedFetchClient()
    address = Address.session("s-01")
    transport = _transport(client, "greeter/host-a/0")
    message = make_message()
    others = []

    def delete_and_send():
        transport.delete_address(address)
        transport.send(address, message)

    client.before_fetch = delete_and_send
    client.after_fetch = lambda: others.extend(
        transport.receive(address, GROUP, 10, NO_WAIT)
    )

    [delivery] = transport.receive(address, GROUP, 10, NO_WAIT)

    assert delivery.envelope.id == message.envelope.id
    assert others == []
    assert transport.touch(delivery) is True


class _StalledDeleteClient(_InterruptedFetchClient):
    """브로커가 주소를 지운 뒤 응답이 늦는 상황을 만든다."""

    def __init__(self) -> None:
        super().__init__()
        self.deleted = threading.Event()
        self.respond = threading.Event()

    def delete_address(self, address):
        super().delete_address(address)
        self.deleted.set()
        self.respond.wait(timeout=5)


@pytest.mark.parametrize("deleted_address", ["session.s-01", "session.s-02"])
def test_stalled_delete_does_not_hold_back_fetched_entries(
    make_message, deleted_address
):
    client = _StalledDeleteClient()
    address = Address.session("s-01")
    transport = _transport(client, "greeter/host-a/0")
    message = make_message()
    deleting = threading.Thread(
        target=transport.delete_address, args=(deleted_address,)
    )

    def start_delete_then_send():
        deleting.start()
        assert client.deleted.wait(timeout=5)
        transport.send(address, message)

    client.before_fetch = start_delete_then_send

    deliveries = transport.receive(address, GROUP, 10, NO_WAIT)
    returned_before_response = deleting.is_alive()
    client.respond.set()
    deleting.join(timeout=5)

    assert _ids(deliveries) == [message.envelope.id]
    assert returned_before_response
    assert transport.receive(address, GROUP, 10, NO_WAIT) == []


def test_fetch_waiting_during_delete_leaves_no_state_behind(make_message):
    client = InMemoryStreamClient()
    address = Address.session("s-01")
    transport = _transport(client, "greeter/host-a/0")
    waiting = [
        threading.Thread(
            target=transport.receive,
            args=(address, group, 10, timedelta(milliseconds=300)),
        )
        for group in ("first", "second")
    ]
    for thread in waiting:
        thread.start()
    time.sleep(0.1)

    transport.delete_address(address)
    for thread in waiting:
        thread.join(timeout=5)

    assert address not in client._groups
    assert address not in client._conditions
    assert address not in client._trimmed_at
