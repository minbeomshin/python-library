import threading
from collections.abc import Callable, Iterator
from datetime import timedelta

import pytest

from python_library.messaging.protocol import Address
from python_library.messaging.transport import (
    ITransport,
    RedisStreamClient,
    RedisStreamTransportInfoFactory,
    StreamTransport,
    TransportFactory,
)

ADDRESS = Address.command("greeter")
GROUP = "greeter"
NO_WAIT = timedelta(0)
CONSUMER = "greeter/host-a/0"

type MakeClient = Callable[[type[RedisStreamClient]], RedisStreamClient]


@pytest.fixture
def make_client(redis_url: str, redis_prefix: str) -> Iterator[MakeClient]:
    clients: list[RedisStreamClient] = []

    def make(client_type: type[RedisStreamClient]) -> RedisStreamClient:
        client = client_type.from_url(redis_url, key_prefix=redis_prefix)
        clients.append(client)
        return client

    yield make
    for client in clients:
        client.close()


def _transport(client: RedisStreamClient) -> ITransport:
    factory = TransportFactory(RedisStreamTransportInfoFactory(client))
    return factory.create_transport(CONSUMER)


def test_subclass_default_max_deliveries_is_used(redis_client, make_message):
    class _NoRetryTransport(StreamTransport):
        DEFAULT_MAX_DELIVERIES = 1

    transport = _NoRetryTransport(redis_client, CONSUMER)
    transport.send(ADDRESS, make_message())
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)
    transport.release(delivery)

    assert transport.receive(ADDRESS, GROUP, 10, NO_WAIT) == []


class _RecoverRecordingClient(RedisStreamClient):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.recovered_after: list[tuple[str, str | None]] = []

    def recover(self, address, group, consumer, after, max_count):
        self.recovered_after.append((address, after))
        return super().recover(address, group, consumer, after, max_count)


def test_delete_address_resets_recovery_of_that_address_only(make_client, make_message):
    client = make_client(_RecoverRecordingClient)
    session, other = Address.session("s-01"), Address.session("s-02")
    before_restart = _transport(client)
    for address in (session, other):
        for _ in range(2):
            before_restart.send(address, make_message())
        before_restart.receive(address, GROUP, 10, NO_WAIT)
    transport = _transport(client)
    for address in (session, other):
        transport.receive(address, GROUP, 1, NO_WAIT)
    client.recovered_after.clear()

    transport.delete_address(session)
    for address in (session, other):
        transport.receive(address, GROUP, 1, NO_WAIT)

    assert client.recovered_after[0] == (session, None)
    assert client.recovered_after[1][0] == other
    assert client.recovered_after[1][1] is not None


class _InterruptedFetchClient(RedisStreamClient):
    """첫 fetch가 시작된 뒤와 끝나기 직전에 다른 스레드가 끼어드는 순서를 스레드 없이 만든다."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.before_fetch = lambda: None
        self.after_fetch = lambda: None

    def fetch(self, *args, **kwargs):
        before, self.before_fetch = self.before_fetch, lambda: None
        after, self.after_fetch = self.after_fetch, lambda: None
        before()
        entries = super().fetch(*args, **kwargs)
        after()
        return entries


def test_entry_fetched_after_delete_is_not_recovered_by_another_thread(
    make_client, make_message
):
    client = make_client(_InterruptedFetchClient)
    address = Address.session("s-01")
    transport = _transport(client)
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

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.deleted = threading.Event()
        self.respond = threading.Event()

    def delete_address(self, address):
        super().delete_address(address)
        self.deleted.set()
        self.respond.wait(timeout=5)


@pytest.mark.parametrize("deleted_address", ["session.s-01", "session.s-02"])
def test_stalled_delete_does_not_hold_back_fetched_entries(
    make_client, make_message, deleted_address
):
    client = make_client(_StalledDeleteClient)
    address = Address.session("s-01")
    transport = _transport(client)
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

    assert [delivery.envelope.id for delivery in deliveries] == [message.envelope.id]
    assert returned_before_response
    assert transport.receive(address, GROUP, 10, NO_WAIT) == []
