import contextlib
import gc
import multiprocessing
import os
import signal
import socket
import threading
import time
from collections.abc import Iterator
from datetime import timedelta
from multiprocessing.connection import Connection
from pathlib import Path

import pytest
from pydantic import BaseModel

from python_library.messaging.protocol import (
    E_MESSAGE_KIND,
    Address,
    Envelope,
    Message,
)
from python_library.messaging.transport import (
    ITransport,
    ITransportInfoFactory,
    LocalBusServer,
    LocalStreamClient,
    TransportFactory,
)

ADDRESS = Address.command("greeter")
GROUP = "greeter"
NO_WAIT = timedelta(0)
CLAIM_IDLE = timedelta(milliseconds=300)
# 재시작 복구로 받았는지 확인할 때 넘겨받기가 끼어들지 않게 길게 둔다.
LONG_CLAIM_IDLE = timedelta(seconds=30)
AUTHKEY = b"local-transport-test"


@pytest.fixture
def server(forkserver) -> Iterator[LocalBusServer]:
    """서버 프로세스와 테스트가 띄우는 자식 프로세스 모두 forkserver로 시작한다."""
    with LocalBusServer() as server:
        yield server


# 자식 프로세스로 넘기는 메시지의 페이로드는 이 모듈에 둔다. conftest의 모델은 전체 실행에서
# 모듈 이름 conftest가 루트 conftest를 가리켜 자식 프로세스가 pickle에서 찾지 못한다.
class Ping(BaseModel):
    text: str


def _ping() -> Message[Ping]:
    envelope = Envelope.new("test.ping", 1, E_MESSAGE_KIND.COMMAND, "tester/host-a/0")
    return Message(envelope=envelope, payload=Ping(text="hello"))


def _transport(
    info_factory: ITransportInfoFactory,
    consumer: str,
    claim_idle: timedelta = CLAIM_IDLE,
) -> ITransport:
    return TransportFactory(info_factory, claim_idle).create_transport(consumer)


def _ids(deliveries):
    return [delivery.envelope.id for delivery in deliveries]


def _send_later(info_factory: ITransportInfoFactory, message, delay: float) -> None:
    time.sleep(delay)
    _transport(info_factory, "client/host-c/0").send(ADDRESS, message)


def _receive_then_hang(
    info_factory: ITransportInfoFactory, consumer: str, claim_idle: timedelta, received
) -> None:
    transport = _transport(info_factory, consumer, claim_idle)
    if transport.receive(ADDRESS, GROUP, 10, timedelta(seconds=5)):
        received.set()
    time.sleep(60)


def _wait_then_receive(
    info_factory: ITransportInfoFactory, consumer: str, waiting
) -> None:
    transport = _transport(info_factory, consumer, LONG_CLAIM_IDLE)
    waiting.set()
    transport.receive(ADDRESS, GROUP, 10, timedelta(seconds=30))


def _start_server_then_hang(started) -> None:
    server = LocalBusServer(authkey=AUTHKEY)
    server.start()
    started.put(server.address)
    time.sleep(60)


def _start_server_fork_child_then_hang(started) -> None:
    server = LocalBusServer(authkey=AUTHKEY)
    server.start()
    # fork로 띄운 자식은 부모가 가진 서버 sentinel 파이프의 쓰는 쪽을 물려받는다.
    child = multiprocessing.get_context("fork").Process(target=time.sleep, args=(60,))
    child.start()
    started.put((server.address, child.pid))
    time.sleep(60)


class _InterruptedError(Exception):
    pass


class _QuickSweepServer(LocalBusServer):
    SWEEP_INTERVAL = timedelta(milliseconds=200)


def _stream_client(server: LocalBusServer) -> LocalStreamClient:
    client = server.info_factory().create_stream_client()
    assert isinstance(client, LocalStreamClient)
    return client


def _wait_until(condition, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


def test_waiting_receive_returns_when_another_process_sends(server):
    info_factory = server.info_factory()
    receiver = _transport(info_factory, "greeter/host-a/0")
    message = _ping()
    sender = multiprocessing.Process(
        target=_send_later, args=(info_factory, message, 0.5)
    )
    sender.start()
    try:
        started = time.monotonic()
        deliveries = receiver.receive(ADDRESS, GROUP, 10, timedelta(seconds=10))
        elapsed = time.monotonic() - started
    finally:
        sender.join()

    assert _ids(deliveries) == [message.envelope.id]
    assert elapsed < 5


@pytest.mark.parametrize(
    ("next_consumer", "claim_idle"),
    [("greeter/host-b/0", CLAIM_IDLE), ("greeter/host-a/0", LONG_CLAIM_IDLE)],
    ids=["claimed_by_other", "recovered_on_restart"],
)
def test_message_survives_worker_process_killed_while_processing(
    server, make_message, next_consumer, claim_idle
):
    info_factory = server.info_factory()
    message = make_message()
    _transport(info_factory, "client/host-c/0").send(ADDRESS, message)
    received = multiprocessing.Event()
    worker = multiprocessing.Process(
        target=_receive_then_hang,
        args=(info_factory, "greeter/host-a/0", claim_idle, received),
    )
    worker.start()
    try:
        assert received.wait(timeout=30)
    finally:
        worker.kill()
        worker.join()

    after_kill = _transport(info_factory, next_consumer, claim_idle)
    started = time.monotonic()
    deliveries = after_kill.receive(ADDRESS, GROUP, 10, timedelta(seconds=5))

    assert _ids(deliveries) == [message.envelope.id]
    assert deliveries[0].envelope.attempt == 2
    # 같은 이름으로 다시 뜬 소비자는 claim_idle을 기다리지 않고 자기 대기 목록을 바로 받는다.
    assert time.monotonic() - started < 5


def test_calls_after_shutdown_raise_connection_error(forkserver, make_message):
    with LocalBusServer() as server:
        info_factory = server.info_factory()
        transport = _transport(info_factory, "greeter/host-a/0")

    with pytest.raises(ConnectionError):
        transport.send(ADDRESS, make_message())
    with pytest.raises(ConnectionError):
        info_factory.create_stream_client()


def test_start_fails_when_address_is_in_use(server):
    second = LocalBusServer(address=server.address)

    with pytest.raises(RuntimeError):
        second.start()


def test_server_trims_processed_messages_with_its_retention(forkserver, make_message):
    with LocalBusServer(retention=timedelta(0)) as server:
        info_factory = server.info_factory()
        transport = _transport(info_factory, "greeter/host-a/0")
        transport.send(ADDRESS, make_message())
        for delivery in transport.receive(ADDRESS, GROUP, 10, NO_WAIT):
            transport.ack(delivery)
        client = info_factory.create_stream_client()
        assert isinstance(client, LocalStreamClient)
        # 보존 기간 0은 trim하는 시각보다 앞서 추가된 항목만 지운다.
        time.sleep(0.01)

        assert client.trim(ADDRESS) == 1
        assert client.entries(ADDRESS) == []


def test_message_sent_after_waiting_worker_is_killed_goes_to_other_worker(
    server, make_message
):
    info_factory = server.info_factory()
    waiting = multiprocessing.Event()
    worker = multiprocessing.Process(
        target=_wait_then_receive, args=(info_factory, "greeter/host-a/0", waiting)
    )
    worker.start()
    try:
        assert waiting.wait(timeout=30)
        # receive가 서버에서 기다리기 시작할 때까지 둔다.
        time.sleep(0.5)
    finally:
        worker.kill()
        worker.join()
    # 죽은 소비자가 서버에 남긴 대기는 MAX_SERVER_WAIT 안에 끝나야 한다.
    time.sleep(LocalStreamClient.MAX_SERVER_WAIT.total_seconds() + 0.5)
    message = make_message()
    _transport(info_factory, "client/host-c/0").send(ADDRESS, message)

    other = _transport(info_factory, "greeter/host-b/0", LONG_CLAIM_IDLE)
    deliveries = other.receive(ADDRESS, GROUP, 10, timedelta(seconds=3))

    assert _ids(deliveries) == [message.envelope.id]
    assert deliveries[0].envelope.attempt == 1


def test_interrupted_call_does_not_leave_its_reply_to_the_next_call(server):
    client = _stream_client(server)

    def interrupt(signum, frame):
        raise _InterruptedError

    previous = signal.signal(signal.SIGALRM, interrupt)
    try:
        signal.setitimer(signal.ITIMER_REAL, 0.2)
        with pytest.raises(_InterruptedError):
            client.fetch(
                "nothing", GROUP, "greeter/host-a/0", 10, LONG_CLAIM_IDLE, timedelta(5)
            )
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)

    client.append(ADDRESS, {"text": "hello"})

    assert client.entries(ADDRESS) == [{"text": "hello"}]


def test_server_sweeps_addresses_nobody_reads_anymore(forkserver):
    with _QuickSweepServer(retention=timedelta(0)) as server:
        client = _stream_client(server)
        client.append(ADDRESS, {"text": "hello"})
        # 이 fetch가 주소를 잘라 두므로 TRIM_INTERVAL 동안은 fetch가 다시 자르지 않는다.
        [entry] = client.fetch(
            ADDRESS, GROUP, "greeter/host-a/0", 10, LONG_CLAIM_IDLE, NO_WAIT
        )
        client.acknowledge(ADDRESS, GROUP, entry.entry_id)

        assert _wait_until(lambda: client.entries(ADDRESS) == [], timeout=5)


def test_server_exits_when_its_parent_is_killed(forkserver):
    started = multiprocessing.Queue()
    parent = multiprocessing.Process(target=_start_server_then_hang, args=(started,))
    parent.start()
    try:
        address = started.get(timeout=30)
    finally:
        parent.kill()
        parent.join()

    # 정상 종료 절차를 밟으면 유닉스 소켓 파일을 지운다.
    assert _wait_until(lambda: not Path(address).exists(), timeout=10)
    with pytest.raises(ConnectionError):
        LocalStreamClient.connect(address, AUTHKEY)


def test_interrupted_start_does_not_leave_server_process(forkserver, monkeypatch):
    def interrupt(self, timeout=0.0):
        raise KeyboardInterrupt

    monkeypatch.setattr(Connection, "poll", interrupt)
    with pytest.raises(KeyboardInterrupt):
        LocalBusServer().start()
    monkeypatch.undo()

    assert not [
        child
        for child in multiprocessing.active_children()
        if child.name == "LocalBusServer"
    ]


def test_server_exits_when_parent_is_killed_while_its_forked_child_lives(forkserver):
    started = multiprocessing.Queue()
    parent = multiprocessing.Process(
        target=_start_server_fork_child_then_hang, args=(started,)
    )
    parent.start()
    child_pid = None
    try:
        address, child_pid = started.get(timeout=30)
        parent.kill()
        parent.join()

        assert _wait_until(lambda: not Path(address).exists(), timeout=10)
    finally:
        parent.kill()
        parent.join()
        if child_pid is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(child_pid, signal.SIGKILL)


def test_server_starts_over_socket_left_by_killed_server(
    forkserver, tmp_path, make_message
):
    address = str(tmp_path / "bus.sock")
    # SIGKILL된 서버처럼 소켓 파일만 남긴다.
    left = socket.socket(socket.AF_UNIX)
    left.bind(address)
    left.close()

    with LocalBusServer(address=address) as server:
        transport = _transport(server.info_factory(), "greeter/host-a/0")
        message = make_message()
        transport.send(ADDRESS, message)

        assert _ids(transport.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [
            message.envelope.id
        ]


def test_start_fails_when_fixed_address_is_in_use(forkserver, tmp_path):
    address = str(tmp_path / "bus.sock")
    with LocalBusServer(address=address) as server:
        with pytest.raises(RuntimeError):
            LocalBusServer(address=address).start()

        assert (
            server.info_factory()
            .create_stream_client()
            .fetch("nothing", GROUP, "greeter/host-a/0", 10, LONG_CLAIM_IDLE, NO_WAIT)
            == []
        )


def _call_entries(client: LocalStreamClient) -> object:
    try:
        return client.entries(ADDRESS)
    except ConnectionError as error:
        return error


def test_client_reconnects_after_server_restarts_at_same_address(forkserver, tmp_path):
    address = str(tmp_path / "bus.sock")
    with LocalBusServer(address=address, authkey=AUTHKEY):
        client = LocalStreamClient.connect(address, AUTHKEY)
        client.append(ADDRESS, {"text": "before"})

    with LocalBusServer(address=address, authkey=AUTHKEY):
        # 예전 서버로 맺은 연결은 끊겨 있으므로 한 번은 실패한다.
        with pytest.raises(ConnectionError):
            client.entries(ADDRESS)
        client.append(ADDRESS, {"text": "after"})

        assert client.entries(ADDRESS) == [{"text": "after"}]


def test_thread_first_using_client_after_restart_reconnects(forkserver, tmp_path):
    address = str(tmp_path / "bus.sock")
    with LocalBusServer(address=address, authkey=AUTHKEY):
        client = LocalStreamClient.connect(address, AUTHKEY)
        client.append(ADDRESS, {"text": "before"})

    with LocalBusServer(address=address, authkey=AUTHKEY):
        results = []
        # 새 스레드는 새 연결로 접속하므로, 끊긴 연결이 아니라 새 서버가 모르는 버스 id로 실패한다.
        worker = threading.Thread(
            target=lambda: results.extend(
                [_call_entries(client), _call_entries(client)]
            )
        )
        worker.start()
        worker.join()

    assert isinstance(results[0], ConnectionError)
    assert results[1] == []


def test_dropping_client_of_previous_server_keeps_new_clients_working(
    forkserver, tmp_path
):
    address = str(tmp_path / "bus.sock")
    with LocalBusServer(address=address, authkey=AUTHKEY):
        # 서버는 버스의 참조 수가 0이 되면 버스를 지운다. 새 서버에 붙은 클라이언트보다 많아야 지워지므로 여럿 둔다.
        previous = [LocalStreamClient.connect(address, AUTHKEY) for _ in range(3)]
        for client in previous:
            client.entries(ADDRESS)

    with LocalBusServer(address=address, authkey=AUTHKEY):
        first = LocalStreamClient.connect(address, AUTHKEY)
        second = LocalStreamClient.connect(address, AUTHKEY)
        second.append(ADDRESS, {"text": "hello"})
        # 다시 띄운 서버의 버스 id가 예전과 같게 나와도, 사라지는 클라이언트가 그 버스를 지우지 않아야 한다.
        del previous, first, client
        gc.collect()

        assert second.entries(ADDRESS) == [{"text": "hello"}]
        assert LocalStreamClient.connect(address, AUTHKEY).entries(ADDRESS) == [
            {"text": "hello"}
        ]
