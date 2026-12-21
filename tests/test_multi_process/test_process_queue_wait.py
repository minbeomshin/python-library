import multiprocessing
import signal
import threading
import time
from collections.abc import Iterator

import pytest

from python_library.process.multi_process_manager import MultiProcessManager
from python_library.process.queue_process import QueueProcess, QueueProcessing


class IdleProcess(QueueProcess[str]):
    def action(self) -> None:
        pass


@pytest.fixture
def manager() -> Iterator[MultiProcessManager[str]]:
    manager: MultiProcessManager[str] = MultiProcessManager()
    yield manager
    manager.shutdown()


def test_pop_returns_none_after_timeout(manager: MultiProcessManager[str]):
    process = IdleProcess()
    manager.append(process)

    started = time.monotonic()
    assert process.pop_shared_queue(process.name, timeout=0.1) is None
    assert time.monotonic() - started >= 0.1


def test_waiting_pop_receives_pushed_item(manager: MultiProcessManager[str]):
    process = IdleProcess()
    manager.append(process)

    result: list[str | None] = []
    waiter = threading.Thread(
        target=lambda: result.append(process.pop_shared_job_queue(timeout=5))
    )
    waiter.start()
    time.sleep(0.05)
    assert waiter.is_alive()

    started = time.monotonic()
    manager.push_shared_job_queue("job")
    waiter.join(timeout=1)

    assert not waiter.is_alive()
    assert time.monotonic() - started < 1
    assert result == ["job"]


class WaitingProcess(QueueProcessing[str]):
    def action(self) -> None:
        self.pop_shared_queue(self.name, timeout=0.1)


def test_manager_stop_ends_waiting_process_within_timeout(
    manager: MultiProcessManager[str],
):
    process = WaitingProcess()
    manager.append(process)

    process.start()
    time.sleep(0.2)
    assert process.is_alive()

    manager.stop()
    process.join(timeout=5)

    assert not process.is_alive()


def test_shutdown_ends_manager_server_process():
    before = set(multiprocessing.active_children())
    manager: MultiProcessManager[str] = MultiProcessManager()
    try:
        servers = set(multiprocessing.active_children()) - before
        assert len(servers) == 1
        (server,) = servers

        manager.shutdown()
        server.join(timeout=5)

        assert not server.is_alive()
    finally:
        manager.shutdown()


class StopIgnoringProcess(QueueProcess[str]):
    def action(self) -> None:
        while True:
            time.sleep(0.1)


def _wait_started(process: StopIgnoringProcess) -> None:
    # forkserver가 처음 뜨는 시간이 shutdown의 timeout을 잡아먹지 않도록 자식이 시작될 때까지 기다린다
    started = time.monotonic()
    while process.pid is None and time.monotonic() - started < 10:
        time.sleep(0.01)
    assert process.pid is not None, "process did not start within 10s"


def test_shutdown_terminates_process_the_manager_thread_is_joining(
    manager: MultiProcessManager[str],
):
    process = StopIgnoringProcess()
    manager.append(process)
    manager.start()
    _wait_started(process)

    manager.shutdown(timeout=0.5)

    assert not manager.is_alive()
    assert process.exitcode == -signal.SIGTERM


class StopIgnoringManager(MultiProcessManager[str]):
    def action(self) -> None:
        while True:
            self.pop_shared_queue(self.name, timeout=0.1)

    def on_exception(self, e: Exception) -> None:
        # shutdown()이 Manager 서버를 끈 뒤 공유 큐 호출이 실패하면서 끝나도록 둔다
        pass


def test_shutdown_terminates_processes_while_manager_action_ignores_stop():
    manager = StopIgnoringManager()
    process = StopIgnoringProcess()
    manager.append(process)
    manager.start()
    try:
        _wait_started(process)
        manager.shutdown(timeout=0.5)

        assert process.exitcode == -signal.SIGTERM
        manager.join(timeout=5)
        assert not manager.is_alive()
    finally:
        manager.shutdown()
