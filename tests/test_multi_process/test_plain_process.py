import multiprocessing

import pytest

from python_library.process.multi_process_manager import MultiProcessManager
from python_library.process.process import abProcessing
from python_library.process.queue_process import QueueProcessing
from python_library.process.queue_process_manager import QueueProcessManager


class PlainWorker(abProcessing):
    def action(self) -> None:
        self._event.wait(0.1)


class EchoWorker(QueueProcessing[str]):
    def __init__(self, reply_to: str) -> None:
        super().__init__()
        self._reply_to = reply_to

    def action(self) -> None:
        item = self.pop_shared_queue(self.name, timeout=0.1)
        if item is not None:
            self.push_shared_queue(self._reply_to, item)


def test_plain_process_runs_without_queue_server(forkserver: None):
    before = set(multiprocessing.active_children())
    manager = MultiProcessManager()
    worker = PlainWorker()
    manager.append(worker)

    manager.start()
    try:
        assert set(multiprocessing.active_children()) - before == {worker}
    finally:
        manager.shutdown(timeout=10)

    assert not manager.is_alive()
    assert worker.exitcode == 0


def test_queue_process_is_rejected_without_shared_queues():
    manager = MultiProcessManager()

    with pytest.raises(TypeError, match="QueueProcessManager"):
        manager.append(EchoWorker(reply_to=manager.name))


def test_queue_manager_runs_plain_and_queue_processes_together(forkserver: None):
    manager: QueueProcessManager[str] = QueueProcessManager()
    plain = PlainWorker()
    echo = EchoWorker(reply_to=manager.name)
    manager.append(plain)
    manager.append(echo)

    manager.start()
    try:
        manager.push_shared_queue(echo.name, "ping")
        assert manager.pop_shared_queue(manager.name, timeout=10) == "ping"
    finally:
        manager.shutdown(timeout=10)

    assert [plain.exitcode, echo.exitcode] == [0, 0]


def test_queue_server_ends_even_if_stopping_processes_fails():
    class FailingStopManager(QueueProcessManager[str]):
        def stop(self) -> None:
            raise RuntimeError("stop failed")

    before = set(multiprocessing.active_children())
    manager = FailingStopManager()
    (server,) = set(multiprocessing.active_children()) - before

    with pytest.raises(RuntimeError, match="stop failed"):
        manager.shutdown()

    server.join(timeout=5)
    assert not server.is_alive()
