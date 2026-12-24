import pytest

from python_library.thread.multi_thread_manager import MultiThreadManager
from python_library.thread.queue_thread import QueueThreading
from python_library.thread.queue_thread_manager import QueueThreadManager
from python_library.thread.thread import abThreading


class PlainWorker(abThreading):
    def action(self) -> None:
        self.event.wait(0.1)


class EchoWorker(QueueThreading[str]):
    def __init__(self, reply_to: str) -> None:
        super().__init__()
        self._reply_to = reply_to

    def action(self) -> None:
        item = self.pop_shared_queue(self.name, timeout=0.1)
        if item is not None:
            self.push_shared_queue(self._reply_to, item)


class ManagerStoppingWorker(abThreading):
    def __init__(self, manager: MultiThreadManager) -> None:
        super().__init__()
        self._manager = manager

    def action(self) -> None:
        self._manager.stop()


def test_plain_thread_starts_and_stops_with_manager():
    manager = MultiThreadManager()
    worker = ManagerStoppingWorker(manager)
    manager.append(worker)

    manager.start()
    manager.join(timeout=5)

    assert not manager.is_alive()
    assert worker.is_stop()
    assert not worker.is_alive()


def test_queue_thread_is_rejected_without_shared_queues():
    manager = MultiThreadManager()

    with pytest.raises(TypeError, match="QueueThreadManager"):
        manager.append(EchoWorker(reply_to=manager.name))


def test_queue_manager_runs_plain_and_queue_threads_together():
    manager: QueueThreadManager[str] = QueueThreadManager()
    plain = PlainWorker()
    echo = EchoWorker(reply_to=manager.name)
    manager.append(plain)
    manager.append(echo)

    manager.start()
    try:
        manager.push_shared_queue(echo.name, "ping")
        assert manager.pop_shared_queue(manager.name, timeout=5) == "ping"
    finally:
        manager.stop()
        manager.join(timeout=5)

    assert not manager.is_alive()
    assert not plain.is_alive()
    assert not echo.is_alive()
