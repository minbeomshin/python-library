import threading

import pytest

from python_library.process.queue_process import QueueProcessing
from python_library.process.queue_process_manager import QueueProcessManager


class IdleWorker(QueueProcessing):
    def action(self) -> None:
        self.pop_shared_job_queue(timeout=0.1)


class UnpicklableWorker(IdleWorker):
    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.Lock()


def test_child_start_failure_is_raised_to_caller(forkserver: None):
    manager = QueueProcessManager()
    started = IdleWorker()
    manager.append(started)
    manager.append(UnpicklableWorker())

    try:
        with pytest.raises(TypeError, match="pickle"):
            manager.start()

        assert manager.ident is None
    finally:
        # shutdown()은 매니저 스레드가 없으면 하위 프로세스를 기다리지 않으므로,
        # Manager 서버가 꺼지기 전에 앞서 시작한 프로세스를 거둔다
        manager.stop()
        started.join(timeout=10)
        manager.shutdown(timeout=10)

    assert started.exitcode == 0


def test_second_start_raises_without_restarting_children(forkserver: None):
    manager = QueueProcessManager()
    worker = IdleWorker()
    manager.append(worker)
    manager.start()
    first_pid = worker.pid

    try:
        with pytest.raises(RuntimeError, match="only be started once"):
            manager.start()

        assert worker.pid == first_pid
    finally:
        manager.shutdown(timeout=10)

    assert worker.exitcode == 0
