import multiprocessing
import os
import signal
import threading
import time
from queue import Empty, Queue
from unittest.mock import MagicMock

import pytest

from python_library.process.queue_process import (
    IQueueProcess,
    QueueProcess,
    QueueProcessing,
)
from python_library.process.queue_process_manager import QueueProcessManager

Exit = tuple[str, int]


class IdleWorker(QueueProcessing):
    def action(self) -> None:
        self.pop_shared_job_queue(timeout=0.1)


class UnpicklableWorker(IdleWorker):
    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.Lock()


class OneShotWorker(QueueProcess):
    def action(self) -> None:
        pass


class StubbornWorker(QueueProcess):
    def action(self) -> None:
        self.push_shared_job_queue("ready")
        time.sleep(60)


class ForkingWorker(QueueProcess):
    def action(self) -> None:
        helper_pid = os.fork()
        if helper_pid == 0:
            time.sleep(30)
            os._exit(0)
        self.push_shared_job_queue(helper_pid)
        time.sleep(30)


class DiesHoldingStopLockWorker(QueueProcess):
    def action(self) -> None:
        # is_stop() 안에서 SIGKILL을 맞은 상황을 만든다
        self._event._cond.acquire()  # pyright: ignore[reportAttributeAccessIssue]
        os.kill(os.getpid(), signal.SIGKILL)


class DiesDuringStopWorker(IdleWorker):
    def stop(self) -> None:
        _kill(self)
        # 매니저의 stop()이 끝나기 전에 감시 스레드가 종료를 거두게 한다
        time.sleep(0.5)


class RecordingManager(QueueProcessManager):
    def __init__(self) -> None:
        super().__init__()
        self.exits: Queue[Exit] = Queue()

    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        self.exits.put((process_name, exitcode))


class AliveRecordingManager(QueueProcessManager):
    def __init__(self) -> None:
        super().__init__()
        self.alive: Queue[bool] = Queue()

    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        self.alive.put(self.is_running())


class LoopingManager(RecordingManager):
    def action(self) -> None:
        while not self.is_stop():
            time.sleep(0.01)


class FailingManager(RecordingManager):
    def action(self) -> None:
        raise ValueError("boom")

    def on_exception(self, e: Exception) -> None:
        pass


class StopOverridingManager(RecordingManager):
    def stop(self) -> None:
        pass


class RunOverridingManager(RecordingManager):
    def run(self) -> None:
        while not self.is_stop():
            time.sleep(0.01)


class RaisingManager(RecordingManager):
    def __init__(self, error: BaseException) -> None:
        super().__init__()
        self._error = error

    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        super().on_abnormal_exit(process_name, exitcode)
        raise self._error


class StoppingManager(QueueProcessManager):
    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        self.stop()


def _kill(worker: QueueProcess) -> None:
    assert worker.pid is not None
    os.kill(worker.pid, signal.SIGKILL)


@pytest.mark.parametrize(
    "manager_type", [RecordingManager, LoopingManager, FailingManager]
)
@pytest.mark.parametrize("victim", [0, 1, 2])
def test_killed_child_is_reported_while_others_run(
    forkserver: None, manager_type: type[RecordingManager], victim: int
):
    manager = manager_type()
    workers = [IdleWorker() for _ in range(3)]
    for worker in workers:
        manager.append(worker)
    manager.start()

    try:
        _kill(workers[victim])
        assert manager.exits.get(timeout=10) == (workers[victim].name, -signal.SIGKILL)
    finally:
        manager.shutdown(timeout=10)

    # 나머지가 0으로 끝났다는 것은 알림 시점에 살아 있다가 stop()으로 끝났다는 뜻이다
    assert [w.exitcode for w in workers] == [
        -signal.SIGKILL if i == victim else 0 for i in range(3)
    ]
    assert manager.exits.empty()


def test_normal_exit_and_stop_are_not_reported(forkserver: None):
    manager = RecordingManager()
    workers = [OneShotWorker(), IdleWorker()]
    for worker in workers:
        manager.append(worker)
    manager.start()

    with pytest.raises(Empty):
        manager.exits.get(timeout=1)
    manager.stop()
    manager.join(timeout=10)
    manager.shutdown(timeout=10)

    assert [w.exitcode for w in workers] == [0, 0]
    assert manager.exits.empty()


@pytest.mark.parametrize(
    "manager_type", [RecordingManager, FailingManager, StopOverridingManager]
)
def test_child_terminated_by_shutdown_is_not_reported(
    forkserver: None, manager_type: type[RecordingManager]
):
    manager = manager_type()
    worker = StubbornWorker()
    manager.append(worker)
    manager.start()
    assert manager.pop_shared_job_queue(timeout=10) == "ready"

    manager.shutdown(timeout=0.5)

    assert worker.exitcode == -signal.SIGTERM
    assert manager.exits.empty()


@pytest.mark.parametrize("error", [ValueError("boom"), SystemExit(1)])
def test_hook_exception_is_printed_and_monitoring_continues(
    forkserver: None, capsys: pytest.CaptureFixture[str], error: BaseException
):
    manager = RaisingManager(error)
    workers = [IdleWorker(), IdleWorker()]
    for worker in workers:
        manager.append(worker)
    manager.start()

    try:
        for worker in workers:
            _kill(worker)
            assert manager.exits.get(timeout=10) == (worker.name, -signal.SIGKILL)
    finally:
        manager.shutdown(timeout=10)

    assert capsys.readouterr().err.count(type(error).__name__) == len(workers)


def test_monitoring_rejects_process_without_exitcode(forkserver: None):
    manager = RecordingManager()
    process = MagicMock(spec=IQueueProcess)
    process.name = "custom"
    manager.append(process)

    try:
        with pytest.raises(TypeError, match="multiprocessing.Process"):
            manager.start()
        process.start.assert_not_called()
    finally:
        manager.shutdown(timeout=10)


def test_shutdown_does_not_hang_on_child_killed_while_holding_stop_lock(
    forkserver: None,
):
    manager = RecordingManager()
    dead, alive = DiesHoldingStopLockWorker(), IdleWorker()
    manager.append(dead)
    manager.append(alive)
    manager.start()
    assert manager.exits.get(timeout=10) == (dead.name, -signal.SIGKILL)

    shutdown = threading.Thread(target=manager.shutdown, args=(10,), daemon=True)
    shutdown.start()
    shutdown.join(timeout=10)
    hung = shutdown.is_alive()
    if hung:
        alive.terminate()

    assert not hung
    assert alive.exitcode == 0


def test_hook_is_called_after_manager_thread_started(
    forkserver: None, monkeypatch: pytest.MonkeyPatch
):
    manager = AliveRecordingManager()
    manager.append(DiesHoldingStopLockWorker())
    original_start = threading.Thread.start

    def delayed_start(thread: threading.Thread) -> None:
        if thread is manager:
            time.sleep(0.5)
        original_start(thread)

    monkeypatch.setattr(threading.Thread, "start", delayed_start)
    manager.start()

    try:
        assert manager.alive.get(timeout=10)
    finally:
        manager.shutdown(timeout=10)


def test_hook_is_called_when_run_is_overridden(forkserver: None):
    manager = RunOverridingManager()
    worker = IdleWorker()
    manager.append(worker)
    manager.start()

    try:
        _kill(worker)
        assert manager.exits.get(timeout=10) == (worker.name, -signal.SIGKILL)
    finally:
        manager.shutdown(timeout=10)


def test_restart_after_start_failure_keeps_monitoring_started_child(forkserver: None):
    manager = RecordingManager()
    started = IdleWorker()
    manager.append(started)
    manager.append(UnpicklableWorker())

    with pytest.raises(TypeError, match="pickle"):
        manager.start()
    with pytest.raises(RuntimeError, match="only be started once"):
        manager.start()
    manager.shutdown(timeout=10)

    assert started.exitcode == 0


def test_exit_during_stop_is_not_reported(forkserver: None):
    manager = RecordingManager()
    worker = DiesDuringStopWorker()
    manager.append(worker)
    manager.start()

    manager.shutdown(timeout=10)

    assert worker.exitcode == -signal.SIGKILL
    assert manager.exits.empty()


@pytest.mark.parametrize("start_method", ["fork", "spawn"])
def test_killed_child_is_reported_while_its_own_child_lives(
    forkserver: None, start_method: str
):
    # forkserver fixture가 원래 값으로 되돌린다
    multiprocessing.set_start_method(start_method, force=True)
    manager = RecordingManager()
    worker = ForkingWorker()
    manager.append(worker)
    manager.start()
    helper_pid = manager.pop_shared_job_queue(timeout=10)
    assert helper_pid is not None

    try:
        _kill(worker)
        assert manager.exits.get(timeout=10) == (worker.name, -signal.SIGKILL)
    finally:
        os.kill(helper_pid, signal.SIGKILL)
        manager.shutdown(timeout=10)


def test_run_without_start_is_rejected(forkserver: None):
    manager = QueueProcessManager()
    manager.append(IdleWorker())

    try:
        with pytest.raises(RuntimeError, match="before it is started"):
            manager.run()
    finally:
        manager.shutdown(timeout=10)


def test_hook_can_stop_manager(forkserver: None):
    manager = StoppingManager()
    workers = [IdleWorker(), IdleWorker()]
    for worker in workers:
        manager.append(worker)
    manager.start()

    try:
        _kill(workers[0])
        manager.join(timeout=10)
        assert not manager.is_alive()
    finally:
        manager.shutdown(timeout=10)

    assert [w.exitcode for w in workers] == [-signal.SIGKILL, 0]
