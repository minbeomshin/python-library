import os
import signal
import threading
import time
from multiprocessing import forkserver as forkserver_module
from pathlib import Path
from queue import Queue

import pytest

from python_library.process.multi_process_manager import MultiProcessManager
from python_library.process.process import abProcess, abProcessing
from python_library.process.process_monitor import ProcessMonitor

Exit = tuple[str, int]


class IdleProcess(abProcessing):
    def action(self) -> None:
        time.sleep(0.01)


class StubbornProcess(abProcess):
    def action(self) -> None:
        time.sleep(60)


class FailsAfterStartProcess(StubbornProcess):
    def start(self) -> None:
        super().start()
        raise OSError("failed after start")


class ClosesAfterStartProcess(StubbornProcess):
    def __init__(self, error: Exception | None) -> None:
        super().__init__()
        self._error = error

    def start(self) -> None:
        super().start()
        self.terminate()
        self.join()
        self.close()
        if self._error is not None:
            raise self._error


def _is_running(pid: int) -> bool:
    # 부모인 forkserver가 죽어 거둘 프로세스가 없으면 좀비로 남을 수 있으므로 os.kill(pid, 0)로는 알 수 없다
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except (FileNotFoundError, ProcessLookupError):
        return False
    return stat.rpartition(")")[2].split()[0] != "Z"


class RecordingManager(MultiProcessManager):
    def __init__(self) -> None:
        super().__init__()
        self.exits: Queue[Exit] = Queue()

    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        self.exits.put((process_name, exitcode))


def test_killed_plain_process_is_reported(forkserver: None):
    manager = RecordingManager()
    killed, alive = IdleProcess(), IdleProcess()
    manager.append(killed)
    manager.append(alive)
    manager.start()

    try:
        assert killed.pid is not None
        os.kill(killed.pid, signal.SIGKILL)
        assert manager.exits.get(timeout=10) == (killed.name, -signal.SIGKILL)
    finally:
        manager.shutdown(timeout=10)

    assert alive.exitcode == 0


def test_closed_process_does_not_end_monitoring_of_others(
    forkserver: None, monkeypatch: pytest.MonkeyPatch
):
    # 감시 스레드가 종료를 확인하기 전에 close()하도록 주기를 늘린다
    monkeypatch.setattr(ProcessMonitor, "_INTERVAL", 1.0)
    manager = RecordingManager()
    closed, stubborn = IdleProcess(), StubbornProcess()
    manager.append(closed)
    manager.append(stubborn)
    manager.start()
    closed.stop()
    closed.join(timeout=10)
    assert not manager._monitor.has_exited(closed)
    closed.close()

    manager.join(timeout=1.5)
    assert manager.is_alive()
    manager.shutdown(timeout=1.5)

    assert stubborn.exitcode == -signal.SIGTERM


@pytest.mark.skipif(not Path("/proc/self/stat").exists(), reason="/proc가 필요하다")
def test_live_processes_are_stopped_after_forkserver_dies(forkserver: None):
    manager = RecordingManager()
    processes = [IdleProcess(), IdleProcess()]
    for process in processes:
        manager.append(process)
    manager.start()
    pids = [process.pid for process in processes if process.pid is not None]

    try:
        server_pid = forkserver_module._forkserver._forkserver_pid  # pyright: ignore[reportAttributeAccessIssue]
        os.kill(server_pid, signal.SIGKILL)
        # 살아 있어도 종료 상태를 읽지 못해 255로 알린다
        assert sorted(manager.exits.get(timeout=10) for _ in processes) == sorted(
            (process.name, 255) for process in processes
        )
        manager.shutdown(timeout=10)

        deadline = time.monotonic() + 10
        while any(map(_is_running, pids)) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not any(map(_is_running, pids))
    finally:
        for pid in filter(_is_running, pids):
            os.kill(pid, signal.SIGKILL)


def test_append_after_start_is_rejected(forkserver: None):
    manager = RecordingManager()
    manager.append(IdleProcess())
    manager.start()

    try:
        with pytest.raises(RuntimeError, match="after start"):
            manager.append(IdleProcess())
    finally:
        manager.shutdown(timeout=10)


def test_process_failing_after_its_start_is_cleaned_up_by_shutdown(forkserver: None):
    manager = RecordingManager()
    process = FailsAfterStartProcess()
    manager.append(process)

    try:
        with pytest.raises(OSError, match="failed after start"):
            manager.start()
        manager.shutdown(timeout=1)

        assert process.exitcode == -signal.SIGTERM
    finally:
        if process.pid is not None and _is_running(process.pid):
            process.kill()


def test_already_started_process_is_rejected_and_left_running(forkserver: None):
    manager = RecordingManager()
    other, running = IdleProcess(), StubbornProcess()
    running.start()
    manager.append(other)
    manager.append(running)

    try:
        with pytest.raises(RuntimeError, match="already started"):
            manager.start()
        manager.shutdown(timeout=0.5)

        assert other.pid is None
        assert running.is_alive()
    finally:
        manager.shutdown(timeout=10)
        running.terminate()
        running.join(timeout=10)


def test_start_error_is_kept_when_process_closed_itself(forkserver: None):
    manager = RecordingManager()
    manager.append(ClosesAfterStartProcess(OSError("failed after start")))

    try:
        with pytest.raises(OSError, match="failed after start"):
            manager.start()
    finally:
        manager.shutdown(timeout=10)


def test_process_closed_in_its_start_does_not_block_others(forkserver: None):
    manager = RecordingManager()
    closed, other = ClosesAfterStartProcess(None), IdleProcess()
    manager.append(closed)
    manager.append(other)

    try:
        manager.start()
        # 끝난 것으로 기록되지 않으면 stop()이 죽은 프로세스의 Event 잠금을 기다리다 멈출 수 있다
        deadline = time.monotonic() + 10
        while not manager._monitor.has_exited(closed) and time.monotonic() < deadline:
            time.sleep(0.01)
        assert manager._monitor.has_exited(closed)
    finally:
        manager.shutdown(timeout=10)

    assert other.exitcode == 0


def test_processes_are_terminated_when_monitor_cannot_start(
    forkserver: None, monkeypatch: pytest.MonkeyPatch
):
    original_start = threading.Thread.start

    def failing_start(thread: threading.Thread) -> None:
        if isinstance(thread, ProcessMonitor):
            raise RuntimeError("can't start new thread")
        original_start(thread)

    monkeypatch.setattr(threading.Thread, "start", failing_start)
    manager = RecordingManager()
    stubborn = StubbornProcess()
    manager.append(stubborn)

    with pytest.raises(RuntimeError, match="can't start new thread"):
        manager.start()
    manager.shutdown(timeout=1)
    stubborn.join(timeout=10)

    assert stubborn.exitcode == -signal.SIGTERM
