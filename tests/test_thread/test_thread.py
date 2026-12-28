import threading
import time
from datetime import timedelta

import pytest

from python_library.thread import thread as thread_module
from python_library.thread.thread import (
    abFixedDelayThreading,
    abFixedRateThreading,
    abThread,
    abThreading,
)


class ThreadTest(abThread):
    def __init__(self):
        super().__init__()
        pass

    def action(self) -> None:
        print("ThreadTest!")
        pass


class ThreadingTest(abThread):
    def __init__(self):
        super().__init__()
        pass

    def action(self) -> None:
        print("ThreadTest!")
        pass


def test_thread():
    thread_test = ThreadTest()
    thread_test.start()
    pass


def test_threading():
    thread = ThreadingTest()
    thread.start()
    pass


class RaisingThread(abThread):
    def __init__(self):
        super().__init__()
        self.caught: list[Exception] = []

    def action(self) -> None:
        raise ValueError("boom")

    def on_exception(self, e: Exception) -> None:
        self.caught.append(e)


def test_on_exception_called_on_single_shot():
    # on_exception을 오버라이드해 삼키면(다시 던지지 않으면) 예외가 잡힌다
    thread = RaisingThread()
    thread.start()
    thread.join()

    assert len(thread.caught) == 1
    assert isinstance(thread.caught[0], ValueError)
    assert not thread.is_alive()


class DefaultThread(abThread):
    def action(self) -> None:
        raise ValueError("boom")


def test_default_on_exception_reraises(monkeypatch):
    # 기본 on_exception은 예외를 다시 던진다(fail-loud) → threading.excepthook으로 전달
    caught: list[BaseException] = []
    monkeypatch.setattr(
        threading, "excepthook", lambda args: caught.append(args.exc_value)
    )

    thread = DefaultThread()
    thread.start()
    thread.join()

    assert len(caught) == 1
    assert isinstance(caught[0], ValueError)
    assert not thread.is_alive()


class RaisingThreading(abThreading):
    def __init__(self):
        super().__init__()
        self.caught: list[Exception] = []

    def action(self) -> None:
        raise ValueError("boom")

    def on_exception(self, e: Exception) -> None:
        self.caught.append(e)
        if len(self.caught) >= 3:
            self.stop()


def test_loop_continues_when_on_exception_swallows():
    # on_exception을 오버라이드해 삼키면 루프가 멈추지 않고 계속된다 (opt-in resilient)
    thread = RaisingThreading()
    thread.start()
    thread.join()

    assert len(thread.caught) == 3
    assert not thread.is_alive()


class LoopingThreading(abThreading):
    def __init__(self):
        super().__init__()
        self.count = 0

    def action(self) -> None:
        self.count += 1
        time.sleep(0.01)


def test_stop_before_start_is_preserved():
    thread = LoopingThreading()
    thread.stop()
    thread.start()
    thread.join(timeout=1)

    assert not thread.is_alive()
    assert thread.count == 0


def test_restart_does_not_revive_stopping_loop():
    thread = LoopingThreading()
    thread.start()
    thread.stop()

    with pytest.raises(RuntimeError):
        thread.start()

    thread.join(timeout=1)
    assert thread.is_stop()
    assert not thread.is_alive()


class RecordingFixedDelay(abFixedDelayThreading):
    def __init__(self, delay: timedelta, stop_after: int | None = None):
        super().__init__(delay)
        self.called_at: list[float] = []
        self.called = threading.Event()
        self._stop_after = stop_after

    def action(self) -> None:
        self.called_at.append(time.monotonic())
        self.called.set()
        if len(self.called_at) == self._stop_after:
            self.stop()


class RaisingFixedDelay(RecordingFixedDelay):
    def action(self) -> None:
        super().action()
        raise ValueError("boom")

    def on_exception(self, e: Exception) -> None:
        pass


@pytest.mark.parametrize("thread_type", [RecordingFixedDelay, RaisingFixedDelay])
def test_fixed_delay_waits_between_actions(thread_type: type[RecordingFixedDelay]):
    thread = thread_type(timedelta(milliseconds=100), stop_after=3)
    thread.start()
    thread.join(timeout=10)

    assert not thread.is_alive()
    first, second, third = thread.called_at
    # 시계 해상도 차이로 정한 시간보다 조금 짧게 잴 수 있다
    assert second - first >= 0.09
    assert third - second >= 0.09


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class ScriptedFixedRate(abFixedRateThreading):
    def __init__(self, clock: FakeClock, durations: list[float], raises: bool):
        super().__init__(timedelta(seconds=1))
        self.starts: list[float] = []
        self._clock = clock
        self._durations = durations
        self._raises = raises

    def action(self) -> None:
        self.starts.append(self._clock.now - 100)
        self._clock.advance(self._durations[len(self.starts) - 1])
        if len(self.starts) == len(self._durations):
            self.stop()
        if self._raises:
            raise ValueError("boom")

    def on_exception(self, e: Exception) -> None:
        pass


@pytest.mark.parametrize("raises", [False, True])
@pytest.mark.parametrize(
    ("durations", "starts"),
    [
        pytest.param([0.25, 0.5, 0.25], [0, 1, 2], id="action-time-is-not-added"),
        pytest.param([0.25, 2.5, 0, 0], [0, 1, 4, 5], id="missed-ticks-are-skipped"),
        pytest.param([1, 2, 0], [0, 1, 3], id="ends-exactly-on-tick"),
    ],
)
def test_fixed_rate_starts_on_ticks(
    monkeypatch: pytest.MonkeyPatch,
    durations: list[float],
    starts: list[float],
    raises: bool,
):
    clock = FakeClock()
    thread = ScriptedFixedRate(clock, durations, raises)
    monkeypatch.setattr(thread_module, "time", clock)
    monkeypatch.setattr(thread.event, "wait", clock.advance)
    thread.run()

    assert thread.starts == starts


@pytest.mark.parametrize("seconds", [0, -1])
def test_fixed_rate_rejects_non_positive_interval(seconds: int):
    with pytest.raises(ValueError, match="positive"):
        RecordingFixedRate(timedelta(seconds=seconds))


class RecordingFixedRate(abFixedRateThreading):
    def __init__(self, interval: timedelta):
        super().__init__(interval)
        self.called_at: list[float] = []
        self.called = threading.Event()

    def action(self) -> None:
        self.called_at.append(time.monotonic())
        self.called.set()


@pytest.mark.parametrize("thread_type", [RecordingFixedDelay, RecordingFixedRate])
def test_stop_ends_thread_without_waiting_for_next_action(
    thread_type: type[RecordingFixedDelay] | type[RecordingFixedRate],
):
    thread = thread_type(timedelta(minutes=1))
    thread.daemon = True
    thread.start()
    assert thread.called.wait(timeout=10)
    # action()이 끝나고 기다리기 시작하게 한다
    time.sleep(0.1)
    thread.stop()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert len(thread.called_at) == 1
