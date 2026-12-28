import math
import time
from abc import ABC, abstractmethod
from datetime import timedelta
from threading import Event, Thread
from typing import ClassVar

from python_library.utils.class_name_generator import ClassNameGenerator


class IThread(ABC):
    @property
    @abstractmethod
    def name(self) -> str: ...

    @abstractmethod
    def action(self) -> None: ...

    @abstractmethod
    def start(self) -> None: ...

    @abstractmethod
    def stop(self) -> None: ...

    @abstractmethod
    def join(self) -> None: ...

    @abstractmethod
    def is_stop(self) -> bool: ...

    @abstractmethod
    def is_running(self) -> bool: ...


class abThread(Thread, IThread):
    _name_gen: ClassVar[ClassNameGenerator] = ClassNameGenerator()

    def __init__(self, name: str | None = None) -> None:
        name = self._name_gen(self, name)
        super().__init__(name=name)
        self.event = Event()

    def stop(self) -> None:
        self.event.set()

    def is_stop(self) -> bool:
        return self.event.is_set()

    def is_running(self) -> bool:
        return self.is_alive() and not self.is_stop()

    def run(self) -> None:
        try:
            self.action()
        except Exception as e:
            self.on_exception(e)

    @abstractmethod
    def action(self) -> None:
        pass

    def on_exception(self, e: Exception) -> None:
        raise e


class abThreading(abThread):
    def __init__(self) -> None:
        super().__init__()

    def run(self) -> None:
        while not self.is_stop():
            try:
                self.action()
            except Exception as e:
                self.on_exception(e)


class abFixedDelayThreading(abThreading):
    """``action()``을 실행하고 ``delay``만큼 기다리기를 ``stop()``할 때까지 반복한다.

    첫 ``action()``은 기다리지 않고 바로 실행한다. 기다리는 중에 ``stop()``을 부르면 남은 시간을 기다리지 않고 끝난다.
    """

    def __init__(self, delay: timedelta) -> None:
        super().__init__()
        self._delay = delay

    def run(self) -> None:
        while not self.is_stop():
            try:
                self.action()
            except Exception as e:
                self.on_exception(e)
            self.event.wait(self._delay.total_seconds())


class abFixedRateThreading(abThreading):
    """시작한 시각부터 ``interval`` 간격으로 정해진 시각마다 ``action()``을 ``stop()``할 때까지 실행한다.

    ``action()``이 ``interval``보다 오래 걸려 지나간 시각은 몰아서 실행하지 않고 건너뛴다.
    기다리는 중에 ``stop()``을 부르면 다음 시각을 기다리지 않고 끝난다. ``interval``이 0 이하면 ``ValueError``를 던진다.
    """

    def __init__(self, interval: timedelta) -> None:
        if interval <= timedelta(0):
            raise ValueError("interval must be positive")
        super().__init__()
        self._interval = interval

    def run(self) -> None:
        interval = self._interval.total_seconds()
        next_tick = time.monotonic()
        while not self.is_stop():
            try:
                self.action()
            except Exception as e:
                self.on_exception(e)

            # now + interval로 구하면 늦게 깨어난 만큼 다음 시각이 계속 밀린다
            next_tick += interval
            now = time.monotonic()
            if next_tick < now:
                next_tick += math.ceil((now - next_tick) / interval) * interval
            self.event.wait(next_tick - now)
