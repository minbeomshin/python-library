from abc import ABC, abstractmethod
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
