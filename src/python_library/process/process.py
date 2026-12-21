from abc import ABC, abstractmethod
from multiprocessing import Event, Process
from typing import ClassVar

from python_library.utils.class_name_generator import ClassNameGenerator


class IProcess(ABC):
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
    def terminate(self) -> None: ...

    @property
    @abstractmethod
    def pid(self) -> int | None: ...

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
    def is_stop(self) -> bool: ...

    @abstractmethod
    def is_running(self) -> bool: ...


class abProcess(Process, IProcess):
    _name_gen: ClassVar[ClassNameGenerator] = ClassNameGenerator()

    def __init__(self, name: str | None = None) -> None:
        name = self._name_gen(self, name)
        super().__init__(name=name)
        self._event = Event()

    def run(self) -> None:
        try:
            self.action()
        except Exception as e:
            self.on_exception(e)

    def is_stop(self) -> bool:
        return self._event.is_set()

    def is_running(self) -> bool:
        return self.is_alive() and not self.is_stop()

    def stop(self):
        self._event.set()

    @abstractmethod
    def action(self) -> None:
        pass

    def on_exception(self, e: Exception) -> None:
        raise e


class abProcessing(abProcess):
    def run(self) -> None:
        while not self.is_stop():
            try:
                self.action()
            except Exception as e:
                self.on_exception(e)

    @abstractmethod
    def action(self) -> None:
        pass
