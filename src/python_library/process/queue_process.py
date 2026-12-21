from abc import abstractmethod
from collections.abc import MutableMapping
from queue import Empty, Queue

from python_library.process.process import IProcess, abProcess


def get_or_none[T](queue: Queue[T], timeout: float) -> T | None:
    try:
        return queue.get(timeout=timeout)
    except Empty:
        return None


class IQueueProcess[T](IProcess):
    @abstractmethod
    def set_shared_job_queue(self, shared_job_queue: Queue) -> None: ...

    @abstractmethod
    def push_shared_job_queue(self, item: T) -> None: ...

    @abstractmethod
    def pop_shared_job_queue(self, timeout: float = 0) -> T | None: ...

    @abstractmethod
    def size_shared_job_queue(self) -> int: ...

    @abstractmethod
    def set_shared_queue(self, shared_queue: MutableMapping[str, Queue]) -> None: ...

    @abstractmethod
    def push_shared_queue(self, process_name: str, item: T) -> None: ...

    @abstractmethod
    def pop_shared_queue(self, process_name: str, timeout: float = 0) -> T | None: ...

    @abstractmethod
    def size_shared_queue(self, process_name: str) -> int: ...


class QueueProcess[T](abProcess, IQueueProcess[T]):
    def __init__(self, name: str | None = None) -> None:
        super().__init__(name=name)
        self._shared_job_queue: Queue | None = None
        self._shared_queue: MutableMapping[str, Queue] | None = None

    ##########################################################################

    def set_shared_job_queue(self, shared_job_queue: Queue) -> None:
        self._shared_job_queue = shared_job_queue

    def push_shared_job_queue(self, item: T) -> None:
        self._shared_job_queue.put(item)

    def pop_shared_job_queue(self, timeout: float = 0) -> T | None:
        assert self._shared_job_queue is not None
        return get_or_none(self._shared_job_queue, timeout)

    def size_shared_job_queue(self) -> int:
        return self._shared_job_queue.qsize()

    ##########################################################################

    def set_shared_queue(self, shared_queue: MutableMapping[str, Queue]) -> None:
        self._shared_queue = shared_queue

    def push_shared_queue(self, process_name: str, item: T) -> None:
        self._shared_queue[process_name].put(item)

    def pop_shared_queue(self, process_name: str, timeout: float = 0) -> T | None:
        return get_or_none(self._shared_queue[process_name], timeout)

    def size_shared_queue(self, process_name: str) -> int:
        return self._shared_queue[process_name].qsize()


class QueueProcessing[T](QueueProcess[T]):
    def run(self) -> None:
        while not self.is_stop():
            try:
                self.action()
            except Exception as e:
                self.on_exception(e)

    @abstractmethod
    def action(self) -> None:
        pass
