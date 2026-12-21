from abc import ABC, abstractmethod
from collections import deque
from threading import Condition, Lock


class IJobQueue[T](ABC):
    @abstractmethod
    def append(self, item: T) -> None:
        pass

    @abstractmethod
    def pop(self, timeout: float = 0) -> T | None:
        pass

    @abstractmethod
    def size(self) -> int:
        pass

    @abstractmethod
    def clear(self) -> None:
        pass

    @abstractmethod
    def is_empty(self) -> bool:
        pass


class JobQueue[T](IJobQueue[T]):
    def __init__(self) -> None:
        self._job_queue: deque[T] = deque()
        self._lock = Lock()
        self._not_empty = Condition(self._lock)

    def append(self, item: T) -> None:
        with self._not_empty:
            self._job_queue.append(item)
            self._not_empty.notify()

    def pop(self, timeout: float = 0) -> T | None:
        with self._not_empty:
            if not self._not_empty.wait_for(lambda: len(self._job_queue) > 0, timeout):
                return None
            return self._job_queue.popleft()

    def size(self) -> int:
        with self._lock:
            return len(self._job_queue)

    def clear(self) -> None:
        with self._lock:
            self._job_queue.clear()

    def is_empty(self) -> bool:
        with self._lock:
            return len(self._job_queue) == 0
