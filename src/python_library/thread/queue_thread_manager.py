from python_library.job_queue.job_queue import IJobQueue, JobQueue
from python_library.thread.multi_thread_manager import MultiThreadManager
from python_library.thread.queue_thread import IQueueThread
from python_library.thread.thread import IThread


class QueueThreadManager[T](MultiThreadManager):
    """``MultiThreadManager``에 스레드끼리 함께 쓰는 공유 큐를 더한다. ``T``는 큐에 넣는 아이템의 타입이다."""

    def __init__(self, name: str | None = None) -> None:
        super().__init__(name=name)
        self._shared_job_queue: IJobQueue[T] = JobQueue[T]()
        self._shared_queue: dict[str, IJobQueue[T]] = {self.name: JobQueue[T]()}

    def append(self, thread: IThread) -> None:
        """시작할 스레드를 넣는다. ``IQueueThread``면 공유 큐도 연결한다."""
        if not isinstance(thread, IQueueThread):
            super().append(thread)
            return

        thread.set_shared_job_queue(self._shared_job_queue)
        thread.set_shared_queue(self._shared_queue)
        self._add_thread(thread)

    ##########################################################################

    def push_shared_job_queue(self, item: T) -> None:
        self._shared_job_queue.append(item)

    def pop_shared_job_queue(self, timeout: float = 0) -> T | None:
        return self._shared_job_queue.pop(timeout)

    def size_shared_job_queue(self) -> int:
        return self._shared_job_queue.size()

    ##########################################################################

    def push_shared_queue(self, name: str, item: T) -> None:
        self._shared_queue[name].append(item)

    def pop_shared_queue(self, name: str, timeout: float = 0) -> T | None:
        return self._shared_queue[name].pop(timeout)

    def size_shared_queue(self, name: str) -> int:
        return self._shared_queue[name].size()
