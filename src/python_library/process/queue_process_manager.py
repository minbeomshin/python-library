from collections.abc import MutableMapping
from multiprocessing import Manager
from queue import Queue

from python_library.process.multi_process_manager import MultiProcessManager
from python_library.process.process import IProcess
from python_library.process.queue_process import IQueueProcess, get_or_none


class QueueProcessManager[T](MultiProcessManager):
    """``MultiProcessManager``에 프로세스끼리 함께 쓰는 공유 큐를 더한다. ``T``는 큐에 넣는 아이템의 타입이다."""

    def __init__(self) -> None:
        super().__init__()
        self._manager = Manager()

        self._shared_job_queue: Queue = self._manager.Queue()
        self._shared_queue: MutableMapping[str, Queue] = self._manager.dict()

        self._allocate_shared_queue(self.name)

    def append(self, process: IProcess) -> None:
        """시작할 프로세스를 넣는다. ``IQueueProcess``면 공유 큐도 연결한다."""
        if not isinstance(process, IQueueProcess):
            super().append(process)
            return

        process.set_shared_job_queue(self._shared_job_queue)
        process.set_shared_queue(self._shared_queue)
        self._allocate_shared_queue(process.name)
        self._process_list.append(process)

    def _allocate_shared_queue(self, process_name: str) -> None:
        if process_name not in self._shared_queue:
            self._shared_queue[process_name] = self._manager.Queue()

    ##########################################################################

    def push_shared_job_queue(self, item: T) -> None:
        self._shared_job_queue.put(item)

    def pop_shared_job_queue(self, timeout: float = 0) -> T | None:
        return get_or_none(self._shared_job_queue, timeout)

    def size_shared_job_queue(self) -> int:
        return self._shared_job_queue.qsize()

    ##########################################################################

    def push_shared_queue(self, process_name: str, item: T) -> None:
        self._shared_queue[process_name].put(item)

    def pop_shared_queue(self, process_name: str, timeout: float = 0) -> T | None:
        return get_or_none(self._shared_queue[process_name], timeout)

    def size_shared_queue(self, process_name: str) -> int:
        return self._shared_queue[process_name].qsize()

    ##########################################################################

    def shutdown(self, timeout: float = 10.0) -> None:
        """하위 프로세스를 정리한 뒤 공유 큐를 들고 있는 ``multiprocessing.Manager`` 서버 프로세스를 종료한다.

        도중에 예외가 나도 서버 프로세스는 종료한다. 종료 뒤에는 공유 큐를 쓸 수 없다.
        """
        try:
            super().shutdown(timeout)
        finally:
            self._manager.shutdown()
