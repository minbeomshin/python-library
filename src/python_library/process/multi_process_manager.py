from collections.abc import MutableMapping
from multiprocessing import Manager
from queue import Queue

from python_library.process.queue_process import IQueueProcess, get_or_none
from python_library.thread.thread import abThread


class MultiProcessManager[T](abThread):
    def __init__(self) -> None:
        super().__init__()
        self._manager = Manager()

        self._process_list: list[IQueueProcess[T]] = list()

        self._shared_job_queue: Queue = self._manager.Queue()
        self._shared_queue: MutableMapping[str, Queue] = self._manager.dict()

        self._allocate_shared_queue(self.name)

    def append(self, process: IQueueProcess[T]) -> None:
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

    def start(self) -> None:
        """하위 프로세스를 호출한 스레드에서 시작한 뒤 매니저 스레드를 시작한다.

        하위 프로세스 시작이 실패하면 그 예외가 호출한 쪽으로 던져지고 매니저 스레드는 시작하지 않는다.
        """
        # Thread.start()의 중복 시작 검사보다 하위 프로세스 시작이 먼저 오므로 여기서 먼저 막는다
        if self.ident is not None:
            raise RuntimeError("threads can only be started once")

        for process in self._process_list:
            process.start()

        super().start()

    def run(self) -> None:
        try:
            self.action()

            for process in self._process_list:
                process.join()

        except Exception as e:
            self.on_exception(e)

    def action(self) -> None:
        pass

    def stop(self):
        for process in self._process_list:
            process.stop()

        super().stop()

    def shutdown(self, timeout: float = 10.0) -> None:
        """하위 프로세스에 정지를 알리고 ``multiprocessing.Manager`` 서버 프로세스를 종료한다.

        ``stop()``으로 정지를 알리고 매니저 스레드가 하위 프로세스를 거두기를 최대 ``timeout``초 기다린다.
        그때까지 매니저 스레드가 끝나지 않으면 하위 프로세스에 ``terminate()``를 보내고 최대 ``timeout``초 더 기다린다.
        매니저 스레드가 이미 끝났거나 시작하지 않았으면 하위 프로세스를 기다리거나 terminate하지 않는다.
        도중에 예외가 나도 Manager 서버 프로세스는 종료한다.
        매니저 스레드 밖에서 부른다. 종료 뒤에는 공유 큐를 쓸 수 없다. 여러 번 불러도 된다.
        """
        try:
            self.stop()
            if self.is_alive():
                self.join(timeout)
            if self.is_alive():
                # 매니저 스레드가 하위 프로세스를 join하는 중이다. is_alive()로 확인하면 forkserver에서
                # 두 스레드가 종료 상태를 함께 읽어 exitcode가 255로 남으므로 pid로만 고르고 terminate한다.
                for process in self._process_list:
                    if process.pid is not None:
                        process.terminate()
                self.join(timeout)
        finally:
            self._manager.shutdown()
