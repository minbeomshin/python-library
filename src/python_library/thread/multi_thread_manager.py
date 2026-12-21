from python_library.job_queue.job_queue import IJobQueue, JobQueue
from python_library.thread.queue_thread import IQueueThread, QueueThread


class MultiThreadManager[T](QueueThread[T]):
    def __init__(self, name: str | None = None) -> None:
        super().__init__(name=name)

        self._threads: list[IQueueThread[T]] = list()

        self._shared_job_queue: IJobQueue[T] = JobQueue[T]()
        self._shared_queue: dict[str, IJobQueue[T]] = dict()

        self._allocate_shared_queue()

    def append(self, thread: IQueueThread[T]) -> None:
        thread.set_shared_job_queue(self._shared_job_queue)
        thread.set_shared_queue(self._shared_queue)
        self._threads.append(thread)

    def run(self) -> None:
        try:
            for thread in self._threads:
                thread.start()

            self.action()

            for thread in self._threads:
                thread.join()

        except Exception as e:
            self.on_exception(e)

    def action(self) -> None:
        pass

    def stop(self) -> None:
        for thread in self._threads:
            thread.stop()
        super().stop()
