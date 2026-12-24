from python_library.thread.queue_thread import IQueueThread
from python_library.thread.thread import IThread, abThread


class MultiThreadManager(abThread):
    """여러 스레드를 함께 시작하고 정지한다. 공유 큐가 필요하면 ``QueueThreadManager``를 쓴다."""

    def __init__(self, name: str | None = None) -> None:
        super().__init__(name=name)
        self._threads: list[IThread] = []

    def append(self, thread: IThread) -> None:
        # 큐 없이 시작하면 스레드가 큐를 처음 쓸 때에야 실패하므로 여기서 막는다
        if isinstance(thread, IQueueThread):
            raise TypeError(
                f"{thread.name} needs shared queues, use QueueThreadManager"
            )
        self._add_thread(thread)

    def _add_thread(self, thread: IThread) -> None:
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
