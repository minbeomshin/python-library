from python_library.process.process import IProcess
from python_library.process.queue_process import IQueueProcess
from python_library.thread.thread import abThread


class MultiProcessManager(abThread):
    """여러 프로세스를 함께 시작하고 정지한다. 공유 큐가 필요하면 ``QueueProcessManager``를 쓴다."""

    def __init__(self) -> None:
        super().__init__()
        self._process_list: list[IProcess] = []

    def append(self, process: IProcess) -> None:
        # 큐 없이 시작하면 자식 프로세스가 큐를 처음 쓸 때에야 실패하므로 여기서 막는다
        if isinstance(process, IQueueProcess):
            raise TypeError(
                f"{process.name} needs shared queues, use QueueProcessManager"
            )
        self._process_list.append(process)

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
        """하위 프로세스에 정지를 알리고 끝나기를 기다린다.

        ``stop()``으로 정지를 알리고 매니저 스레드가 하위 프로세스를 거두기를 최대 ``timeout``초 기다린다.
        그때까지 매니저 스레드가 끝나지 않으면 하위 프로세스에 ``terminate()``를 보내고 최대 ``timeout``초 더 기다린다.
        매니저 스레드가 이미 끝났거나 시작하지 않았으면 하위 프로세스를 기다리거나 terminate하지 않는다.
        매니저 스레드 밖에서 부른다. 여러 번 불러도 된다.
        """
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
