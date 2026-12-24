import threading
import time
from multiprocessing.process import BaseProcess

from python_library.process.process import IProcess
from python_library.process.process_monitor import ProcessMonitor
from python_library.process.queue_process import IQueueProcess
from python_library.thread.thread import abThread


class MultiProcessManager(abThread):
    """여러 프로세스를 함께 시작하고 정지한다. 공유 큐가 필요하면 ``QueueProcessManager``를 쓴다."""

    def __init__(self) -> None:
        super().__init__()
        self._process_list: list[IProcess] = []
        self._monitor = ProcessMonitor(self._forward_abnormal_exit)
        self._is_start_requested = False
        self._start_finished = threading.Event()

    def append(self, process: IProcess) -> None:
        # 큐 없이 시작하면 자식 프로세스가 큐를 처음 쓸 때에야 실패하므로 여기서 막는다
        if isinstance(process, IQueueProcess):
            raise TypeError(
                f"{process.name} needs shared queues, use QueueProcessManager"
            )
        self._add_process(process)

    def _add_process(self, process: IProcess) -> None:
        if self._is_start_requested:
            raise RuntimeError("cannot append a process after start()")
        self._process_list.append(process)

    ##########################################################################

    def start(self) -> None:
        """하위 프로세스를 호출한 스레드에서 시작한 뒤 매니저 스레드를 시작한다.

        하위 프로세스 시작이 실패하면 그 예외가 호출한 쪽으로 던져지고 매니저 스레드는 시작하지 않는다.
        앞서 시작한 것은 그대로 두므로 ``shutdown()``으로 정리한다.
        """
        # 다시 시작하면 감시 스레드가 바뀌어 이미 실행 중인 프로세스를 놓친다
        if self._is_start_requested:
            raise RuntimeError("manager can only be started once")

        targets: list[BaseProcess] = []
        for process in self._process_list:
            # 감시에 쓰는 exitcode는 IProcess에 없는 multiprocessing.Process의 속성이다
            if not isinstance(process, BaseProcess):
                raise TypeError(
                    f"manager requires multiprocessing.Process, got {type(process).__name__}"
                )
            # 매니저가 띄우지 않은 프로세스를 shutdown()이 terminate하지 않게 한다
            if self._is_launched(process):
                raise RuntimeError(f"{process.name} is already started")
            targets.append(process)

        self._is_start_requested = True
        try:
            self._start_processes(targets)
            super().start()
        finally:
            self._start_finished.set()

    def _start_processes(self, processes: list[BaseProcess]) -> None:
        try:
            for process in processes:
                try:
                    process.start()
                finally:
                    # start()를 오버라이드한 쪽이 프로세스를 띄운 뒤 예외를 내도 거둘 수 있게 한다
                    if self._is_launched(process):
                        self._monitor.append(process)
        finally:
            # 도중에 실패해도 앞서 시작한 것을 shutdown()으로 거둘 수 있게 감시한다
            self._start_monitor()

    @staticmethod
    def _is_launched(process: BaseProcess) -> bool:
        try:
            return process.pid is not None
        except ValueError:
            # close()한 프로세스다. start() 안에서 close()했어도 감시에 넘겨야 끝난 것으로 기록되어 stop()이 건너뛴다
            return True

    def _start_monitor(self) -> None:
        try:
            self._monitor.start()
        except RuntimeError:
            # 스레드 수 한도 등으로 감시할 수 없으면 거둘 방법이 없으므로 프로세스를 남기지 않는다
            self._terminate_processes()
            raise

    def run(self) -> None:
        try:
            self.action()
            # 종료 상태는 감시 스레드만 읽어야 하므로 프로세스를 직접 join하지 않는다
            self._monitor.join()

        except Exception as e:
            self.on_exception(e)

    def action(self) -> None:
        pass

    ##########################################################################

    def _forward_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        # 감시는 매니저 스레드보다 먼저 시작하므로, on_abnormal_exit()가 시작 전의 매니저를 보지 않게 기다린다
        self._start_finished.wait()
        self.on_abnormal_exit(process_name, exitcode)

    def on_abnormal_exit(self, process_name: str, exitcode: int) -> None:
        """하위 프로세스가 비정상 종료하면 불린다. 알림이 필요하면 오버라이드한다.

        감시 스레드에서 불리므로 이 안에서 ``shutdown()``이나 매니저의 ``join()``을 부르지 않는다.
        ``exitcode``가 0이거나 매니저에 ``stop()``·``shutdown()``을 부른 뒤의 종료는 알리지 않는다.
        ``exitcode`` 255는 종료 상태를 읽지 못한 것일 수 있어, 정상 종료했거나 아직 실행 중일 수도 있다.
        """

    ##########################################################################

    def stop(self) -> None:
        # 정지 신호를 받은 프로세스의 종료를 비정상 종료로 알리지 않도록 신호보다 먼저 끈다
        self._monitor.mute()

        for process in self._process_list:
            # SIGKILL로 죽은 프로세스가 Event의 잠금을 쥔 채 끝났으면 process.stop()이 영영 기다린다
            if not self._monitor.has_exited(process):
                process.stop()

        super().stop()

    def shutdown(self, timeout: float = 10.0) -> None:
        """하위 프로세스에 정지를 알리고 끝나기를 기다린다.

        ``stop()``으로 정지를 알리고 매니저 스레드와 하위 프로세스가 끝나기를 최대 ``timeout``초 기다린다.
        그때까지 끝나지 않으면 하위 프로세스에 ``terminate()``를 보내고 최대 ``timeout``초 더 기다린다.
        매니저의 ``start()`` 없이 직접 시작한 하위 프로세스는 기다리거나 terminate하지 않는다.
        매니저 스레드와 ``on_abnormal_exit()`` 밖에서 부른다. 여러 번 불러도 된다.
        """
        self.stop()
        if not self._join_threads(timeout):
            self._terminate_processes()
            self._join_threads(timeout)

    def _terminate_processes(self) -> None:
        self._monitor.mute()

        # is_alive()로 확인하면 forkserver에서 감시 스레드와 종료 상태를 함께 읽어 exitcode가 255로 남으므로
        # pid로만 고른다
        for process in self._process_list:
            try:
                if process.pid is not None:
                    process.terminate()
            except ValueError:
                # close()한 프로세스는 이미 끝났다
                continue

    def _join_threads(self, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        if self.is_alive():
            self.join(timeout)
        # action() 예외로 매니저 스레드가 먼저 끝났으면 감시 스레드만 남아 있다
        if self._monitor.is_alive():
            self._monitor.join(max(0.0, deadline - time.monotonic()))
        return not self.is_alive() and not self._monitor.is_alive()
