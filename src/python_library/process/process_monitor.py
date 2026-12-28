import threading
import traceback
from collections.abc import Callable
from datetime import timedelta
from multiprocessing.process import BaseProcess
from typing import ClassVar

from python_library.process.process import IProcess
from python_library.thread.thread import abFixedDelayThreading


class ProcessMonitor(abFixedDelayThreading):
    """실행 중인 프로세스를 지켜보다가 비정상 종료를 ``on_abnormal_exit(프로세스 이름, exitcode)``로 알린다.

    프로세스를 시작하거나 정지하지 않는다. 지켜보는 프로세스가 모두 끝나면 스스로 끝난다.
    콜백은 감시 스레드에서 부르므로 이 안에서 ``join()``을 부르지 않는다.
    ``exitcode``가 0이거나 ``mute()``를 부른 뒤의 종료는 알리지 않는다.
    ``stop()``은 감시 자체를 끝내므로, 알림만 끄려면 ``mute()``를 쓴다.
    """

    # sentinel로 바로 깨어나지 않고 주기로 확인한다. 종료 순간에 읽으면 다른 스레드의 multiprocessing 호출과
    # 겹쳐 정상 종료가 255(forkserver)나 None(fork·spawn)으로 읽히기 쉽다
    _INTERVAL: ClassVar[float] = 0.1

    # forkserver가 죽어 종료 상태를 읽지 못해도 255가 되므로, 프로세스는 살아 있을 수 있다
    _UNKNOWN_EXITCODE: ClassVar[int] = 255

    def __init__(self, on_abnormal_exit: Callable[[str, int], None]) -> None:
        super().__init__(timedelta(seconds=self._INTERVAL))
        # 매니저를 정리하지 않은 프로그램의 종료를 막지 않게 한다
        self.daemon = True
        self._on_abnormal_exit = on_abnormal_exit
        self._running: list[BaseProcess] = []
        self._exited: set[IProcess | BaseProcess] = set()
        self._muted = threading.Event()

    def append(self, process: BaseProcess) -> None:
        """지켜볼 프로세스를 넣는다. 이미 시작한 프로세스를 감시의 ``start()`` 전에 넣는다."""
        self._running.append(process)

    def mute(self) -> None:
        self._muted.set()

    def has_exited(self, process: IProcess) -> bool:
        """감시 스레드가 종료를 확인했는지 반환한다.

        막 끝났거나 종료 상태를 읽지 못한(255) 프로세스는 ``False``일 수 있다.
        """
        return process in self._exited

    def action(self) -> None:
        exitcodes = {process: self._read_exitcode(process) for process in self._running}
        self._running = [
            process for process, exitcode in exitcodes.items() if exitcode is None
        ]
        self._exited.update(
            process
            for process, exitcode in exitcodes.items()
            if exitcode not in (None, self._UNKNOWN_EXITCODE)
        )

        # 콜백이 mute()를 불러도 함께 죽은 나머지를 빠뜨리지 않도록 알리기 전에 확인한다
        if not self._muted.is_set():
            for process, exitcode in exitcodes.items():
                if exitcode:
                    self._notify(process.name, exitcode)

        if not self._running:
            self.stop()

    @staticmethod
    def _read_exitcode(process: BaseProcess) -> int | None:
        try:
            return process.exitcode
        except ValueError:
            # 끝난 프로세스만 close()할 수 있다. exitcode는 더 읽을 수 없으므로 정상 종료로 본다
            return 0

    def _notify(self, process_name: str, exitcode: int) -> None:
        # 콜백이 sys.exit()를 불러도 감시가 끝나 나머지 프로세스를 거두지 못하는 일이 없게 한다
        try:
            self._on_abnormal_exit(process_name, exitcode)
        except BaseException:
            traceback.print_exc()
