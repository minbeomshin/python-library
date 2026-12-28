import contextlib
import os
import signal
from multiprocessing.connection import wait
from multiprocessing.process import BaseProcess

from python_library.thread.thread import abThread


class ParentExitWatcher(abThread):
    """부모 프로세스가 어떻게 끝나든 이 프로세스에 SIGTERM을 보낸다."""

    def __init__(self, parent: BaseProcess) -> None:
        super().__init__()
        self.daemon = True
        self._handles = self._exit_handles(parent)

    def action(self) -> None:
        # daemon 프로세스는 부모가 정상 종료할 때만 함께 내려가므로, 부모가 SIGKILL 등으로 죽으면 고아로 남아 주소를 붙잡는다.
        # 신호 처리기는 메인 스레드에서 돌므로, 자신에게 SIGTERM을 보내 shutdown()과 같은 정상 종료 절차를 밟는다.
        wait(self._handles)
        os.kill(os.getpid(), signal.SIGTERM)

    @staticmethod
    def _exit_handles(parent: BaseProcess) -> list[int]:
        # sentinel은 부모가 가진 파이프의 쓰는 쪽이 모두 닫혀야 알린다. fork로 띄운 부모의 자식도 그 쪽을 물려받으므로,
        # 그 자식이 남아 있으면 부모가 죽어도 알리지 않는다. 리눅스는 pidfd로 부모 프로세스 자체의 종료도 기다린다.
        # 부모가 start()에서 주소를 기다리는 동안 열므로, pid가 다른 프로세스에 다시 쓰였을 걱정은 없다.
        handles = [parent.sentinel]
        if parent.pid is not None:
            with contextlib.suppress(AttributeError, OSError):
                handles.append(os.pidfd_open(parent.pid))
        return handles
