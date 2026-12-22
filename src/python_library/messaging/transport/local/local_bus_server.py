import contextlib
import errno
import multiprocessing
import os
import signal
import stat
import sys
import threading
import time
from collections.abc import Callable
from datetime import timedelta
from multiprocessing.connection import Connection, wait
from multiprocessing.process import BaseProcess
from types import FrameType, TracebackType
from typing import ClassVar, Self

# Windows에는 fcntl이 없다. Windows의 주소는 named pipe라 남는 소켓 파일이 없으므로 잠그지 않는다(_claim_address).
if sys.platform != "win32":
    import fcntl

from python_library.messaging.transport.in_memory.in_memory_stream_client import (
    InMemoryStreamClient,
)
from python_library.messaging.transport.local.local_bus_manager import LocalBusManager
from python_library.messaging.transport.local.local_stream_client import (
    LocalBusAddress,
)
from python_library.messaging.transport.local.local_transport_info_factory import (
    LocalTransportInfoFactory,
)


class LocalBusServer:
    """같은 서버 안의 프로세스들이 함께 쓰는 LOCAL 버스를 서버 프로세스 하나에 띄운다.

    서버 프로세스 안에 ``InMemoryStreamClient`` 하나를 두고, 다른 프로세스는 ``info_factory()``로 만든 전송으로 multiprocessing proxy를 거쳐 쓴다.
    메시지는 서버 프로세스 메모리에만 있으므로 서버를 내리면 남은 메시지도 사라진다.
    서버를 띄운 프로세스가 어떻게 끝나든(SIGKILL 포함) 서버 프로세스도 따라 내려간다.
    ``start()``와 ``shutdown()``은 ``if __name__ == "__main__":`` 아래에서 부른다(서버 프로세스를 띄우므로, process README와 같은 이유).
    """

    # 서버 프로세스 메모리에 쌓이므로 RedisStreamClient(1일)보다 짧게 남긴다.
    DEFAULT_RETENTION: ClassVar[timedelta] = timedelta(hours=1)
    START_TIMEOUT: ClassVar[timedelta] = timedelta(seconds=30)
    SHUTDOWN_TIMEOUT: ClassVar[timedelta] = timedelta(seconds=10)
    # 이 간격마다 모든 주소를 자른다. fetch가 자르는 주소는 읽는 주소뿐이라 죽은 인스턴스의 주소에는 항목이 계속 쌓인다.
    SWEEP_INTERVAL: ClassVar[timedelta] = timedelta(minutes=1)
    _AUTHKEY_BYTES: ClassVar[int] = 32
    _LOCK_SUFFIX: ClassVar[str] = ".lock"

    def __init__(
        self,
        address: LocalBusAddress | None = None,
        authkey: bytes | None = None,
        retention: timedelta | None = None,
    ) -> None:
        """``address``가 ``None``이면 플랫폼 기본 방식(Linux는 임시 유닉스 소켓)으로 정하고, ``authkey``가 ``None``이면 무작위로 만든다.

        ``retention``은 처리가 끝난 메시지를 남길 기간이고 ``None``이면 ``DEFAULT_RETENTION``이다. 음수면 ``ValueError``를 던진다.
        """
        retention = self.DEFAULT_RETENTION if retention is None else retention
        if retention < timedelta(0):
            raise ValueError("retention must not be negative")
        self._requested_address = address
        self._authkey = os.urandom(self._AUTHKEY_BYTES) if authkey is None else authkey
        self._retention = retention
        self._address: LocalBusAddress | None = None
        self._process: multiprocessing.Process | None = None

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.shutdown()

    @property
    def address(self) -> LocalBusAddress:
        """서버가 접속을 받는 주소. 시작하기 전이면 ``RuntimeError``를 던진다."""
        if self._address is None:
            raise RuntimeError("local bus server is not started")
        return self._address

    def start(self) -> None:
        """서버 프로세스를 띄우고 접속을 받을 수 있을 때까지 기다린다.

        이미 시작했으면 ``RuntimeError``를, ``START_TIMEOUT`` 안에 준비되지 않으면 ``TimeoutError``를 던진다.
        """
        if self._process is not None:
            raise RuntimeError("local bus server is already started")
        reader, writer = multiprocessing.Pipe(duplex=False)
        # daemon이면 shutdown()을 부르지 않고 끝나도 부모 프로세스가 정상 종료할 때 함께 내린다.
        # 부모가 비정상 종료하는 경우는 서버 프로세스가 직접 알아채고 내려간다(_exit_when_parent_exits).
        process = multiprocessing.Process(
            target=LocalBusServer._serve,
            args=(
                self._requested_address,
                self._authkey,
                self._retention,
                self.SWEEP_INTERVAL,
                writer,
            ),
            name="LocalBusServer",
            daemon=True,
        )
        process.start()
        # 부모가 쓰는 쪽을 닫아 두어야 서버 프로세스가 주소를 보내기 전에 죽으면 recv가 EOFError로 끝난다.
        writer.close()
        try:
            address = self._receive_address(process, reader)
        # 기다리는 중에 Ctrl+C 등으로 끊겨도 서버 프로세스를 남기지 않는다. _process를 정하기 전이라 shutdown()으로 내릴 수 없다.
        except BaseException:
            self._stop(process)
            raise
        finally:
            reader.close()
        self._address = address
        self._process = process

    def shutdown(self) -> None:
        """서버 프로세스를 내린다. 남은 메시지는 사라지고, 이 서버에 접속한 클라이언트는 ``ConnectionError``를 던진다.

        시작하지 않았거나 이미 내렸으면 아무것도 하지 않는다.
        """
        if self._process is None:
            return
        self._stop(self._process)
        self._process = None

    def info_factory(self) -> LocalTransportInfoFactory:
        """이 서버에 접속하는 부품 팩토리. pickle해서 자식 프로세스로 넘길 수 있다."""
        return LocalTransportInfoFactory(self.address, self._authkey)

    @classmethod
    def _receive_address(
        cls, process: multiprocessing.Process, reader: Connection
    ) -> LocalBusAddress:
        if not reader.poll(cls.START_TIMEOUT.total_seconds()):
            raise TimeoutError("local bus server did not start in time")
        try:
            return reader.recv()
        except EOFError:
            process.join(cls.SHUTDOWN_TIMEOUT.total_seconds())
            raise RuntimeError(
                f"local bus server exited before it started (exitcode {process.exitcode})"
            ) from None

    @classmethod
    def _stop(cls, process: multiprocessing.Process) -> None:
        # SIGTERM을 받은 서버 프로세스는 정상 종료 절차를 밟아 유닉스 소켓 파일과 임시 폴더를 지운다(_serve 참고).
        process.terminate()
        process.join(cls.SHUTDOWN_TIMEOUT.total_seconds())
        if process.is_alive():
            process.kill()
            process.join()

    @staticmethod
    def _serve(
        address: LocalBusAddress | None,
        authkey: bytes,
        retention: timedelta,
        sweep_interval: timedelta,
        writer: Connection,
    ) -> None:
        # 터미널의 Ctrl+C는 같은 프로세스 그룹 전체에 가므로, 부모가 받아 shutdown()으로 내리게 무시한다(BaseManager와 같다).
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        # 기본 SIGTERM 처리는 곧바로 끝나 정리 코드가 돌지 않는다. SystemExit로 바꾸면 serve_forever가 받아 정상 종료한다.
        signal.signal(signal.SIGTERM, LocalBusServer._exit_on_signal)
        # 주소를 정했으면 bind하기 전에 잠그고, 죽은 서버가 남긴 소켓 파일을 지운다(_lock_address 참고).
        locked = LocalBusServer._lock_address(address)
        if locked is not None:
            LocalBusServer._remove_left_socket(locked)
        bus = InMemoryStreamClient(retention=retention)
        parent = multiprocessing.parent_process()
        if parent is not None:
            LocalBusServer._start_daemon_thread(
                LocalBusServer._exit_when_any_ready,
                LocalBusServer._parent_exit_handles(parent),
            )
        LocalBusServer._start_daemon_thread(
            LocalBusServer._sweep_forever, bus, sweep_interval
        )

        # 버스 인스턴스 하나를 모든 접속이 함께 쓰도록, 이 프로세스에서만 쓰는 하위 클래스에 그 인스턴스를 돌려주는 함수를 등록한다.
        class ServingManager(LocalBusManager):
            pass

        ServingManager.register(
            LocalBusManager.TYPE_ID,
            callable=lambda: bus,
            exposed=LocalBusManager.EXPOSED,
        )
        server = ServingManager(address=address, authkey=authkey).get_server()
        # 정하지 않은 주소는 새 임시 폴더라 남은 파일이 없으므로 bind한 뒤에 잠근다. 잠그지 않으면 다른 서버가 이 주소를 정해
        # 띄울 때 잠금을 얻고 살아 있는 이 서버의 소켓 파일을 지운다.
        if address is None:
            LocalBusServer._lock_address(server.address)
        writer.send(server.address)
        writer.close()
        server.serve_forever()

    @staticmethod
    def _start_daemon_thread(target: Callable[..., None], *args: object) -> None:
        threading.Thread(target=target, args=args, daemon=True).start()

    @classmethod
    def _lock_address(cls, address: LocalBusAddress | None) -> str | None:
        # SIGKILL된 서버는 유닉스 소켓 파일을 지우지 못해, 같은 주소로 다시 띄우면 bind가 실패한다. 소켓에 접속해 보는 방식은
        # 살아 있는 서버의 접속 수락 스레드를 죽일 수 있어서(인증 중 EOFError를 잡지 않는다), 서버가 사는 동안 잠그는 파일로 판단한다.
        # 잠금 파일은 이 프로세스가 끝날 때까지 열어 두고, 어떻게 끝나든 운영체제가 잠금을 푼다.
        # 잠근 소켓 경로를 돌려준다. 정하지 않은 주소와 파일이 없는 주소(TCP, 리눅스 추상 소켓, Windows named pipe)는 잠그지 않고 None이다.
        if sys.platform == "win32":
            return None
        if not isinstance(address, str) or address.startswith("\0"):
            return None
        lock = os.open(address + cls._LOCK_SUFFIX, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(lock)
            raise OSError(
                errno.EADDRINUSE, "another local bus server uses this address", address
            ) from None
        return address

    @staticmethod
    def _remove_left_socket(address: str) -> None:
        # 잠금을 얻었으면 이 주소의 서버는 살아 있지 않으므로, 남은 소켓 파일은 죽은 서버가 남긴 것이다. 소켓이 아닌 파일은 건드리지 않는다.
        with contextlib.suppress(FileNotFoundError):
            if stat.S_ISSOCK(os.lstat(address).st_mode):
                os.unlink(address)

    @staticmethod
    def _parent_exit_handles(parent: BaseProcess) -> list[int]:
        # sentinel은 부모가 가진 파이프의 쓰는 쪽이 모두 닫혀야 알린다. fork로 띄운 부모의 자식도 그 쪽을 물려받으므로,
        # 그 자식이 남아 있으면 부모가 죽어도 알리지 않는다. 리눅스는 pidfd로 부모 프로세스 자체의 종료도 기다린다.
        # 부모가 start()에서 주소를 기다리는 동안 열므로, pid가 다른 프로세스에 다시 쓰였을 걱정은 없다.
        handles = [parent.sentinel]
        if parent.pid is not None:
            with contextlib.suppress(AttributeError, OSError):
                handles.append(os.pidfd_open(parent.pid))
        return handles

    @staticmethod
    def _exit_when_any_ready(handles: list[int]) -> None:
        # daemon 프로세스는 부모가 정상 종료할 때만 함께 내려가므로, 부모가 SIGKILL 등으로 죽으면 고아로 남아 주소를 붙잡는다.
        # 신호 처리기는 메인 스레드에서 돌므로, 자신에게 SIGTERM을 보내 shutdown()과 같은 정상 종료 절차를 밟는다.
        wait(handles)
        os.kill(os.getpid(), signal.SIGTERM)

    @staticmethod
    def _sweep_forever(bus: InMemoryStreamClient, interval: timedelta) -> None:
        while True:
            time.sleep(interval.total_seconds())
            bus.trim_all()

    @staticmethod
    def _exit_on_signal(signum: int, frame: FrameType | None) -> None:
        # 부모와 함께 SIGTERM을 받으면 부모 감시 스레드가 한 번 더 보낸다. 정리 중에 다시 SystemExit가 나면
        # multiprocessing 종료 처리(Exception만 잡는다)를 빠져나가 소켓 파일과 임시 폴더가 남으므로 첫 신호만 받는다.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise SystemExit(0)
