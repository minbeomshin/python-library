import threading
import time
from collections.abc import Mapping
from datetime import timedelta
from multiprocessing import managers
from multiprocessing.connection import Client
from multiprocessing.managers import BaseProxy, RemoteError, Token
from typing import Any, ClassVar, Self

from python_library.messaging.transport.local.local_bus_manager import LocalBusManager
from python_library.messaging.transport.stream_client import IStreamClient
from python_library.messaging.transport.stream_entry import StreamEntry

type LocalBusAddress = str | tuple[str, int]


class LocalStreamClient(IStreamClient):
    """LOCAL 버스 서버(``LocalBusServer``)의 버스에 명령을 넘기는 multiprocessing proxy 어댑터.

    계약 규칙은 서버 프로세스 안의 ``InMemoryStreamClient``가 지키고, 이 클래스는 호출을 그대로 넘긴다.
    여러 스레드가 함께 써도 된다(proxy가 스레드마다 연결을 따로 둔다). 서버에 닿지 못하면 ``ConnectionError``를 던진다.
    서버를 같은 주소로 다시 띄우면, 스레드마다 처음 한 번은 ``ConnectionError``를 던지고 그 뒤 호출은 새 서버에 다시 접속한다.
    """

    # 서버의 대기는 이 클라이언트가 죽어도 멈추지 않는다. 길게 기다리게 두면 그사이 온 메시지를 죽은 소비자가 넘겨받아
    # claim_idle 뒤에야 다른 소비자에게 가므로, 이 간격으로 잘라 다시 부른다. RedisStreamClient.CLAIM_CHECK_INTERVAL과 같은 값이다.
    MAX_SERVER_WAIT: ClassVar[timedelta] = timedelta(seconds=1)

    def __init__(self, address: LocalBusAddress, authkey: bytes) -> None:
        """접속은 처음 호출할 때 한다. 만들 때 서버에 닿는지 확인하려면 ``connect()``를 쓴다."""
        self._address = address
        self._authkey = authkey
        self._lock = threading.Lock()
        self._bus: BaseProxy | None = None

    @classmethod
    def connect(cls, address: LocalBusAddress, authkey: bytes) -> Self:
        """서버에 접속해 둔 클라이언트를 만든다. 서버에 닿지 못하면 ``ConnectionError``를 던진다."""
        client = cls(address, authkey)
        client._current_bus()
        return client

    def append(self, address: str, fields: Mapping[str, str]) -> None:
        self._call("append", address, dict(fields))

    def entries(self, address: str) -> list[dict[str, str]]:
        """주소에 쌓인 필드를 그룹 상태와 상관없이 그대로 돌려준다. 코덱을 거치지 않고 확인할 때 쓴다."""
        return self._call("entries", address)

    def trim(self, address: str) -> int:
        """처리가 끝나고 보존 기간이 지난 항목을 지우고 지운 수를 돌려준다(``InMemoryStreamClient.trim()``)."""
        return self._call("trim", address)

    def fetch(
        self,
        address: str,
        group: str | None,
        consumer: str,
        max_count: int,
        claim_idle: timedelta,
        wait: timedelta,
    ) -> list[StreamEntry]:
        deadline = time.monotonic() + wait.total_seconds()
        while True:
            # 남은 시간을 timedelta로 먼저 만들면 timedelta.max 대기에서 범위를 넘으므로 초 단위로 자른 뒤 바꾼다.
            server_wait = min(
                max(deadline - time.monotonic(), 0),
                self.MAX_SERVER_WAIT.total_seconds(),
            )
            taken = self._call(
                "fetch",
                address,
                group,
                consumer,
                max_count,
                claim_idle,
                timedelta(seconds=server_wait),
            )
            if taken or deadline - time.monotonic() <= 0:
                return taken

    def recover(
        self,
        address: str,
        group: str | None,
        consumer: str,
        after: str | None,
        max_count: int,
    ) -> list[StreamEntry]:
        return self._call("recover", address, group, consumer, after, max_count)

    def acknowledge(self, address: str, group: str | None, entry_id: str) -> None:
        self._call("acknowledge", address, group, entry_id)

    def touch(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> bool:
        return self._call("touch", address, group, entry_id, delivery_count)

    def release(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        self._call("release", address, group, entry_id, delivery_count)

    def discard(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        self._call("discard", address, group, entry_id, delivery_count)

    def dead_letter(
        self,
        address: str,
        group: str | None,
        entry_id: str,
        delivery_count: int,
        dlq_address: str,
        fields: Mapping[str, str],
    ) -> None:
        self._call(
            "dead_letter",
            address,
            group,
            entry_id,
            delivery_count,
            dlq_address,
            dict(fields),
        )

    def delete_address(self, address: str) -> None:
        self._call("delete_address", address)

    def _call(self, method: str, *args: Any) -> Any:
        bus = self._current_bus()
        try:
            return bus._callmethod(method, args)
        # 연결이 끊기면 EOFError나 BrokenPipeError가, 서버가 이미 내려가 새로 접속하지 못하면 ConnectionRefusedError나
        # (유닉스 소켓 파일이 지워져) FileNotFoundError가 난다. 브로커가 달라도 같은 예외로 잡을 수 있게 하나로 바꾼다.
        # 버스 메서드가 던진 예외는 그대로 오고, RemoteError는 서버가 요청을 처리하지 못했을 때만 온다. 다시 띄운 서버는
        # 예전 서버의 버스 id를 모르므로, 새 연결로 예전 proxy를 쓰면 이 예외가 난다.
        except (EOFError, ConnectionError, FileNotFoundError, RemoteError) as error:
            self._discard(bus)
            raise ConnectionError("local bus server is not reachable") from error
        except BaseException:
            self._drop_connection(bus)
            raise

    def _current_bus(self) -> BaseProxy:
        with self._lock:
            if self._bus is None:
                self._bus = self._open_bus()
            return self._bus

    def _open_bus(self) -> BaseProxy:
        # manager.bus()로 받은 proxy는 사라질 때 서버에 참조 수 감소를 보낸다. 같은 주소로 다시 띄운 서버는 버스 id가
        # 예전과 같게 나올 수 있어서, 예전 proxy의 감소가 새 서버의 버스 참조 수를 깎아 버스를 지운다.
        # 버스는 서버가 사는 동안 있어야 하므로 참조를 늘리기만 하고, proxy는 감소를 보내지 않게(manager_owned) 직접 만든다.
        try:
            connection = Client(self._address, authkey=self._authkey)
            try:
                # dispatch는 매니저가 서버에 요청을 보내는 함수인데 typeshed에 없다.
                dispatch = getattr(managers, "dispatch")
                bus_id, exposed = dispatch(
                    connection, None, "create", (LocalBusManager.TYPE_ID,)
                )
            finally:
                connection.close()
        except (EOFError, ConnectionError, FileNotFoundError) as error:
            raise ConnectionError(
                f"local bus server is not reachable at {self._address!r}"
            ) from error
        token = Token(LocalBusManager.TYPE_ID, self._address, bus_id)
        bus = BaseProxy(
            token, "pickle", authkey=self._authkey, exposed=exposed, manager_owned=True
        )
        # 스레드마다 두는 연결은 같은 주소의 proxy끼리 함께 쓰므로, 예전 서버에 맺은 끊긴 연결이 남아 있을 수 있다.
        # 이 스레드의 연결을 버려 새 proxy의 첫 호출이 새로 접속하게 한다. 다른 스레드는 처음 한 번 실패한 뒤 다시 접속한다.
        self._drop_connection(bus)
        return bus

    def _discard(self, bus: BaseProxy) -> None:
        # 서버를 다시 띄웠을 수 있으므로 proxy를 버리고 다음 호출에서 버스를 새로 받는다. 다른 스레드가 이미 새로 받았으면 그대로 둔다.
        self._drop_connection(bus)
        with self._lock:
            if self._bus is bus:
                self._bus = None

    def _drop_connection(self, bus: BaseProxy) -> None:
        # proxy는 스레드마다 연결 하나로 요청을 보내고 응답을 받는다. 응답을 받기 전에 끊기면(Ctrl+C 등) 그 응답이 연결에 남아
        # 다음 호출이 앞 호출의 응답을 받으므로 연결을 버린다. 연결이 없으면 _callmethod가 다음 호출에서 새로 접속한다.
        # _tls는 BaseProxy의 내부 속성이라 정적 타입에 없다. 같은 주소의 proxy들이 함께 쓴다.
        local = getattr(bus, "_tls")
        connection = getattr(local, "connection", None)
        if connection is None:
            return
        del local.connection
        connection.close()
