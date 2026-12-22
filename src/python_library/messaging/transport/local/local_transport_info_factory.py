from python_library.messaging.transport.local.local_stream_client import (
    LocalBusAddress,
    LocalStreamClient,
)
from python_library.messaging.transport.stream_client import IStreamClient
from python_library.messaging.transport.transport_info_factory import (
    ITransportInfoFactory,
)


class LocalTransportInfoFactory(ITransportInfoFactory):
    """LOCAL 버스 서버에 접속하는 클라이언트를 전송마다 새로 만든다.

    서버 주소와 authkey만 들고 있으므로 pickle해서 자식 프로세스로 넘겨도 된다. 접속은 ``create_stream_client()``를 부를 때 한다.
    """

    def __init__(self, address: LocalBusAddress, authkey: bytes) -> None:
        self._address = address
        self._authkey = authkey

    def create_stream_client(self) -> IStreamClient:
        return LocalStreamClient.connect(self._address, self._authkey)
