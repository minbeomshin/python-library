from multiprocessing.managers import BaseManager
from typing import ClassVar


class LocalBusManager(BaseManager):
    """LOCAL 버스 서버의 multiprocessing 매니저. ``LocalBusServer``와 ``LocalStreamClient``만 쓴다.

    여기에는 버스를 만드는 함수를 등록하지 않는다. 서버 프로세스가 자기 안에서 만든 버스 하나를 하위 클래스에 등록해 내보낸다.
    클라이언트는 이 매니저로 접속하지 않고 ``TYPE_ID``로 버스를 직접 받는다(``LocalStreamClient`` 참고).
    """

    TYPE_ID: ClassVar[str] = "bus"
    EXPOSED: ClassVar[tuple[str, ...]] = (
        "append",
        "entries",
        "trim",
        "fetch",
        "recover",
        "acknowledge",
        "touch",
        "release",
        "discard",
        "dead_letter",
        "delete_address",
    )
