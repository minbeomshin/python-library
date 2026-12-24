from abc import ABC, abstractmethod
from collections.abc import Mapping
from datetime import timedelta

from python_library.messaging.transport.stream_entry import StreamEntry


class IStreamClient(ABC):
    """``StreamTransport``가 쓰는 브로커 명령.

    전송 계약의 규칙(DLQ로 옮길지, ``attempt``, 재시작 복구 커서)은 ``StreamTransport``가 지키고, 구현은 브로커 명령만 담는다.
    항목은 주소와 그룹, 항목 ID로 가리킨다. ``group``이 ``None``이면 그 주소를 혼자 읽는 소비자다.
    ``touch``, ``release``, ``discard``, ``dead_letter``는 ``delivery_count``가 받은 때와 같고 release하지 않은 전달에만 반영한다.
    여러 전송 객체가 클라이언트 하나를 함께 쓸 수 있는지는 구현마다 다르다. 부품 팩토리(``ITransportInfoFactory``)가 이것을 감춘다.
    """

    @abstractmethod
    def append(self, address: str, fields: Mapping[str, str]) -> None:
        """주소 끝에 항목을 추가한다."""

    @abstractmethod
    def fetch(
        self,
        address: str,
        group: str | None,
        consumer: str,
        max_count: int,
        claim_idle: timedelta,
        wait: timedelta,
    ) -> list[StreamEntry]:
        """같은 그룹에서 ``claim_idle`` 넘게 ack되지 않았거나 release된 항목과 새 항목을 합쳐 최대 ``max_count``건 가져온다.

        그룹이 주소를 처음 읽으면 주소에 남아 있는 항목을 처음부터 받는다. 넘겨받은 항목은 ``delivery_count``가 1 오른다.
        가져올 항목이 없으면 ``wait``까지 기다리고, 그 사이 새 항목이나 넘겨받을 항목이 생기면 ``wait``을 다 채우지 않고 돌려준다.
        넘겨받을 항목을 확인 주기마다 찾는 브로커(Redis)는 ``claim_idle``이 지난 항목과, 기다리는 중에 release된 항목을 그만큼 늦게 돌려줄 수 있다.
        """

    @abstractmethod
    def recover(
        self,
        address: str,
        group: str | None,
        consumer: str,
        after: str | None,
        max_count: int,
    ) -> list[StreamEntry]:
        """``consumer`` 이름으로 받아 두고 ack하지 않은 항목을 ``after`` 다음부터(``None``이면 처음부터) 최대 ``max_count``건 돌려준다.

        재시작 즉시 복구에 쓴다. 다시 돌려준 항목은 ``delivery_count``가 1 오른다. 소비자 이름으로 항목을 찾을 수 없는 브로커는 빈 목록을 돌려준다.
        """

    @abstractmethod
    def acknowledge(self, address: str, group: str | None, entry_id: str) -> None:
        """처리 완료로 표시한다. 이미 표시한 항목이어도 오류가 나지 않는다."""

    @abstractmethod
    def touch(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> bool:
        """넘겨받는 시점을 지금부터 ``claim_idle`` 뒤로 미룬다. 반영하지 못하면 ``False``를 돌려준다."""

    @abstractmethod
    def release(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        """같은 그룹에서 곧바로 다시 가져갈 수 있게 돌려놓는다."""

    @abstractmethod
    def discard(
        self, address: str, group: str | None, entry_id: str, delivery_count: int
    ) -> None:
        """DLQ로 옮기지 않고 처리 완료로 표시한다. DLQ 주소에서 읽은 항목에 쓴다."""

    @abstractmethod
    def dead_letter(
        self,
        address: str,
        group: str | None,
        entry_id: str,
        delivery_count: int,
        dlq_address: str,
        fields: Mapping[str, str],
    ) -> None:
        """``fields``를 ``dlq_address``에 추가하고 원본은 처리 완료로 표시한다."""

    @abstractmethod
    def delete_address(self, address: str) -> None:
        """주소의 항목과 모든 그룹의 상태, 클라이언트가 그 주소에 대해 들고 있는 상태를 지운다. 없는 주소여도 오류가 나지 않는다.

        기다리고 있던 ``fetch``는 끝내지 않는다. 그룹을 다시 만들고, 지운 뒤에 온 항목을 받는다.
        """
