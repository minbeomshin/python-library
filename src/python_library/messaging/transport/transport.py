from abc import ABC, abstractmethod
from datetime import timedelta
from typing import Any

from python_library.messaging.protocol.message import Message
from python_library.messaging.transport.delivery import Delivery


class ITransport(ABC):
    """주소로 메시지를 보내고 받는 전송 계약.

    구현은 생성할 때 소비자 이름(인스턴스 ID), 회수 대기 시간(``claim_idle``), 같은 그룹에 전달할 최대 횟수(``max_deliveries``)를 받는다.
    ``claim_idle``이 0 이하이거나 ``max_deliveries``가 1보다 작으면 ``ValueError``를 던진다.
    모든 구현은 ``tests/test_messaging/test_transport_contract.py``를 통과해야 한다.
    계약은 Redis Streams, Kafka Share Group처럼 메시지 단위로 ack하는 브로커라면 지킬 수 있는 만큼만 보장한다.
    구현이 더 강하게 보장하는 동작(재시작 즉시 복구, DLQ에 한 번만 넣기)은 구현별 문서와 테스트에 둔다.

    - 소비자 이름은 동시에 살아 있는 전송 객체마다 달라야 한다. 같은 이름의 객체를 새로 만들면 재시작으로 보고
      이전 객체가 처리 중인 메시지를 곧바로 가져가는 구현이 있기 때문이다. 스레드마다 전송 객체를 두면 이름에 스레드 번호를 붙인다.
    - ``ack()``, ``touch()``, ``release()``, ``reject()``는 그 ``Delivery``를 받은 전송 객체로 부른다. ``Delivery``를 다른 프로세스로
      넘겨 처리해도 결과는 받은 쪽 전송 객체로 알린다. 메시지를 가져간 소비자만 결과를 알릴 수 있는 브로커(Kafka Share Group)가 있다.
    - ``claim_idle``보다 오래 걸리는 처리는 중간에 ``touch()``를 불러야 한다. 부르지 않으면 같은 그룹의 다른 소비자가 넘겨받는다.
    - 같은 그룹의 소비자는 같은 ``claim_idle``과 ``max_deliveries``를 쓴다. 넘겨받을지와 DLQ로 옮길지를 읽는 쪽의 값으로 판단하기 때문이다(Redis ``XAUTOCLAIM``도 같다).
    """

    @abstractmethod
    def send(self, address: str, message: Message[Any]) -> None:
        """주소 끝에 메시지를 추가한다. 받는 쪽이 아직 읽기 전이어도 메시지는 남는다.

        ``attempt``는 1로 적는다. 다시 전달한 횟수는 전송이 세므로, DLQ의 메시지를 다시 보내도 1부터 다시 센다.
        """

    @abstractmethod
    def receive(
        self, address: str, group: str | None, max_count: int, timeout: timedelta
    ) -> list[Delivery]:
        """메시지를 최대 ``max_count``건 가져온다. ``max_count``가 1보다 작으면 ``ValueError``를 던진다.

        - 같은 ``group`` 안에서는 메시지 하나를 소비자 하나만 받는다. 그룹이 다르면 각 그룹이 모두 받는다.
        - 그룹이 그 주소를 처음 읽으면, 그룹이 생기기 전에 보낸 메시지까지 주소에 남아 있는 메시지를 처음부터 받는다(Redis의 ``XGROUP CREATE ... 0``).
        - ``group``이 ``None``이면 그 주소를 혼자 읽는 소비자로 본다(inbox, inst 주소).
        - 처리하던 프로세스가 죽거나 재시작해 ack하지 못한 메시지는 ``claim_idle``이 지나면 같은 그룹의 소비자가 받는다(아래 넘겨받기).
          넘겨받을 메시지를 주기적으로 찾는 구현(Redis)은 그 주기만큼 늦을 수 있다.
          같은 소비자 이름으로 다시 만든 전송 객체가 처음 읽을 때 곧바로 돌려주는 구현도 있지만(재시작 복구), 계약은 이것을 요구하지 않는다.
        - 받은 뒤 ``claim_idle`` 넘게 ack하지 않은 메시지는 같은 그룹의 소비자가 넘겨받는다. 받았던 소비자 자신도 다시 가져간다.
          기다리는 중에 넘겨받을 수 있게 된 메시지가 생기면 ``timeout``을 다 채우지 않고 돌려준다.
        - 같은 그룹으로 다시 전달될 때마다(release, 넘겨받기, 재시작 복구) ``envelope.attempt``가 1씩 오른다.
        - 같은 그룹에 ``max_deliveries``번 넘게 전달하게 되는 메시지는 돌려주지 않고 DLQ 주소로 옮긴다.
          처리하던 프로세스를 죽이는 메시지가 재시작할 때마다 다시 전달되는 것을 막기 위해서다. DLQ 주소를 읽을 때는 이 한도를 적용하지 않는다.
        - 봉투를 읽을 수 없거나(지원하지 않는 ``specversion``, ``content_type`` 포함) 페이로드가 없거나 JSON이 아닌 메시지는 돌려주지 않고 DLQ 주소로 옮긴다.
          DLQ 주소를 읽을 때는 옮기지 않고 ack만 한다. 원본은 그 주소에 그대로 남으며, 전송으로는 받을 수 없고 저장소를 직접 조회해야 한다.
        - 가져올 메시지가 없으면(읽을 수 없는 메시지만 있었어도) ``timeout``까지 기다린 뒤 빈 목록을 돌려준다.
        """

    @abstractmethod
    def ack(self, delivery: Delivery) -> None:
        """처리 완료를 알린다. 같은 메시지를 다시 ack해도 오류가 나지 않는다."""

    @abstractmethod
    def touch(self, delivery: Delivery) -> bool:
        """아직 처리 중임을 알려, 다른 소비자가 넘겨받는 시점을 지금부터 ``claim_idle`` 뒤로 미룬다. ``attempt``는 오르지 않는다.

        이미 ack나 release를 했거나 다른 전달로 넘어간 뒤라면 아무것도 하지 않고 ``False``를 돌려준다. 이때 처리를 멈추면 같은 일을 두 번 하지 않는다.
        """

    @abstractmethod
    def release(self, delivery: Delivery) -> None:
        """같은 그룹의 소비자가 곧바로 다시 가져갈 수 있게 돌려놓는다. 다른 그룹에는 영향이 없다.

        이미 release했거나 넘겨받기 등으로 그 메시지가 다시 전달된 뒤라면 아무것도 하지 않는다.
        """

    @abstractmethod
    def reject(self, delivery: Delivery) -> None:
        """받은 필드를 DLQ 주소(``Address.dlq_for(address, group)``)로 옮기고 원본은 ack한다.

        이 버전이 모르는 필드도 남기고, ``attempt``에 이 그룹으로 다시 전달된 횟수를 더하며, 원래 주소와 그룹을 더한다(``StreamCodec.dead_letter()``).
        DLQ 주소에서 받은 메시지는 다시 옮기지 않고 ack만 한다. 원본과 원래 주소는 그 DLQ에 그대로 남는다.

        DLQ에는 최소 한 번 들어간다. DLQ에 쓰는 일과 원본 ack를 한 번에 할 수 없는 브로커가 있어서, 같은 전달을 다시 reject하거나
        이미 release했거나 넘겨받기 등으로 다시 전달된 뒤에 reject하면 DLQ에 사본이 더 남을 수 있다.
        그래도 원본의 처리에는 영향이 없다. release한 메시지는 같은 그룹에 다시 전달되고, 넘겨받은 소비자의 전달은 그대로 유효하다.
        """

    @abstractmethod
    def delete_address(self, address: str) -> None:
        """주소에 남은 메시지와 모든 그룹의 상태(처리 중인 메시지 포함)를 지운다. 없는 주소여도 오류가 나지 않는다.

        - 지운 주소로 다시 보내면 새 주소처럼 모든 그룹이 처음부터 받는다.
        - 지우기 전에 받은 ``Delivery``로 ``ack()``, ``touch()``, ``release()``, ``reject()``를 불러도 오류가 나지 않고, ``touch()``는 ``False``를 돌려준다.
          다만 지운 주소를 다시 쓰려면 그 전에 이전 ``Delivery``의 처리를 끝낸다. 항목 ID를 다시 쓰는 브로커(Redis)에서는 새 메시지에 반영될 수 있다.
        - 그 주소에서 DLQ로 옮긴 메시지는 DLQ 주소에 그대로 남는다.
        - 지운 뒤에 온 ``send()``와 ``receive()``는 주소를 다시 만든다. 읽기를 멈춘 뒤에 지우고, 늦은 ``send()``는 보낸 쪽이 정리한다(messaging README "세션 주소").
        """
