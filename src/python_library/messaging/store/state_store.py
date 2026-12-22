from abc import ABC, abstractmethod
from datetime import timedelta


class IStateStore(ABC):
    """중복 제거 기록, 흐름 상태, 하트비트처럼 TTL이 있는 짧은 상태를 두는 저장소. 전송과 따로 둔다.

    값은 ``bytes``이고 모든 키에 TTL이 있다. TTL이 지난 키는 ``get``과 ``scan``에서 보이지 않는다.
    ``ttl``이 0 이하면 ``ValueError``를 던지고, 밀리초 단위로 올림한다(``ttl``보다 일찍 사라지지 않는다).
    """

    @abstractmethod
    def put(self, key: str, value: bytes, ttl: timedelta) -> None:
        """값을 쓴다. 키가 있으면 값과 TTL을 모두 바꾼다."""

    @abstractmethod
    def put_if_absent(self, key: str, value: bytes, ttl: timedelta) -> bool:
        """살아 있는 키가 없을 때만 쓰고 ``True``를 돌려준다. 있으면 값과 TTL을 바꾸지 않고 ``False``를 돌려준다."""

    @abstractmethod
    def get(self, key: str) -> bytes | None:
        """살아 있는 키의 값을, 없으면 ``None``을 돌려준다."""

    @abstractmethod
    def delete(self, key: str) -> None:
        """키를 지운다. 없는 키여도 오류가 나지 않는다."""

    @abstractmethod
    def delete_if_equals(self, key: str, value: bytes) -> bool:
        """살아 있는 키의 값이 ``value``와 같을 때만 지우고 ``True``를 돌려준다.

        다르거나 없거나 만료됐으면 아무것도 바꾸지 않고 ``False``를 돌려준다.
        ``put_if_absent``로 잡은 예약을 풀 때, TTL이 지나 다른 쪽이 다시 잡은 키를 지우지 않으려고 쓴다.
        """

    @abstractmethod
    def refresh_if_equals(self, key: str, value: bytes, ttl: timedelta) -> bool:
        """살아 있는 키의 값이 ``value``와 같을 때만 TTL을 ``ttl``로 바꾸고 ``True``를 돌려준다.

        다르거나 없거나 만료됐으면 아무것도 바꾸지 않고 ``False``를 돌려준다. ``ttl`` 규칙은 ``put``과 같다.
        TTL보다 오래 걸리는 작업이 예약을 유지할 때 쓴다. ``False``면 예약을 잃은 것이다.
        """

    @abstractmethod
    def scan(self, prefix: str) -> dict[str, bytes]:
        """``prefix``로 시작하는 살아 있는 키와 값을 돌려준다. ``prefix``는 glob 패턴이 아니라 문자열 그대로 비교한다.

        한순간의 스냅숏이 아니다. 훑는 사이에 만료되거나 추가된 키는 빠지거나 들어갈 수 있다.
        """
