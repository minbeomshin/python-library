from typing import ClassVar


class Address:
    """브로커와 무관한 논리 주소를 만든다. 전송 구현이 이 이름을 스트림 키나 토픽으로 바꾼다."""

    EVENT_PREFIX: ClassVar[str] = "evt."
    COMMAND_PREFIX: ClassVar[str] = "cmd."
    INSTANCE_PREFIX: ClassVar[str] = "inst."
    SESSION_PREFIX: ClassVar[str] = "session."
    INBOX_PREFIX: ClassVar[str] = "inbox."
    DLQ_PREFIX: ClassVar[str] = "dlq."
    SYSTEM_PREFIX: ClassVar[str] = "sys."

    @classmethod
    def event(cls, domain: str) -> str:
        return cls.EVENT_PREFIX + domain

    @classmethod
    def command(cls, service: str) -> str:
        return cls.COMMAND_PREFIX + service

    @classmethod
    def instance(cls, instance_id: str) -> str:
        return cls.INSTANCE_PREFIX + instance_id

    @classmethod
    def session(cls, session_id: str) -> str:
        """세션을 맡은 인스턴스만 읽는 주소. 세션이 끝나면 ``ITransport.delete_address()``로 지운다."""
        return cls.SESSION_PREFIX + session_id

    @classmethod
    def inbox(cls, instance_id: str) -> str:
        return cls.INBOX_PREFIX + instance_id

    @classmethod
    def dlq(cls, service: str) -> str:
        return cls.DLQ_PREFIX + service

    @classmethod
    def system(cls, topic: str) -> str:
        return cls.SYSTEM_PREFIX + topic

    @classmethod
    def dlq_for(cls, address: str, group: str | None) -> str:
        """``address``를 ``group``으로 읽다가 처리하지 못한 메시지를 옮길 DLQ 주소. 그룹이 없으면 주소 이름을 쓴다."""
        return cls.dlq(address if group is None else group)

    @classmethod
    def is_dlq(cls, address: str) -> bool:
        return address.startswith(cls.DLQ_PREFIX)
