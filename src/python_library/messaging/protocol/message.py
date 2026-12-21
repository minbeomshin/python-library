from pydantic import BaseModel, ConfigDict, SerializeAsAny, field_validator

from python_library.messaging.protocol.envelope import Envelope


class Message[P: BaseModel](BaseModel):
    model_config = ConfigDict(frozen=True)

    envelope: Envelope
    # Message[BaseModel]처럼 선언 타입이 상위 모델이면 pydantic은 선언 타입의 필드만 직렬화해 payload가 {}가 된다.
    payload: SerializeAsAny[P]

    # payload 타입이 정해지지 않은 Message(타입 인자 없음, Message[Any], Message[BaseModel])는 dict를 그대로 두거나
    # 필드 없는 BaseModel로 바꿔 받아들이고, Message[모델 | None]은 None을 받아들인다. 어느 쪽이든 보낼 때 실패하므로 막는다.
    # Message[모델]과 그 하위 클래스는 dict를 그 모델로 검증하므로 통과한다.
    @field_validator("payload")
    @classmethod
    def _require_model_instance(cls, value: object) -> object:
        if not isinstance(value, BaseModel) or type(value) is BaseModel:
            raise ValueError("payload must be a pydantic model instance")
        return value

    # payload 모델은 보통 frozen이 아니라서 pydantic 기본 hash가 실패한다. 같은 메시지는 봉투가 같으므로 봉투 ID로 hash한다.
    def __hash__(self) -> int:
        return hash(self.envelope.id)
