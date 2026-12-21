from typing import Any, cast

import pytest
from pydantic import BaseModel, ValidationError

from python_library.messaging.protocol import Message


class _Note(BaseModel):
    text: str


class _NoteMessage(Message[_Note]):
    pass


@pytest.mark.parametrize(
    "message_type", [Message, Message[Any], Message[BaseModel]], ids=str
)
def test_open_payload_type_requires_model_instance(make_message, message_type):
    envelope = make_message().envelope

    with pytest.raises(ValidationError):
        message_type.model_validate({"envelope": envelope, "payload": {"text": "hi"}})


def test_optional_payload_type_rejects_none(make_message):
    optional_note_message = cast(Any, Message)[_Note | None]

    with pytest.raises(ValidationError):
        optional_note_message(envelope=make_message().envelope, payload=None)


@pytest.mark.parametrize("message_type", [Message[_Note], _NoteMessage], ids=str)
def test_concrete_payload_type_is_validated_from_json(make_message, message_type):
    message = Message(envelope=make_message().envelope, payload=_Note(text="hi"))

    restored = message_type.model_validate_json(message.model_dump_json())

    assert restored.payload == message.payload


def test_payload_declared_as_base_model_keeps_its_fields_when_dumped(make_message):
    message = make_message()

    dumped = Message[BaseModel](
        envelope=message.envelope, payload=message.payload
    ).model_dump()

    assert dumped["payload"] == message.payload.model_dump()


def test_messages_with_mutable_payload_are_hashable(make_message):
    message = make_message()
    same = Message(envelope=message.envelope, payload=message.payload)

    assert len({message, same}) == 1
