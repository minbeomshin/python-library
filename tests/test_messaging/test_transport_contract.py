import pickle
import threading
import time
from datetime import timedelta

import pytest

from python_library.messaging.protocol import E_MESSAGE_KIND, Address, StreamCodec

ADDRESS = Address.command("greeter")
GROUP = "greeter"
NO_WAIT = timedelta(0)
SHORT_WAIT = timedelta(milliseconds=50)
UNREADABLE = {"id": "not-a-uuid", "payload": "{}"}
ORIGIN = {
    StreamCodec.ORIGIN_ADDRESS_FIELD: ADDRESS,
    StreamCodec.ORIGIN_GROUP_FIELD: GROUP,
}


def _ids(deliveries):
    return [delivery.envelope.id for delivery in deliveries]


def test_receive_returns_sent_envelope_and_payload(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    original = make_message("hello")

    transport.send(ADDRESS, original)
    deliveries = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    assert len(deliveries) == 1
    delivery = deliveries[0]
    assert (delivery.address, delivery.group) == (ADDRESS, GROUP)
    assert delivery.envelope == original.envelope
    assert delivery.decode(type(original.payload)).payload == original.payload


def test_same_group_delivers_message_to_one_consumer(harness, make_message):
    first = harness.make("greeter/host-a/0")
    second = harness.make("greeter/host-b/0")
    message = make_message()

    first.send(ADDRESS, message)

    assert _ids(first.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [message.envelope.id]
    assert second.receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_every_group_receives_the_message(harness, make_message):
    address = Address.event("normalization")
    extractor = harness.make("extractor/host-a/0")
    replayer = harness.make("replayer/host-a/0")
    message = make_message(kind=E_MESSAGE_KIND.EVENT)

    extractor.send(address, message)

    assert _ids(extractor.receive(address, "extractor", 10, NO_WAIT)) == [
        message.envelope.id
    ]
    assert _ids(replayer.receive(address, "replayer", 10, NO_WAIT)) == [
        message.envelope.id
    ]


def test_new_group_receives_messages_sent_before_it_first_read(harness, make_message):
    address = Address.event("normalization")
    early = harness.make("extractor/host-a/0")
    late = harness.make("replayer/host-a/0")
    message = make_message(kind=E_MESSAGE_KIND.EVENT)
    early.send(address, message)
    [delivery] = early.receive(address, "extractor", 10, NO_WAIT)
    early.ack(delivery)

    assert _ids(late.receive(address, "replayer", 10, NO_WAIT)) == [message.envelope.id]


def test_receive_keeps_send_order_and_max_count(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    messages = [make_message(str(i)) for i in range(3)]
    for message in messages:
        transport.send(ADDRESS, message)

    first = transport.receive(ADDRESS, GROUP, 2, NO_WAIT)
    rest = transport.receive(ADDRESS, GROUP, 2, NO_WAIT)

    assert len(first) == 2
    assert _ids(first + rest) == [message.envelope.id for message in messages]


def test_addresses_do_not_share_messages(harness, make_message):
    transport = harness.make("greeter/host-a/0")

    transport.send(Address.command("a"), make_message())

    assert transport.receive(Address.command("b"), "b", 10, NO_WAIT) == []


def test_receive_returns_empty_list_after_timeout(harness):
    transport = harness.make("greeter/host-a/0")
    started = time.monotonic()

    assert transport.receive(ADDRESS, GROUP, 10, SHORT_WAIT) == []
    assert time.monotonic() - started >= SHORT_WAIT.total_seconds()


@pytest.mark.parametrize("timeout", [timedelta(seconds=-1), timedelta.min])
def test_receive_with_negative_timeout_returns_without_waiting(harness, timeout):
    transport = harness.make("greeter/host-a/0")

    assert transport.receive(ADDRESS, GROUP, 10, timeout) == []


def test_receive_waits_for_timeout_when_only_unreadable_messages_arrive(harness):
    transport = harness.make("greeter/host-a/0")
    harness.send_raw(ADDRESS, UNREADABLE)
    started = time.monotonic()

    assert transport.receive(ADDRESS, GROUP, 10, SHORT_WAIT) == []
    assert time.monotonic() - started >= SHORT_WAIT.total_seconds()


@pytest.mark.parametrize("claim_idle", [timedelta(0), timedelta(seconds=-1)])
def test_claim_idle_must_be_positive(harness, claim_idle):
    with pytest.raises(ValueError):
        harness.make("greeter/host-a/0", claim_idle=claim_idle)


@pytest.mark.parametrize("max_deliveries", [0, -1])
def test_max_deliveries_must_be_positive(harness, max_deliveries):
    with pytest.raises(ValueError):
        harness.make("greeter/host-a/0", max_deliveries=max_deliveries)


def test_message_released_more_than_max_deliveries_moves_to_dlq(harness, make_message):
    transport = harness.make("greeter/host-a/0", max_deliveries=2)
    transport.send(ADDRESS, make_message())
    for _ in range(2):
        [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)
        transport.release(delivery)

    assert transport.receive(ADDRESS, GROUP, 10, NO_WAIT) == []
    [dead] = harness.read_raw(Address.dlq(GROUP))
    assert dead[StreamCodec.ATTEMPT_FIELD] == "2"


def test_message_that_keeps_crashing_its_consumer_moves_to_dlq(harness, make_message):
    consumer = "greeter/host-a/0"
    harness.make(consumer).send(ADDRESS, make_message())
    for _ in range(2):
        assert (
            len(
                harness.make(consumer, max_deliveries=2).receive(
                    ADDRESS, GROUP, 10, NO_WAIT
                )
            )
            == 1
        )

    assert (
        harness.make(consumer, max_deliveries=2).receive(ADDRESS, GROUP, 10, NO_WAIT)
        == []
    )
    assert len(harness.read_raw(Address.dlq(GROUP))) == 1


def test_reading_dlq_does_not_apply_max_deliveries(harness, make_message):
    dlq = Address.dlq(GROUP)
    worker = harness.make("greeter/host-a/0")
    operator = harness.make("operator/host-a/0", max_deliveries=1)
    worker.send(ADDRESS, make_message())
    [delivery] = worker.receive(ADDRESS, GROUP, 10, NO_WAIT)
    worker.reject(delivery)
    [dead] = operator.receive(dlq, "operator", 10, NO_WAIT)

    operator.release(dead)

    assert len(operator.receive(dlq, "operator", 10, NO_WAIT)) == 1


def test_delivery_can_be_pickled_for_another_process(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(ADDRESS, message)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    restored = pickle.loads(pickle.dumps(delivery))

    assert restored == delivery
    assert restored.decode(type(message.payload)).payload == message.payload
    transport.ack(restored)
    harness.pass_claim_idle()
    assert harness.make("greeter/host-b/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


@pytest.mark.parametrize("max_count", [0, -1])
def test_receive_rejects_max_count_below_one(harness, max_count):
    transport = harness.make("greeter/host-a/0")

    with pytest.raises(ValueError):
        transport.receive(ADDRESS, GROUP, max_count, NO_WAIT)


@pytest.mark.parametrize("timeout", [timedelta(seconds=5), timedelta.max])
def test_waiting_receive_returns_when_message_arrives(harness, make_message, timeout):
    receiver = harness.make("greeter/host-a/0")
    sender = harness.make("client/host-b/0")
    message = make_message()
    deliveries = []
    # 구현이 새 메시지를 놓치면 timedelta.max 대기는 끝나지 않으므로, 별도 스레드에서 기다리고 제한 시간 안에 끝나는지 본다.
    waiter = threading.Thread(
        target=lambda: deliveries.extend(receiver.receive(ADDRESS, GROUP, 10, timeout)),
        daemon=True,
    )

    waiter.start()
    time.sleep(0.05)
    sender.send(ADDRESS, message)
    waiter.join(timeout=5)

    assert not waiter.is_alive()
    assert _ids(deliveries) == [message.envelope.id]


def test_send_writes_first_attempt_even_when_message_had_more(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    redriven = message.model_copy(
        update={"envelope": message.envelope.model_copy(update={"attempt": 3})}
    )

    transport.send(ADDRESS, redriven)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    assert delivery.envelope.attempt == 1


def test_acked_message_is_not_delivered_again(harness, make_message):
    first = harness.make("greeter/host-a/0")
    second = harness.make("greeter/host-b/0")
    first.send(ADDRESS, make_message())
    [delivery] = first.receive(ADDRESS, GROUP, 10, NO_WAIT)

    first.ack(delivery)
    first.ack(delivery)
    harness.pass_claim_idle()

    assert second.receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_unacked_message_is_claimed_after_claim_idle(harness, make_message):
    crashed = harness.make("greeter/host-a/0")
    survivor = harness.make("greeter/host-b/0")
    message = make_message()
    crashed.send(ADDRESS, message)
    crashed.receive(ADDRESS, GROUP, 10, NO_WAIT)

    assert survivor.receive(ADDRESS, GROUP, 10, NO_WAIT) == []

    harness.pass_claim_idle()

    [claimed] = survivor.receive(ADDRESS, GROUP, 10, NO_WAIT)
    assert claimed.envelope.id == message.envelope.id
    assert claimed.envelope.attempt == message.envelope.attempt + 1


def test_consumer_reclaims_its_own_unacked_message_after_claim_idle(
    harness, make_message
):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(ADDRESS, message)
    transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    assert transport.receive(ADDRESS, GROUP, 10, NO_WAIT) == []

    harness.pass_claim_idle()

    assert _ids(transport.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [message.envelope.id]


def test_restarted_consumer_gets_pending_messages_after_claim_idle(
    harness, make_message
):
    before_restart = harness.make("greeter/host-a/0")
    messages = [make_message(str(i)) for i in range(3)]
    for message in messages:
        before_restart.send(ADDRESS, message)
    before_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)

    after_restart = harness.make("greeter/host-a/0")
    harness.pass_claim_idle()
    recovered = after_restart.receive(ADDRESS, GROUP, 10, NO_WAIT)

    assert sorted(_ids(recovered)) == sorted(m.envelope.id for m in messages)
    assert {d.envelope.attempt for d in recovered} == {messages[0].envelope.attempt + 1}
    assert harness.make("greeter/host-b/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_release_redelivers_with_next_attempt(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(ADDRESS, message)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.release(delivery)
    [again] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)
    transport.ack(again)
    harness.pass_claim_idle()

    assert again.envelope.id == message.envelope.id
    assert again.envelope.attempt == message.envelope.attempt + 1
    assert harness.make("greeter/host-b/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


# claim_idle을 아주 길게 두어 넘겨받기를 사실상 끈 소비자도 release한 메시지는 곧바로 다시 받는다.
def test_release_redelivers_even_with_huge_claim_idle(harness, make_message):
    transport = harness.make("greeter/host-a/0", claim_idle=timedelta.max)
    message = make_message()
    transport.send(ADDRESS, message)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.release(delivery)

    assert _ids(transport.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [message.envelope.id]


def test_release_does_not_redeliver_to_other_groups(harness, make_message):
    address = Address.event("normalization")
    extractor = harness.make("extractor/host-a/0")
    replayer = harness.make("replayer/host-a/0")
    message = make_message(kind=E_MESSAGE_KIND.EVENT)
    extractor.send(address, message)
    [for_replayer] = replayer.receive(address, "replayer", 10, NO_WAIT)
    replayer.ack(for_replayer)
    [for_extractor] = extractor.receive(address, "extractor", 10, NO_WAIT)

    extractor.release(for_extractor)

    assert _ids(extractor.receive(address, "extractor", 10, NO_WAIT)) == [
        message.envelope.id
    ]
    assert replayer.receive(address, "replayer", 10, NO_WAIT) == []


def test_release_keeps_fields_unknown_to_this_version(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    fields = StreamCodec.encode(make_message()) | {"added_in_next_version": "x"}
    harness.send_raw(ADDRESS, fields)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.release(delivery)
    [again] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    assert again.fields["added_in_next_version"] == "x"


def test_touch_postpones_claim_by_claim_idle(harness, make_message):
    worker = harness.make("greeter/host-a/0")
    other = harness.make("greeter/host-b/0")
    worker.send(ADDRESS, make_message())
    [delivery] = worker.receive(ADDRESS, GROUP, 10, NO_WAIT)
    harness.pass_claim_idle()

    assert worker.touch(delivery) is True
    assert other.receive(ADDRESS, GROUP, 10, NO_WAIT) == []

    harness.pass_claim_idle()

    [claimed] = other.receive(ADDRESS, GROUP, 10, NO_WAIT)
    assert claimed.envelope.attempt == delivery.envelope.attempt + 1


def test_touch_returns_false_after_claim_ack_or_release(harness, make_message):
    slow = harness.make("greeter/host-a/0")
    claimer = harness.make("greeter/host-b/0")
    slow.send(ADDRESS, make_message())
    slow.send(ADDRESS, make_message())
    [stale] = slow.receive(ADDRESS, GROUP, 1, NO_WAIT)
    harness.pass_claim_idle()
    [claimed] = claimer.receive(ADDRESS, GROUP, 1, NO_WAIT)
    claimer.ack(claimed)
    [released] = slow.receive(ADDRESS, GROUP, 1, NO_WAIT)
    slow.release(released)

    assert slow.touch(stale) is False
    assert claimer.touch(claimed) is False
    assert slow.touch(released) is False


def test_release_after_another_consumer_claimed_does_nothing(harness, make_message):
    slow = harness.make("greeter/host-a/0")
    claimer = harness.make("greeter/host-b/0")
    slow.send(ADDRESS, make_message())
    [stale] = slow.receive(ADDRESS, GROUP, 10, NO_WAIT)
    harness.pass_claim_idle()
    claimer.receive(ADDRESS, GROUP, 10, NO_WAIT)

    slow.release(stale)

    assert harness.make("greeter/host-c/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_reject_moves_message_to_dlq(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(ADDRESS, message)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.reject(delivery)
    harness.pass_claim_idle()

    assert _ids(transport.receive(Address.dlq(GROUP), "operator", 10, NO_WAIT)) == [
        message.envelope.id
    ]
    assert harness.make("greeter/host-b/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_reject_keeps_fields_unknown_to_this_version(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    fields = StreamCodec.encode(make_message()) | {"added_in_next_version": "x"}
    harness.send_raw(ADDRESS, fields)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.reject(delivery)

    assert harness.read_raw(Address.dlq(GROUP)) == [fields | ORIGIN]


# reject 뒤 DLQ에 사본이 남는지는 구현에 따라 다르므로(계약은 최소 한 번), 여기서는 원본 처리에 영향이 없는지만 본다.
def test_reject_after_another_consumer_claimed_keeps_claimers_delivery(
    harness, make_message
):
    slow = harness.make("greeter/host-a/0")
    claimer = harness.make("greeter/host-b/0")
    slow.send(ADDRESS, make_message())
    [stale] = slow.receive(ADDRESS, GROUP, 10, NO_WAIT)
    harness.pass_claim_idle()
    [claimed] = claimer.receive(ADDRESS, GROUP, 10, NO_WAIT)

    slow.reject(stale)

    assert claimer.touch(claimed) is True
    claimer.ack(claimed)
    harness.pass_claim_idle()
    assert harness.make("greeter/host-c/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


def test_reject_after_release_keeps_message_in_group(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(ADDRESS, message)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.release(delivery)
    transport.reject(delivery)

    assert _ids(transport.receive(ADDRESS, GROUP, 10, NO_WAIT)) == [message.envelope.id]


def test_reject_twice_moves_message_to_dlq_and_not_back(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(ADDRESS, message)
    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)

    transport.reject(delivery)
    transport.reject(delivery)
    harness.pass_claim_idle()

    dead = harness.read_raw(Address.dlq(GROUP))
    assert dead
    assert {fields["id"] for fields in dead} == {str(message.envelope.id)}
    assert harness.make("greeter/host-b/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


@pytest.mark.parametrize(
    "broken_payload",
    [
        None,
        "not json",
        '{"a":' + "[" * 300 + "]" * 300 + "}",
        '{"a":"\\ud800"}',
    ],
    ids=["envelope", "not_json", "too_deep", "lone_surrogate"],
)
def test_unreadable_message_moves_to_dlq_instead_of_being_returned(
    harness, make_message, broken_payload
):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    unreadable = (
        UNREADABLE
        if broken_payload is None
        else StreamCodec.encode(make_message())
        | {StreamCodec.PAYLOAD_FIELD: broken_payload}
    )
    harness.send_raw(ADDRESS, unreadable)
    transport.send(ADDRESS, message)

    [delivery] = transport.receive(ADDRESS, GROUP, 10, NO_WAIT)
    transport.ack(delivery)
    harness.pass_claim_idle()

    assert delivery.envelope.id == message.envelope.id
    assert harness.read_raw(Address.dlq(GROUP)) == [unreadable | ORIGIN]
    assert harness.make("greeter/host-b/0").receive(ADDRESS, GROUP, 10, NO_WAIT) == []


@pytest.mark.parametrize("group", ["operator", None])
def test_unreadable_message_in_dlq_stays_there(harness, group):
    dlq = Address.dlq(GROUP)
    operator = harness.make("operator/host-a/0")
    harness.send_raw(dlq, UNREADABLE)

    assert operator.receive(dlq, group, 10, NO_WAIT) == []
    assert harness.read_raw(dlq) == [UNREADABLE]
    assert harness.read_raw(Address.dlq_for(dlq, group)) == []


@pytest.mark.parametrize("group", ["operator", None])
def test_reject_in_dlq_keeps_message_and_origin_there(harness, make_message, group):
    dlq = Address.dlq(GROUP)
    worker = harness.make("greeter/host-a/0")
    operator = harness.make("operator/host-a/0")
    worker.send(ADDRESS, make_message())
    [delivery] = worker.receive(ADDRESS, GROUP, 10, NO_WAIT)
    worker.reject(delivery)
    dead_lettered = harness.read_raw(dlq)

    [dead] = operator.receive(dlq, group, 10, NO_WAIT)
    operator.reject(dead)
    harness.pass_claim_idle()

    assert harness.read_raw(dlq) == dead_lettered
    assert dead_lettered[0][StreamCodec.ORIGIN_ADDRESS_FIELD] == ADDRESS
    assert harness.read_raw(Address.dlq_for(dlq, group)) == []
    assert operator.receive(dlq, group, 10, NO_WAIT) == []


def test_reader_without_group_receives_and_acks(harness, make_message):
    inbox = Address.inbox("gateway/host-a/0")
    owner = harness.make("gateway/host-a/0")
    message = make_message(kind=E_MESSAGE_KIND.REPLY)
    harness.make("greeter/host-b/0").send(inbox, message)

    [delivery] = owner.receive(inbox, None, 10, NO_WAIT)
    owner.ack(delivery)

    assert delivery.group is None
    assert delivery.envelope.id == message.envelope.id
    assert harness.make("gateway/host-a/0").receive(inbox, None, 10, NO_WAIT) == []


def test_deleted_address_starts_over_for_every_group(harness, make_message):
    address = Address.session("s-01")
    transport = harness.make("greeter/host-a/0")
    old = [make_message("pending"), make_message("undelivered")]
    for message in old:
        transport.send(address, message)
    transport.receive(address, "first", 1, NO_WAIT)
    [released] = transport.receive(address, "second", 1, NO_WAIT)
    transport.release(released)

    transport.delete_address(address)

    assert harness.read_raw(address) == []
    harness.pass_claim_idle()
    message = make_message("new")
    transport.send(address, message)
    for group in ("first", "second"):
        [delivery] = transport.receive(address, group, 10, NO_WAIT)
        assert delivery.envelope == message.envelope


def test_deleting_address_keeps_other_addresses(harness, make_message):
    transport = harness.make("greeter/host-a/0")
    message = make_message()
    transport.send(Address.session("s-01"), make_message())
    transport.send(Address.session("s-010"), message)

    transport.delete_address(Address.session("s-01"))

    assert _ids(transport.receive(Address.session("s-010"), GROUP, 10, NO_WAIT)) == [
        message.envelope.id
    ]


def test_deleting_missing_address_does_nothing(harness):
    transport = harness.make("greeter/host-a/0")

    transport.delete_address(Address.session("never-used"))
    transport.delete_address(Address.session("never-used"))


def test_delivery_received_before_delete_has_no_effect(harness, make_message):
    address = Address.session("s-01")
    transport = harness.make("greeter/host-a/0")
    transport.send(address, make_message())
    [delivery] = transport.receive(address, GROUP, 10, NO_WAIT)

    transport.delete_address(address)

    assert transport.touch(delivery) is False
    transport.release(delivery)
    transport.reject(delivery)
    transport.ack(delivery)
    assert transport.receive(address, GROUP, 10, NO_WAIT) == []


def test_waiting_receive_gets_message_sent_after_delete(harness, make_message):
    address = Address.session("s-01")
    receiver = harness.make("greeter/host-a/0")
    sender = harness.make("greeter/host-b/0")
    message = make_message()
    received = []
    waiting = threading.Thread(
        target=lambda: received.extend(
            receiver.receive(address, GROUP, 10, timedelta(seconds=10))
        )
    )
    waiting.start()
    time.sleep(0.2)

    receiver.delete_address(address)
    time.sleep(0.2)
    started = time.monotonic()
    sender.send(address, message)
    waiting.join(timeout=15)

    assert _ids(received) == [message.envelope.id]
    assert time.monotonic() - started < 5
    # 처리 중인 메시지를 재시작 복구로 다시 돌려주지 않는다.
    assert receiver.receive(address, GROUP, 10, NO_WAIT) == []
