from unittest.mock import MagicMock

import amqp
import pytest

from is_wire.core import Channel, StreamSubscription, Subscription
from is_wire.core.wire.conversion import InvalidMessageError, WireV1


@pytest.fixture
def channel(monkeypatch):
    connection = MagicMock()
    connection.channel.side_effect = lambda: MagicMock()
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: connection)
    return Channel()


def delivery(subscription, body=b"valid", tag=1, **properties):
    message = amqp.Message(body, channel=subscription._channel, **properties)
    message.delivery_info = {
        "routing_key": "Camera.Frame",
        "consumer_tag": subscription.id,
        "delivery_tag": tag,
    }
    return message


@pytest.mark.parametrize("kind", ["auto_ack", "manual", "stream"])
@pytest.mark.parametrize("properties", [
    {"correlation_id": "private-invalid-id"},
    {"application_headers": {"rpc-status": "private-invalid-json"}},
    {"application_headers": {"rpc-status": {"private-invalid-status": 1}}},
    {"timestamp": "private-invalid-timestamp"},
    {"content_encoding": "private-invalid-codec"},
    {"content_type": "private-unsupported-type"},
])
def test_malformed_envelope_does_not_block_next_delivery(channel, caplog, kind, properties):
    if kind == "stream":
        subscription = StreamSubscription(channel, "safe-frames")
        consume = subscription.consume
    else:
        subscription = Subscription(channel, auto_ack=kind == "auto_ack", prefetch=1)
        consume = channel.consume
    invalid = delivery(subscription, body="private-body", **properties)
    subscription._on_message(invalid)
    subscription._on_message(delivery(subscription, tag=2))

    message = consume(timeout=1)

    assert message.body == b"valid"
    assert "malformed" in caplog.text
    assert "private-" not in caplog.text
    if subscription.auto_ack:
        subscription._channel.basic_reject.assert_not_called()
        assert not message.ack()
    else:
        subscription._channel.basic_reject.assert_called_once_with(1, requeue=False)
        assert message.ack()
        subscription._channel.basic_ack.assert_called_once_with(2)


def test_stream_run_survives_a_malformed_envelope(channel):
    stream = StreamSubscription(channel, "safe-run")
    stream._on_message(delivery(stream, correlation_id="invalid"))
    stream._on_message(delivery(stream, tag=2))
    received = []

    def process(message):
        received.append(message.body)
        stream.stop()

    stream.run(process)

    assert received == [b"valid"]
    stream._channel.basic_reject.assert_called_once_with(1, requeue=False)
    stream._channel.basic_ack.assert_called_once_with(2)


@pytest.mark.parametrize("streaming", [False, True])
def test_invalid_envelopes_cannot_reset_the_consume_deadline(channel, monkeypatch, streaming):
    if streaming:
        subscription = StreamSubscription(channel, "deadline")
        consume = subscription.consume
    else:
        subscription = Subscription(channel, auto_ack=False, prefetch=1)
        consume = channel.consume
    clock = [0.0]
    monkeypatch.setattr("is_wire.core.channel.time.monotonic", lambda: clock[0])

    def drain(*, deadline, **kwargs):
        clock[0] = min(clock[0] + 0.2, deadline)
        subscription._on_message(delivery(subscription, correlation_id="invalid"))

    channel._drain_events = drain
    with pytest.raises(TimeoutError):
        consume(timeout=0.5)
    assert clock[0] == pytest.approx(0.5)
    assert subscription._channel.basic_reject.call_count == 3


def test_failed_invalid_delivery_rejection_drops_original_connection(channel):
    stream = StreamSubscription(channel, "reject-failure")
    original_connection = channel.connection
    original_channel = stream._channel
    original_channel.basic_reject.side_effect = ConnectionResetError()
    stream._on_message(delivery(stream, correlation_id="invalid"))

    with pytest.raises(TimeoutError):
        stream.consume(timeout=0)

    original_channel.basic_reject.assert_called_once_with(1, requeue=False)
    original_connection.collect.assert_called_once()
    assert channel.connection is None


def test_invalid_wire_error_preserves_the_original_cause(channel):
    subscription = Subscription(channel)
    with pytest.raises(InvalidMessageError) as caught:
        WireV1.from_amqp_message(delivery(subscription, correlation_id="invalid"))
    assert isinstance(caught.value.__cause__, ValueError)


def test_unsubscribe_shared_queue_requires_explicit_intent_even_on_other_connections(channel):
    other_channel = Channel()
    first = Subscription(channel, name="replicated-service")
    second = Subscription(other_channel, name="replicated-service")
    first.subscribe("Event")
    second.subscribe("Event")

    with pytest.raises(RuntimeError, match="shared_queue=True"):
        first.unsubscribe("Event")

    first._channel.queue_unbind.assert_not_called()
    second._channel.queue_unbind.assert_not_called()
    assert "Event" in first.topics
    assert "Event" in second.topics


def test_explicit_shared_unsubscribe_updates_local_replicas_before_restore(channel):
    first = StreamSubscription(channel, "replicas")
    second = StreamSubscription(channel, "replicas")
    for subscription in (first, second):
        subscription.subscribe("Camera.*.Frame")

    first.unsubscribe("Camera.*.Frame", shared_queue=True)

    first._channel.queue_unbind.assert_called_once_with(
        queue=first.name, exchange="is", routing_key="Camera.*.Frame"
    )
    for subscription in (first, second):
        assert not subscription.topics
        subscription._restore(channel._channel)
        subscription._channel.queue_bind.assert_called_once_with(
            queue=subscription.name, exchange="is", routing_key=subscription.name
        )


def test_anonymous_unsubscribe_keeps_other_queues_subscribed(channel):
    first, second = Subscription(channel), Subscription(channel)
    first.subscribe("Event")
    second.subscribe("Event")

    first.unsubscribe("Event")

    assert not first.topics
    assert second.topics == {"Event"}
    first._channel.queue_unbind.assert_called_once_with(
        queue=first.name, exchange="is", routing_key="Event"
    )
