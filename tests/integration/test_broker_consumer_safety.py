"""Consumer safety regressions that require a real RabbitMQ broker."""

import os

import amqp
import pytest

from is_wire.core import Channel, Message, StreamSubscription, Subscription, new_uuid

pytestmark = pytest.mark.integration
URI = os.getenv("WIRE_RABBITMQ_URI", "amqp://guest:guest@localhost:5672")


@pytest.mark.parametrize("streaming", [False, True])
def test_malformed_envelope_releases_prefetch_and_consumption_continues(streaming):
    topic = f"safe-envelope.{new_uuid():x}"
    with Channel(URI) as channel:
        if streaming:
            subscription = StreamSubscription(channel, f"safe-{new_uuid():x}")
            consume = subscription.consume
        else:
            subscription = Subscription(channel, auto_ack=False, prefetch=1)
            consume = channel.consume
        subscription.subscribe(topic)
        raw = amqp.Message(b"malformed", correlation_id="invalid-hex")
        channel._channel.basic_publish(raw, exchange=channel._exchange, routing_key=topic)
        # Leave the malformed frame in flight before publishing the valid one;
        # a stream queue deliberately keeps only one pending frame.
        while not (
            subscription._stream_deliveries if streaming else subscription._deliveries
        ):
            channel.connection.drain_events(timeout=2)
        channel.publish(Message(b"valid"), topic=topic)

        message = consume(timeout=2)

        assert message.body == b"valid"
        assert message.ack()


def test_shared_unsubscribe_guard_preserves_delivery_on_another_connection():
    topic = f"safe-bindings.{new_uuid():x}"
    name = f"replicas-{new_uuid():x}"
    with Channel(URI) as first_channel, Channel(URI) as second_channel:
        first = Subscription(first_channel, name=name, auto_ack=False, prefetch=1)
        second = Subscription(second_channel, name=name, auto_ack=False, prefetch=1)
        first.subscribe(topic)
        second.subscribe(topic)
        with pytest.raises(RuntimeError, match="shared_queue=True"):
            first.unsubscribe(topic)
        first.close()

        second_channel.publish(Message(b"still bound"), topic=topic)
        message = second_channel.consume(timeout=2)
        assert message.body == b"still bound"
        assert message.ack()
