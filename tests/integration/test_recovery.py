import os
import socket

import amqp
import pytest

from is_wire.core import Channel, Message, StreamSubscription, Subscription, new_uuid

pytestmark = pytest.mark.integration
URI = os.getenv("WIRE_RABBITMQ_URI", "amqp://guest:guest@localhost:5672")


def test_tcp_disconnect_restores_standard_bindings_and_consumer_identity():
    topic = f"recovery.{new_uuid():x}"
    with Channel(URI) as publisher, Channel(URI) as consumer:
        subscription = Subscription(consumer)
        subscription.subscribe(topic)
        old_name, identifier = subscription.name, subscription.id
        consumer.connection.transport.sock.shutdown(socket.SHUT_RDWR)
        with pytest.raises(TimeoutError):
            consumer.consume(timeout=0.5)
        assert subscription.name != old_name
        assert subscription.id == identifier
        publisher.publish(Message(b"after reset"), topic=topic)
        received = consumer.consume(timeout=2)
        assert received.body == b"after reset"
        assert received.subscription_id == identifier


def test_tcp_disconnect_restores_dedicated_stream_channel_and_qos():
    group = f"recovery-{new_uuid():x}"
    topic = f"frames.{new_uuid():x}"
    with Channel(URI) as publisher, Channel(URI) as consumer:
        stream = StreamSubscription(consumer, group)
        stream.subscribe(topic)
        old_channel, queue = stream._channel, stream.name
        consumer.connection.transport.sock.shutdown(socket.SHUT_RDWR)
        with pytest.raises(TimeoutError):
            stream.consume(timeout=0.5)
        assert stream.name == queue
        assert stream._channel is not old_channel
        assert stream._channel is not consumer._channel
        publisher.publish_stream(Message(b"after reset"), topic=topic)
        received = stream.consume(timeout=2)
        assert received.body == b"after reset"
        assert received.ack() is True


def test_cancel_anonymous_consumer_deletes_only_its_queue():
    with Channel(URI) as channel:
        subscription = Subscription(channel)
        name = subscription.name
        subscription.close()
        probe = channel.connection.channel()
        with pytest.raises(amqp.exceptions.NotFound):
            probe.queue_declare(queue=name, passive=True)
        assert not channel.subscriptions
