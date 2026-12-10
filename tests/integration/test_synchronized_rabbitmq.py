"""Synchronization over a real RabbitMQ broker."""

import os

import pytest

from is_wire.core import Channel, Message, SyncedSubscription, new_uuid

pytestmark = pytest.mark.integration
URI = os.getenv("WIRE_RABBITMQ_URI", "amqp://guest:guest@localhost:5672")


def test_stream_publishers_feed_one_private_synced_subscription():
    prefix = f"sync.{new_uuid():x}"
    topics = (f"{prefix}.1.Frame", f"{prefix}.2.Frame")
    base = 1_700_000_000_000_000_000
    with Channel(URI) as consumer, Channel(URI) as producer:
        with SyncedSubscription(consumer, topics, timestamp_ns=lambda msg: int(msg.body)) as sync:
            for topic, offset_ms in [(topics[0], 40), (topics[0], 30), (topics[1], -30)]:
                producer.publish_stream(Message(str(base + offset_ms * 1_000_000).encode()), topic)

            batch = sync.consume(100, max_skew_ms=70)
            assert batch is not None
            assert [message.topic for message in batch] == list(topics)
            assert [int(message.body) - base for message in batch] == [40_000_000, -30_000_000]
            assert sync.consume(20) is None

            for topic, offset_ms in [(topics[0], 1), (topics[1], 5), (topics[0], 6)]:
                producer.publish_stream(Message(str(base + offset_ms * 1_000_000).encode()), topic)

            batch = sync.consume(100, max_skew_ms=10, low_latency=True)
            assert batch is not None
            assert [int(message.body) - base for message in batch] == [1_000_000, 5_000_000]
            batch = sync.consume(20, low_latency=True)
            assert batch is not None
            assert [int(message.body) - base for message in batch] == [6_000_000]
