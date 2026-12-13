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


def test_stream_publishers_feed_a_complete_mixed_schema_batch():
    image_pb2 = pytest.importorskip("is_msgs.image_pb2")
    if not hasattr(image_pb2, "Images"):
        pytest.skip("ObjectAnnotations.header requires is-msgs-sea>=1.4.0")
    prefix = f"sync.{new_uuid():x}"
    frame_topic = f"{prefix}.Frame"
    detections_topic = f"{prefix}.Detections"
    schemas = {frame_topic: image_pb2.Image, detections_topic: image_pb2.ObjectAnnotations}
    frame = image_pb2.Image(
        data=b"jpeg", timestamp_source=image_pb2.TIMESTAMP_SOURCE_GATEWAY_RECEIVE
    )
    frame.header.stamp.FromNanoseconds(1_700_000_000_000_000_001)
    detections = image_pb2.ObjectAnnotations()
    detections.header.CopyFrom(frame.header)
    with Channel(URI) as consumer, Channel(URI) as producer:
        with SyncedSubscription(consumer, list(schemas), schemas=schemas) as sync:
            producer.publish_stream(Message(frame), frame_topic)
            assert sync.consume_batch(100, require_all=True, low_latency=True) is None

            producer.publish_stream(Message(detections), detections_topic)
            producer.publish_stream(Message(frame), frame_topic)
            batch = sync.consume_batch(100, max_skew_ms=0, require_all=True, low_latency=True)
            assert batch.complete
            assert batch.skew_ms == 0
            assert batch.messages_by_topic[frame_topic].unpack(image_pb2.Image) == frame
            assert (
                batch.messages_by_topic[detections_topic].unpack(image_pb2.ObjectAnnotations)
                == detections
            )
