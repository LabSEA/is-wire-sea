"""Synchronization semantics without a broker."""

from unittest.mock import MagicMock

import pytest

from is_wire.core import Channel, Message, Subscription, SyncedSubscription

TOPICS = ("Camera.1.Frame", "Camera.2.Frame")
EPOCH_NS = 1_700_000_000_000_000_000
MS = 1_000_000


@pytest.fixture
def channel(monkeypatch):
    connection = MagicMock()
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: connection)
    with Channel() as channel:
        yield channel


def frame(topic, stamp_ns):
    message = Message()
    message.topic = topic
    message.metadata = {"stamp_ns": stamp_ns}
    return message


def timestamp_ns(message):
    return message.metadata.get("stamp_ns")


def test_latest_uses_timestamp_and_includes_exact_boundary(channel, monkeypatch):
    first = frame(TOPICS[0], EPOCH_NS + 70 * MS)
    second = frame(TOPICS[1], EPOCH_NS)
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        monkeypatch.setattr(
            channel,
            "consume",
            MagicMock(
                side_effect=[
                    second,
                    first,
                    frame(TOPICS[0], EPOCH_NS),
                    TimeoutError(),
                ]
            ),
        )
        assert sync.consume(70) == [first, second]


def test_skew_is_independent_of_collection_window(channel, monkeypatch):
    first = frame(TOPICS[0], EPOCH_NS)
    second = frame(TOPICS[1], EPOCH_NS + 30 * MS + 1)
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        monkeypatch.setattr(
            channel,
            "consume",
            MagicMock(
                side_effect=[
                    first,
                    second,
                    TimeoutError(),
                    TimeoutError(),
                ]
            ),
        )
        assert sync.consume(70, max_skew_ms=30) == [second]
        assert sync.consume(70) is None


def test_age_uses_consumer_wall_clock_at_end_of_window(channel, monkeypatch):
    wall_now = EPOCH_NS
    first = frame(TOPICS[0], EPOCH_NS)
    second = frame(TOPICS[1], EPOCH_NS + 50 * MS)
    messages = iter([first, second])

    def consume(timeout):
        nonlocal wall_now
        message = next(messages, None)
        if message is None:
            wall_now += 100 * MS
            raise TimeoutError()
        return message

    monkeypatch.setattr("is_wire.core.synchronized.time.time_ns", lambda: wall_now)
    monkeypatch.setattr(channel, "consume", consume)
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        assert sync.consume(max_age_ms=50) == [second]


def test_age_filter_excludes_future_timestamp(channel, monkeypatch):
    future = frame(TOPICS[0], EPOCH_NS + MS)
    monkeypatch.setattr("is_wire.core.synchronized.time.time_ns", lambda: EPOCH_NS)
    monkeypatch.setattr(channel, "consume", MagicMock(side_effect=[future, TimeoutError()]))
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        assert sync.consume(max_age_ms=70) is None


@pytest.mark.parametrize("topic_count", [2, 4])
def test_low_latency_returns_first_complete_batch(channel, monkeypatch, topic_count):
    topics = [f"Camera.{index}.Frame" for index in range(topic_count)]
    oldest = frame(topics[0], EPOCH_NS - 25 * MS)
    matching = [frame(topic, EPOCH_NS) for topic in topics]
    later = frame(topics[0], EPOCH_NS + MS)
    consumer = MagicMock(side_effect=[oldest, *matching[1:], matching[0], later, TimeoutError()])
    monkeypatch.setattr(channel, "consume", consumer)
    with SyncedSubscription(channel, topics, timestamp_ns=timestamp_ns) as sync:
        assert sync.consume(70, max_skew_ms=10, low_latency=True) == matching
        assert consumer.call_count == topic_count + 1
        assert sync.consume(70, low_latency=True) == [later]


def test_low_latency_waits_for_a_fresh_complete_batch(channel, monkeypatch):
    stale = frame(TOPICS[0], EPOCH_NS - 60 * MS)
    fresh = frame(TOPICS[1], EPOCH_NS - 20 * MS)
    consumer = MagicMock(side_effect=[stale, fresh, TimeoutError()])
    monkeypatch.setattr(channel, "consume", consumer)
    monkeypatch.setattr("is_wire.core.synchronized.time.time_ns", lambda: EPOCH_NS)
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        assert sync.consume(70, max_age_ms=50, low_latency=True) == [fresh]
    assert consumer.call_count == 3


def test_busy_consume_stops_at_the_monotonic_deadline(channel, monkeypatch):
    unrelated = frame("unrelated", EPOCH_NS)
    monkeypatch.setattr(
        "is_wire.core.synchronized.time.monotonic_ns",
        iter(
            [
                0,
                0,
                40 * MS,
                70 * MS,
            ]
        ).__next__,
    )
    consumer = MagicMock(side_effect=[unrelated, unrelated])
    monkeypatch.setattr(channel, "consume", consumer)
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        assert sync.consume() is None
    assert [call.kwargs["timeout"] for call in consumer.call_args_list] == [0.07, 0.03]


def test_rejects_shared_channel_and_close_preserves_channel(channel):
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        with pytest.raises(ValueError, match="dedicated"):
            SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns)
        with Subscription(channel):
            with pytest.raises(ValueError, match="dedicated"):
                sync.consume()
    with pytest.raises(ConnectionError, match="closed"):
        sync.consume()
    assert channel.connection is not None
    assert not channel.subscriptions


def test_default_reads_camera_timestamp_in_payload(channel, monkeypatch):
    image_pb2 = pytest.importorskip("is_msgs.image_pb2")
    if not hasattr(image_pb2, "TIMESTAMP_SOURCE_CAMERA"):
        pytest.skip("Image does not declare timestamp_source")

    def image(topic, stamp, source):
        content = image_pb2.Image(data=b"jpeg", timestamp_source=source)
        if stamp is not None:
            content.header.stamp.FromNanoseconds(stamp)
        message = Message(content)
        message.topic = topic
        message.created_at = EPOCH_NS / 1e9
        return message

    camera = image_pb2.TIMESTAMP_SOURCE_CAMERA
    first = image(TOPICS[0], EPOCH_NS, camera)
    too_far = image(TOPICS[1], EPOCH_NS - 70 * MS - 1, camera)
    from_gateway = image(TOPICS[1], EPOCH_NS, image_pb2.TIMESTAMP_SOURCE_GATEWAY_RECEIVE)
    missing = image(TOPICS[1], None, camera)
    with SyncedSubscription(channel, TOPICS) as sync:
        monkeypatch.setattr(
            channel,
            "consume",
            MagicMock(
                side_effect=[
                    first,
                    too_far,
                    from_gateway,
                    missing,
                    TimeoutError(),
                ]
            ),
        )
        assert sync.consume() == [first]
