"""Synchronization semantics without a broker."""

from unittest.mock import MagicMock

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from is_wire.core import Channel, Message, Subscription, SyncedBatch, SyncedSubscription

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


def stamped_message(topic, payload, stamp_ns):
    payload.header.stamp.FromNanoseconds(stamp_ns)
    message = Message(payload)
    message.topic = topic
    return message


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


def test_require_camera_timestamp_filters_image_source(channel, monkeypatch):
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
    with SyncedSubscription(channel, TOPICS, require_camera_timestamp=True) as sync:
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


def test_batch_describes_partial_selection(channel, monkeypatch):
    topics = (*TOPICS, "Camera.3.Frame", "Camera.4.Frame")
    too_old = frame(topics[0], EPOCH_NS - 10 * MS)
    newest = frame(topics[1], EPOCH_NS + 3 * MS + 1)
    recent = frame(topics[2], EPOCH_NS)
    monkeypatch.setattr(
        channel, "consume", MagicMock(side_effect=[recent, newest, too_old, TimeoutError()])
    )
    with SyncedSubscription(channel, topics, timestamp_ns=timestamp_ns) as sync:
        batch = sync.consume_batch(max_skew_ms=4)
    assert isinstance(batch, SyncedBatch)
    assert list(batch.messages_by_topic.items()) == [(topics[1], newest), (topics[2], recent)]
    assert list(batch.timestamps_ns_by_topic.items()) == [
        (topics[1], EPOCH_NS + 3 * MS + 1),
        (topics[2], EPOCH_NS),
    ]
    assert batch.skew_ms == 3.000001
    assert batch.missing_topics == (topics[0], topics[3])
    assert not batch.complete


@pytest.mark.parametrize("entry_point", ["consume", "consume_batch"])
@pytest.mark.parametrize("low_latency", [False, True])
def test_require_all_filters_batches_with_topics_outside_skew(
    channel, monkeypatch, entry_point, low_latency
):
    too_old = frame(TOPICS[0], EPOCH_NS - 10 * MS)
    recent = frame(TOPICS[1], EPOCH_NS)
    matching = frame(TOPICS[0], EPOCH_NS + MS)
    messages = MagicMock(
        side_effect=[too_old, recent, TimeoutError(), recent, matching, TimeoutError()]
    )
    monkeypatch.setattr(channel, "consume", messages)
    with SyncedSubscription(channel, TOPICS, timestamp_ns=timestamp_ns) as sync:
        consume = getattr(sync, entry_point)
        assert consume(max_skew_ms=5, low_latency=low_latency, require_all=True) is None
        complete = consume(max_skew_ms=5, low_latency=low_latency, require_all=True)
    if entry_point == "consume":
        assert complete == [matching, recent]
    else:
        assert complete.complete
        assert complete.missing_topics == ()
        assert list(complete.messages_by_topic.values()) == [matching, recent]
        assert complete.skew_ms == 1.0
    assert messages.call_count == (5 if low_latency else 6)


def test_validates_schema_mapping_before_opening_subscription(channel):
    with pytest.raises(ValueError, match="exactly the requested topics"):
        SyncedSubscription(channel, TOPICS, schemas={TOPICS[0]: Timestamp})
    with pytest.raises(TypeError, match="Protobuf message class"):
        SyncedSubscription(channel, TOPICS, schemas=dict.fromkeys(TOPICS, dict))
    with pytest.raises(ValueError, match=r"Timestamp at header\.stamp"):
        SyncedSubscription(channel, TOPICS, schemas=dict.fromkeys(TOPICS, Timestamp))
    assert not channel.subscriptions


def test_mixed_schemas_read_header_stamps(channel, monkeypatch):
    image_pb2 = pytest.importorskip("is_msgs.image_pb2")
    if not hasattr(image_pb2, "Images"):
        pytest.skip("ObjectAnnotations.header requires is-msgs-sea>=1.4.0")
    robot_pb2 = pytest.importorskip("is_msgs.robot_pb2")
    detections_topic = "Camera.1.Detections"
    imu_topic = "Robot.1.Imu"
    schemas = {
        TOPICS[0]: image_pb2.Image,
        detections_topic: image_pb2.ObjectAnnotations,
        imu_topic: robot_pb2.Imu,
    }
    image = stamped_message(
        TOPICS[0], image_pb2.Image(timestamp_source=image_pb2.TIMESTAMP_SOURCE_CAMERA), EPOCH_NS
    )
    detections = stamped_message(
        detections_topic, image_pb2.ObjectAnnotations(), EPOCH_NS + 2 * MS
    )
    imu = stamped_message(imu_topic, robot_pb2.Imu(), EPOCH_NS + MS)
    malformed = Message(b"\xff")
    malformed.topic = detections_topic
    unstamped = Message(image_pb2.ObjectAnnotations(frame_id=5))
    unstamped.topic = detections_topic
    invalid_imu = robot_pb2.Imu()
    invalid_imu.header.stamp.seconds = 253_402_300_800
    invalid = Message(invalid_imu)
    invalid.topic = imu_topic
    consumer = MagicMock(side_effect=[malformed, unstamped, detections, invalid, imu, image])
    monkeypatch.setattr(channel, "consume", consumer)
    with SyncedSubscription(channel, list(schemas), schemas=schemas) as sync:
        batch = sync.consume_batch(max_skew_ms=2, require_all=True, low_latency=True)
    assert batch.complete
    assert list(batch.messages_by_topic.values()) == [image, detections, imu]
    assert batch.skew_ms == 2.0
    with pytest.raises(ValueError, match="Image schema for 'Camera.1.Detections'"):
        batch.to_images()


def test_to_images_preserves_headers_and_uses_the_newest_original_stamp(channel, monkeypatch):
    image_pb2 = pytest.importorskip("is_msgs.image_pb2")
    if not hasattr(image_pb2, "Images"):
        pytest.skip("Images requires is-msgs-sea>=1.4.0")
    left = image_pb2.Image(
        data=b"left", sequence=5, timestamp_source=image_pb2.TIMESTAMP_SOURCE_CAMERA
    )
    left.header.frame_id = "left_camera"
    right = image_pb2.Image(
        data=b"right", sequence=9, timestamp_source=image_pb2.TIMESTAMP_SOURCE_GATEWAY_RECEIVE
    )
    right.header.frame_id = "right_camera"
    first = stamped_message(TOPICS[0], left, EPOCH_NS + 1)
    second = stamped_message(TOPICS[1], right, EPOCH_NS + 2)
    for message in (first, second):
        message.metadata = {"stamp_ns": EPOCH_NS}
    monkeypatch.setattr(channel, "consume", MagicMock(side_effect=[second, first]))
    with SyncedSubscription(
        channel, TOPICS, schemas=dict.fromkeys(TOPICS, image_pb2.Image), timestamp_ns=timestamp_ns
    ) as sync:
        batch = sync.consume_batch(max_skew_ms=0, low_latency=True)
    assert batch.skew_ms == 0.0
    images = batch.to_images()
    assert list(images.images) == [left, right]
    assert images.header.stamp.ToNanoseconds() == EPOCH_NS + 2
    assert images.header.frame_id == ""
    assert not images.HasField("sequence")
    images = batch.to_images(sequence=0, frame_id="common_frame")
    assert images.HasField("sequence")
    assert images.sequence == 0
    assert images.header.frame_id == "common_frame"


@pytest.mark.parametrize(
    "source_name", ["TIMESTAMP_SOURCE_UNSPECIFIED", "TIMESTAMP_SOURCE_GATEWAY_RECEIVE"]
)
def test_default_accepts_any_image_source_with_stamp(channel, monkeypatch, source_name):
    image_pb2 = pytest.importorskip("is_msgs.image_pb2")
    if not hasattr(image_pb2, "TIMESTAMP_SOURCE_GATEWAY_RECEIVE"):
        pytest.skip("Image does not declare timestamp_source")
    payload = image_pb2.Image(timestamp_source=getattr(image_pb2, source_name))
    unstamped = Message(payload)
    unstamped.topic = TOPICS[0]
    message = stamped_message(TOPICS[0], payload, EPOCH_NS)
    monkeypatch.setattr(channel, "consume", MagicMock(side_effect=[unstamped, message]))
    with SyncedSubscription(channel, TOPICS[:1]) as sync:
        batch = sync.consume_batch(low_latency=True)
    assert batch.messages_by_topic[TOPICS[0]] is message
    assert batch.skew_ms == 0.0
