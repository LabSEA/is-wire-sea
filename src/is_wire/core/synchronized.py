"""Collect the newest messages from exact topics in a common time window."""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.json_format import ParseError
from google.protobuf.message import DecodeError
from google.protobuf.message import Message as ProtobufMessage

from .channel import Channel
from .message import Message
from .subscription import Subscription

if TYPE_CHECKING:
    from is_msgs.image_pb2 import Images

_NS_PER_MS = 1_000_000
_NS_PER_S = 1_000_000_000
_IMAGE_FULL_NAME = "is.vision.Image"
_MIN_TIMESTAMP_SECONDS = -62_135_596_800
_MAX_TIMESTAMP_SECONDS = 253_402_300_799


def _duration_ns(value: float, name: str) -> int:
    nanoseconds = value * _NS_PER_MS
    if not math.isfinite(nanoseconds) or nanoseconds < 0:
        raise ValueError(f"{name} must be finite and non-negative")
    return int(nanoseconds)


def _message_field(fields: Mapping[str, FieldDescriptor], name: str) -> FieldDescriptor | None:
    descriptor = fields.get(name)
    if descriptor is None or descriptor.message_type is None or not descriptor.has_presence:
        return None
    return descriptor


def _validate_timestamp_schema(topic: str, schema: type[ProtobufMessage]) -> None:
    header = _message_field(schema.DESCRIPTOR.fields_by_name, "header")
    stamp = None if header is None else _message_field(header.message_type.fields_by_name, "stamp")
    if stamp is None or stamp.message_type.full_name != "google.protobuf.Timestamp":
        raise ValueError(
            f"Schema for {topic!r} must have a google.protobuf.Timestamp at header.stamp"
        )


def _header_stamp_ns(payload: ProtobufMessage) -> int | None:
    if not payload.header.HasField("stamp"):
        return None
    stamp = payload.header.stamp
    if not (
        _MIN_TIMESTAMP_SECONDS <= stamp.seconds <= _MAX_TIMESTAMP_SECONDS
        and 0 <= stamp.nanos < _NS_PER_S
    ):
        return None
    return stamp.seconds * _NS_PER_S + stamp.nanos


def _timestamp_from_payload(
    message: Message, schema: type[ProtobufMessage], require_camera_timestamp: bool
) -> int | None:
    try:
        payload = message.unpack(schema)
    except (DecodeError, ParseError, UnicodeError):
        return None
    stamp = _header_stamp_ns(payload)
    if require_camera_timestamp and schema.DESCRIPTOR.full_name == _IMAGE_FULL_NAME:
        if stamp is None or stamp <= 0:
            return None
        source = schema.DESCRIPTOR.fields_by_name.get("timestamp_source")
        if source is None or source.enum_type is None:
            return None
        camera = source.enum_type.values_by_name.get("TIMESTAMP_SOURCE_CAMERA")
        if camera is None or payload.timestamp_source != camera.number:
            return None
    return stamp


@dataclass(frozen=True)
class SyncedBatch:
    """A non-empty synchronized batch, ordered by the subscription's topics."""

    messages_by_topic: Mapping[str, Message]
    timestamps_ns_by_topic: Mapping[str, int]
    missing_topics: tuple[str, ...]
    _schemas: Mapping[str, type[ProtobufMessage]] = field(repr=False, compare=False)

    @property
    def complete(self) -> bool:
        """Whether every requested topic contributed a message."""
        return not self.missing_topics

    @property
    def skew_ms(self) -> float:
        """Difference between the oldest and newest selected timestamps."""
        stamps = self.timestamps_ns_by_topic.values()
        return (max(stamps) - min(stamps)) / _NS_PER_MS

    def to_images(self, *, sequence: int | None = None, frame_id: str = "") -> Images:
        """Pack an Image-only batch as Images, retaining each original header.

        Use frame_id only when the images share a coordinate frame. The batch
        sequence is optional and independent of the original image sequences.
        The aggregate stamp uses the newest valid capture stamp in the images.
        """
        try:
            from is_msgs.image_pb2 import Image, Images
        except ImportError as error:
            raise ImportError("to_images() requires is-msgs-sea 1.4.0 or newer") from error
        for topic in self.messages_by_topic:
            schema = self._schemas.get(topic)
            if schema is None or schema.DESCRIPTOR.full_name != _IMAGE_FULL_NAME:
                raise ValueError(f"to_images() requires an Image schema for {topic!r}")

        images = Images()
        newest = None
        for message in self.messages_by_topic.values():
            image = message.unpack(Image)
            images.images.append(image)
            stamp = _header_stamp_ns(image)
            if stamp is not None and (newest is None or stamp > newest):
                newest = stamp
        if newest is not None:
            images.header.stamp.FromNanoseconds(newest)
        if frame_id:
            images.header.frame_id = frame_id
        if sequence is not None:
            images.sequence = sequence
        return images


def _select_batch(
    latest: dict[str, tuple[int, Message] | None], skew_ns: int, age_ns: int | None
) -> dict[str, tuple[int, Message]]:
    candidates = {topic: frame for topic, frame in latest.items() if frame is not None}
    if age_ns is not None:
        now = time.time_ns()
        candidates = {
            topic: frame for topic, frame in candidates.items() if 0 <= now - frame[0] <= age_ns
        }
    if not candidates:
        return {}

    newest = max(stamp for stamp, _ in candidates.values())
    return {topic: frame for topic, frame in candidates.items() if newest - frame[0] <= skew_ns}


class SyncedSubscription:
    """Own one private auto-ack subscription on a dedicated Channel.

    By default, reads Image.header.stamp from the payload regardless of the
    timestamp source. Set require_camera_timestamp=True to accept only Image
    timestamps marked as originating from the camera. Supply a Protobuf schema
    per topic to read its header.stamp, or override extraction with timestamp_ns,
    a function returning Unix nanoseconds or None to skip a message.
    Producers' timestamps must share a time base.

    Construct, consume and close on the Channel's I/O thread. Closing the
    subscription leaves the caller's Channel open.
    """

    def __init__(
        self,
        channel: Channel,
        topics: Sequence[str],
        *,
        timestamp_ns: Callable[[Message], int | None] | None = None,
        schemas: Mapping[str, type[ProtobufMessage]] | None = None,
        require_camera_timestamp: bool = False,
    ) -> None:
        if isinstance(topics, str) or not topics:
            raise ValueError("topics must be a non-empty sequence of exact routing keys")
        for topic in topics:
            if (
                not isinstance(topic, str)
                or not topic
                or {"*", "#"}.intersection(topic.split("."))
            ):
                raise ValueError("topics must contain only non-empty exact routing keys")
        if channel.subscriptions:
            raise ValueError("SyncedSubscription requires a dedicated Channel")
        if timestamp_ns is not None and not callable(timestamp_ns):
            raise TypeError("timestamp_ns must be callable")

        self._topics = tuple(dict.fromkeys(topics))
        if schemas is None:
            topic_schemas = {}
            if timestamp_ns is None:
                try:
                    from is_msgs.image_pb2 import Image
                except ImportError as error:
                    raise ImportError(
                        "The default Image reader requires is-wire-sea[sync]. "
                        "Install the extra, configure schemas, or supply timestamp_ns."
                    ) from error
                if "header" not in Image.DESCRIPTOR.fields_by_name:
                    raise ImportError("The default Image reader requires is-wire-sea[sync]")
                topic_schemas = dict.fromkeys(self._topics, Image)
        else:
            topic_schemas = dict(schemas)
            if topic_schemas.keys() != set(self._topics):
                raise ValueError("schemas must map exactly the requested topics")
        for topic, schema in topic_schemas.items():
            if not isinstance(schema, type) or not issubclass(schema, ProtobufMessage):
                raise TypeError(f"Schema for {topic!r} must be a Protobuf message class")
            if timestamp_ns is None:
                _validate_timestamp_schema(topic, schema)

        self._schemas = MappingProxyType(topic_schemas)
        self._timestamp_ns = timestamp_ns
        self._require_camera_timestamp = require_camera_timestamp
        self._channel = channel
        self._subscription = Subscription(channel)
        try:
            for topic in self._topics:
                self._subscription.subscribe(topic)
        except BaseException:
            self._subscription.close()
            raise

    def consume(
        self,
        window_ms: float = 70,
        *,
        max_skew_ms: float | None = None,
        max_age_ms: float | None = None,
        low_latency: bool = False,
        require_all: bool = False,
    ) -> list[Message] | None:
        """Return up to one message per topic, in input order, or None.

        Collect for window_ms of local monotonic time. Keep only messages within
        max_skew_ms of the newest message timestamp (defaults to window_ms).
        A batch may contain fewer messages than requested topics. A slow I/O
        operation or timestamp reader can extend the call beyond the window.
        With require_all=True, return None unless all requested topics qualify.

        With low_latency=True, return the first complete batch that satisfies
        max_skew_ms and max_age_ms. If none qualifies, use the normal selection
        at the end of the window, with partial batches allowed by default.

        With max_age_ms, compare the chosen messages' Unix timestamps to the
        consumer's wall clock when evaluating a batch. Keep ages from zero to
        max_age_ms inclusive before applying max_skew_ms.
        The consumer clock must be synchronized with the timestamp source.
        Age filtering is disabled by default. The broker's clock is unused in
        both timestamp comparisons.
        """
        selected = self._collect(window_ms, max_skew_ms, max_age_ms, low_latency, require_all)
        return [message for _, message in selected.values()] if selected else None

    def consume_batch(
        self,
        window_ms: float = 70,
        *,
        max_skew_ms: float | None = None,
        max_age_ms: float | None = None,
        low_latency: bool = False,
        require_all: bool = False,
    ) -> SyncedBatch | None:
        """Collect with the same rules as consume() and include topic and timestamp details."""
        selected = self._collect(window_ms, max_skew_ms, max_age_ms, low_latency, require_all)
        if not selected:
            return None
        return SyncedBatch(
            messages_by_topic=MappingProxyType(
                {topic: message for topic, (_, message) in selected.items()}
            ),
            timestamps_ns_by_topic=MappingProxyType(
                {topic: stamp for topic, (stamp, _) in selected.items()}
            ),
            missing_topics=tuple(topic for topic in self._topics if topic not in selected),
            _schemas=self._schemas,
        )

    def _collect(
        self,
        window_ms: float,
        max_skew_ms: float | None,
        max_age_ms: float | None,
        low_latency: bool,
        require_all: bool,
    ) -> dict[str, tuple[int, Message]]:
        if self._subscription not in self._channel.subscriptions:
            raise ConnectionError("SyncedSubscription is closed")
        if len(self._channel.subscriptions) != 1:
            raise ValueError("SyncedSubscription requires a dedicated Channel")
        window_ns = _duration_ns(window_ms, "window_ms")
        if window_ns == 0:
            raise ValueError("window_ms must be positive")
        skew_ns = window_ns if max_skew_ms is None else _duration_ns(max_skew_ms, "max_skew_ms")
        age_ns = None if max_age_ms is None else _duration_ns(max_age_ms, "max_age_ms")

        latest: dict[str, tuple[int, Message] | None] = dict.fromkeys(self._topics)
        missing = len(latest)
        deadline = time.monotonic_ns() + window_ns
        while (remaining := deadline - time.monotonic_ns()) > 0:
            try:
                message = self._channel.consume(timeout=remaining / _NS_PER_S)
            except TimeoutError:
                break
            topic = message.topic
            if topic not in latest:
                continue
            if self._timestamp_ns is None:
                stamp = _timestamp_from_payload(
                    message, self._schemas[topic], self._require_camera_timestamp
                )
            else:
                stamp = self._timestamp_ns(message)
            if stamp is None:
                continue
            previous = latest[topic]
            if previous is not None and stamp < previous[0]:
                continue
            latest[topic] = stamp, message
            if low_latency:
                if previous is None:
                    missing -= 1
                if missing == 0:
                    batch = _select_batch(latest, skew_ns, age_ns)
                    if len(batch) == len(latest):
                        return batch

        batch = _select_batch(latest, skew_ns, age_ns)
        return {} if require_all and len(batch) != len(latest) else batch

    def close(self) -> None:
        """Close the private subscription."""
        self._subscription.close()

    def __enter__(self) -> SyncedSubscription:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
