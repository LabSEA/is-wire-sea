"""Collect the newest messages from exact topics in a common time window."""

import math
import time
from collections.abc import Callable, Sequence

from google.protobuf.json_format import ParseError
from google.protobuf.message import DecodeError

from .channel import Channel
from .message import Message
from .subscription import Subscription

_NS_PER_MS = 1_000_000
_NS_PER_S = 1_000_000_000


def _duration_ns(value: float, name: str) -> int:
    nanoseconds = value * _NS_PER_MS
    if not math.isfinite(nanoseconds) or nanoseconds < 0:
        raise ValueError(f"{name} must be finite and non-negative")
    return int(nanoseconds)


def _message_timestamp_reader() -> Callable[[Message], int | None]:
    try:
        from is_msgs.image_pb2 import TIMESTAMP_SOURCE_CAMERA, Image
    except ImportError as error:
        raise ImportError(
            "The default message timestamp reader requires is-wire-sea[sync]. "
            "Install the extra or supply timestamp_ns."
        ) from error

    def read(message: Message) -> int | None:
        try:
            image = message.unpack(Image)
        except (DecodeError, ParseError, UnicodeError):
            return None
        if image.timestamp_source != TIMESTAMP_SOURCE_CAMERA or not image.header.HasField("stamp"):
            return None
        stamp = image.header.stamp
        if stamp.seconds < 0 or not 0 <= stamp.nanos < _NS_PER_S:
            return None
        return stamp.ToNanoseconds() or None

    return read


def _select_batch(
    latest: dict[str, tuple[int, Message] | None], skew_ns: int, age_ns: int | None
) -> list[Message] | None:
    candidates = [frame for frame in latest.values() if frame is not None]
    if age_ns is not None:
        now = time.time_ns()
        candidates = [frame for frame in candidates if 0 <= now - frame[0] <= age_ns]
    if not candidates:
        return None

    newest = max(stamp for stamp, _ in candidates)
    return [message for stamp, message in candidates if newest - stamp <= skew_ns]


class SyncedSubscription:
    """Own one private auto-ack subscription on a dedicated Channel.

    By default, reads Image.header.stamp from the payload and accepts only
    timestamps marked as originating from the camera. For other schemas, pass
    timestamp_ns, a function returning Unix nanoseconds or None to skip a
    message. Producers' timestamps must share a time base.

    Construct, consume and close on the Channel's I/O thread. Closing the
    subscription leaves the caller's Channel open.
    """

    def __init__(
        self,
        channel: Channel,
        topics: Sequence[str],
        *,
        timestamp_ns: Callable[[Message], int | None] | None = None,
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
        self._timestamp_ns = _message_timestamp_reader() if timestamp_ns is None else timestamp_ns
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
    ) -> list[Message] | None:
        """Return up to one message per topic, in input order, or None.

        Collect for window_ms of local monotonic time. Keep only messages within
        max_skew_ms of the newest message timestamp (defaults to window_ms).
        A batch may contain fewer messages than requested topics. A slow I/O
        operation or timestamp reader can extend the call beyond the window.

        With low_latency=True, return the first complete batch that satisfies
        max_skew_ms and max_age_ms. If none qualifies, use the normal selection
        at the end of the window, which can return a partial batch or None.

        With max_age_ms, compare the chosen messages' Unix timestamps to the
        consumer's wall clock when evaluating a batch. Keep ages from zero to
        max_age_ms inclusive before applying max_skew_ms.
        The consumer clock must be synchronized with the timestamp source.
        Age filtering is disabled by default. The broker's clock is unused in
        both timestamp comparisons.
        """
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
                    if batch is not None and len(batch) == len(latest):
                        return batch

        return _select_batch(latest, skew_ns, age_ns)

    def close(self) -> None:
        """Close the private subscription."""
        self._subscription.close()

    def __enter__(self) -> "SyncedSubscription":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
