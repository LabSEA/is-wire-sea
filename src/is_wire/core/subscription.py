from __future__ import annotations

import logging
import math
import signal
import threading
import time
from collections import deque
from threading import Event, Thread
from typing import TYPE_CHECKING

import amqp

from .metrics import (
    STREAM_CALLBACK_ERRORS,
    STREAM_FRAME_AGE,
    STREAM_PROCESSING,
)
from .utils import consumer_id, now

if TYPE_CHECKING:
    from collections.abc import Callable

    from .message import Message

QUEUE_EXPIRY_MILLISECONDS = 5 * 60 * 1000
STREAM_MESSAGE_TTL_MILLISECONDS = 2 * 1000
STREAM_SHUTDOWN_TIMEOUT_SECONDS = 5.0


class Subscription:
    """Consumer registration with explicit cleanup on its parent's I/O thread."""
    def __init__(
        self,
        channel,
        name=None,
        *,
        auto_ack=True,
        prefetch=0,
        queue_arguments=None,
        _amqp_channel=None,
    ):
        if channel._closed or channel.connection is None or channel._channel is None:
            raise ConnectionError("RabbitMQ connection is closed or unavailable")
        self._parent = channel
        self._closed = False
        self._owns_channel = _amqp_channel is not None
        self._id = consumer_id()
        self._name = self._id if name is None else name
        self._anonymous = name is None
        self._topics = set()
        self._deliveries = deque()
        self._exchange = channel._exchange
        self._auto_ack = auto_ack
        self._prefetch = prefetch
        self._queue_arguments = dict(queue_arguments or {})
        if not self._anonymous:
            self._queue_arguments.setdefault("x-expires", QUEUE_EXPIRY_MILLISECONDS)
        self._on_message = self._enqueue
        self._channel = _amqp_channel or channel._channel
        self._channel.auto_decode = False
        try:
            self._declare()
        except BaseException:
            # A consume/declaration timeout can leave a live broker consumer
            # before this object is registered. Drop the connection rather
            # than leak a consumer that cannot participate in recovery.
            self._closed = True
            self._clear_deliveries()
            channel._collect_connection()
            raise
        channel._register_subscription(self)

    def _declare(self):
        self._channel.queue_declare(
            queue=self._name,
            passive=False,
            durable=not self._anonymous,
            exclusive=self._anonymous,
            auto_delete=self._anonymous,
            arguments=self._queue_arguments or None,
        )
        self._channel.queue_bind(
            queue=self._name,
            exchange=self._exchange,
            routing_key=self._name,
        )
        if not self._auto_ack:
            self._channel.basic_qos(0, self._prefetch, False)
        self._channel.basic_consume(
            queue=self._name,
            callback=self._on_message,
            consumer_tag=self._id,
            no_local=False,
            no_ack=self._auto_ack,
            exclusive=False,
        )
        for topic in self._topics:
            self._channel.queue_bind(
                queue=self._name,
                exchange=self._exchange,
                routing_key=topic,
            )

    def _restore(self, channel):
        self._clear_deliveries()
        self._channel = channel
        if self._anonymous:
            # Exclusive queues belong to their original connection. RabbitMQ
            # can keep that connection alive briefly after a TCP reset, so
            # redeclaring the same queue name may fail with RESOURCE_LOCKED.
            # A fresh queue also reflects that in-flight replies were lost
            # with the old connection.
            self._name = consumer_id()
        self._declare()

    def _clear_deliveries(self):
        self._deliveries.clear()

    def _enqueue(self, delivery):
        self._deliveries.append(delivery)
        self._parent._delivery_ready(self)

    def subscribe(self, topic: str) -> None:
        if self._closed:
            raise RuntimeError("Subscription is closed")
        if not isinstance(topic, str) or not topic:
            raise ValueError("topic must be a non-empty string")
        if topic in self._topics:
            return
        self._channel.queue_bind(
            queue=self._name,
            exchange=self._exchange,
            routing_key=topic,
        )
        self._topics.add(topic)

    def unsubscribe(self, topic: str, *, shared_queue: bool = False) -> None:
        """Remove a binding; named queues require explicit shared_queue=True.

        A named queue's binding belongs to all its consumers. Coordinate this
        operation with replicas on other connections, including reconnects.
        To stop only this consumer, call close() instead.
        """
        if self._closed:
            raise RuntimeError("Subscription is closed")
        if topic not in self._topics:
            raise KeyError(topic)
        if not self._anonymous and not shared_queue:
            raise RuntimeError(
                "Unsubscribing a named queue affects every replica; "
                "pass shared_queue=True for a coordinated queue-wide change, "
                "or close() to stop only this consumer"
            )
        self._channel.queue_unbind(
            queue=self._name,
            exchange=self._exchange,
            routing_key=topic,
        )
        # Keep registrations on this connection consistent, so a local restore
        # cannot silently recreate the binding that was explicitly removed.
        for subscription in self._parent.subscriptions:
            if subscription.name == self._name:
                subscription._topics.discard(topic)

    def _discard_invalid_delivery(self, delivery):
        if self._auto_ack:
            return
        try:
            delivery.channel.basic_reject(delivery.delivery_info["delivery_tag"], requeue=False)
        except (amqp.exceptions.ConnectionError, amqp.exceptions.ChannelError, OSError):
            # Release the prefetch slot through connection cleanup if rejecting
            # on the original delivery channel failed. Never reuse its tag.
            self._parent._collect_connection()

    def close(self, *, timeout: float = 5.0) -> None:
        """Cancel this consumer; keep shared queues and bindings for other consumers.

        Buffered manual deliveries are requeued. Deliveries already returned
        to the caller remain the caller's responsibility on a shared channel.
        Call from the thread that owns the parent Channel.
        """
        if self._closed:
            return
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("close timeout must be finite and non-negative")
        self._closed = True
        try:
            if not self._parent._closed and self._parent.connection is not None:
                with self._parent.connection.transport.having_timeout(timeout):
                    self._channel.basic_cancel(self._id)
                    if self._owns_channel:
                        self._channel.close()
                    elif not self._auto_ack:
                        for delivery in self._deliveries:
                            self._channel.basic_reject(
                                delivery.delivery_info["delivery_tag"], requeue=True
                            )
        except (amqp.exceptions.ConnectionError, amqp.exceptions.ChannelError, OSError):
            # If cancellation is ambiguous, drop this connection so a ghost
            # consumer cannot keep receiving messages after unregistering.
            self._parent._collect_connection()
        finally:
            self._clear_deliveries()
            self._parent._unregister_subscription(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False

    @property
    def id(self):
        return self._id

    @property
    def name(self):
        return self._name

    @property
    def topics(self):
        return self._topics

    @property
    def auto_ack(self):
        return self._auto_ack


class StreamSubscription(Subscription):
    """Assinatura agrupada do quadro mais recente para payloads binários em tempo real."""

    def __init__(self, channel, group):
        if not isinstance(group, str) or not group.strip():
            raise ValueError("stream group must be a non-empty string")
        if channel._closed or channel.connection is None or channel._channel is None:
            raise ConnectionError("RabbitMQ connection is closed or unavailable")
        self._group = group.strip()
        self._stream_deliveries = deque()
        self._stopped = Event()
        self._run_lock = threading.Lock()
        self._callback_thread = None
        try:
            amqp_channel = channel.connection.channel()
        except BaseException:
            channel._collect_connection()
            raise
        super().__init__(
            channel,
            name=f"is-wire.stream.{self._group}",
            auto_ack=False,
            prefetch=1,
            queue_arguments={
                "x-expires": QUEUE_EXPIRY_MILLISECONDS,
                "x-message-ttl": STREAM_MESSAGE_TTL_MILLISECONDS,
                "x-max-length": 1,
                "x-overflow": "drop-head",
            },
            _amqp_channel=amqp_channel,
        )

    def _declare(self):
        self._on_message = self._stream_deliveries.append
        super()._declare()

    def _restore(self, channel):
        self._clear_deliveries()
        self._channel = self._parent.connection.channel()
        self._channel.auto_decode = False
        self._declare()

    def _clear_deliveries(self):
        super()._clear_deliveries()
        self._stream_deliveries.clear()

    @property
    def group(self):
        return self._group

    def stop(self):
        self._stopped.set()

    def close(self, *, timeout: float = 5.0) -> None:
        self.stop()
        super().close(timeout=timeout)
        self._stream_deliveries.clear()

    def _settle(self, message, *, reject=False):
        if message._delivery_channel is not self._channel:
            # Delivery tags belong to the old AMQP channel. Never transfer a
            # settlement to the restored channel, where that tag may be reused.
            return
        try:
            if reject:
                message.reject(requeue=False)
            else:
                message.ack()
        except (amqp.exceptions.RecoverableConnectionError, OSError):
            # A confirmação pode não ter chegado ao broker. Não repita a
            # confirmação em um novo canal; deixe o RabbitMQ reentregar.
            self._parent._collect_connection()

    def consume(self, timeout: float | None = None) -> Message | None:
        if self._closed:
            raise RuntimeError("Subscription is closed")

        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("timeout must be greater than or equal to zero")
        deadline = None if timeout is None else time.monotonic() + timeout

        while True:
            while not self._stream_deliveries:
                if self._stopped.is_set():
                    return None
                self._parent._drain_events(deadline=deadline, stop_event=self._stopped)
                if (
                    deadline is not None
                    and time.monotonic() >= deadline
                    and not self._stream_deliveries
                ):
                    raise TimeoutError()

            delivery = self._stream_deliveries.popleft()
            message = self._parent._convert_delivery(delivery, self, profile="stream")
            if message is not None:
                STREAM_FRAME_AGE.labels(self._exchange, self._group).observe(
                    max(0.0, now() - message.created_at)
                )
                return message
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError()

    def run(
        self, callback: Callable[[Message], object], *, poll_during_callback: bool = False,
    ) -> None:
        """Process sequentially in callback threads and settle on the run thread.

        Opt-in polling keeps the connection active during slow callbacks. With
        polling enabled, callbacks must use a separate Channel for AMQP I/O and
        leave ack/reject to run(); stop() may be called from any thread.
        """
        if not self._run_lock.acquire(blocking=False):
            raise RuntimeError("StreamSubscription.run is already active")
        try:
            if self._closed:
                raise RuntimeError("Subscription is closed")
            if self._callback_thread is not None and self._callback_thread.is_alive():
                raise RuntimeError("Previous stream callback is still running")
            self._run(callback, poll_during_callback=poll_during_callback)
        finally:
            self._run_lock.release()

    def _run(self, callback, *, poll_during_callback):
        if not callable(callback):
            raise TypeError("stream callback must be callable")
        self._stopped.clear()
        previous_handlers = {}

        def request_stop(signum, frame):
            del signum, frame
            self.stop()

        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, signal.SIGTERM):
                previous_handlers[signum] = signal.getsignal(signum)
                signal.signal(signum, request_stop)

        try:
            while not self._stopped.is_set():
                try:
                    message = self.consume(timeout=1.0)
                except TimeoutError:
                    continue
                if message is None:
                    break
                begin = time.monotonic()
                completed = Event()
                outcome = {}

                def invoke_callback(
                    current_message=message,
                    current_outcome=outcome,
                    current_completed=completed,
                ):
                    try:
                        callback(current_message)
                    except BaseException as callback_error:
                        current_outcome["error"] = callback_error
                    finally:
                        current_completed.set()

                self._callback_thread = Thread(target=invoke_callback, daemon=True)
                self._callback_thread.start()
                shutdown_deadline = None
                while not completed.wait(0.1):
                    if poll_during_callback:
                        try:
                            self._parent._drain_events(deadline=time.monotonic() + 0.1)
                        except TimeoutError:
                            pass
                    if self._stopped.is_set() and shutdown_deadline is None:
                        shutdown_deadline = time.monotonic() + STREAM_SHUTDOWN_TIMEOUT_SECONDS
                    if shutdown_deadline is not None and time.monotonic() >= shutdown_deadline:
                        STREAM_CALLBACK_ERRORS.labels(self._exchange, self._group).inc()
                        self._settle(message, reject=True)
                        logging.getLogger(__name__).warning(
                            "stream callback did not stop within five seconds; "
                            "frame rejected without requeue"
                        )
                        break
                else:
                    self._callback_thread.join()
                    error = outcome.get("error")
                    if error is None:
                        self._settle(message)
                    else:
                        STREAM_CALLBACK_ERRORS.labels(self._exchange, self._group).inc()
                        self._settle(message, reject=True)
                        logging.getLogger(__name__).error(
                            "stream callback failed; frame rejected without requeue",
                            exc_info=(type(error), error, error.__traceback__),
                        )

                STREAM_PROCESSING.labels(self._exchange, self._group).observe(
                    time.monotonic() - begin
                )
                if not completed.is_set():
                    break
        except KeyboardInterrupt:
            self.stop()
        finally:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
