from __future__ import annotations

import logging
import math
import random
import ssl
import time
import warnings
from collections import deque
from contextlib import nullcontext
from threading import Event
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlparse

import amqp

from .metrics import (
    MESSAGES_PUBLISHED,
    MESSAGES_RECEIVED,
    PUBLISHED_BYTES,
    RECEIVED_BYTES,
    RECONNECTIONS,
)
from .tracing.commtrace import CommTraceClient
from .utils import now
from .wire.conversion import InvalidMessageError, WireV1

if TYPE_CHECKING:
    from .message import Message

STREAM_EXPIRATION_SECONDS = 2.0
LARGE_STREAM_PAYLOAD = 16 * 1024 * 1024


class Channel:
    """Synchronous AMQP transport owned by one I/O thread.

    Publishing is never replayed. Consume deadlines budget reconnect attempts
    and backoff; DNS and repeated broker handshake frames can exceed that budget.
    """
    def __init__(
        self,
        uri="amqp://guest:guest@localhost:5672",
        exchange="is",
        *,
        heartbeat=30,
        connect_timeout=5.0,
        read_timeout=None,
        write_timeout=None,
        ssl_options=None,
        reconnect=True,
        commtrace: CommTraceClient | None = None,
    ):
        if commtrace is not None and not isinstance(commtrace, CommTraceClient):
            raise TypeError("commtrace must be a CommTraceClient or None")
        self._commtrace = commtrace
        self._uri = uri
        self._exchange = exchange
        self._heartbeat = heartbeat
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._write_timeout = write_timeout
        self._ssl_options = ssl_options
        self._reconnect_enabled = reconnect
        self._closed = False
        self._close_event = Event()
        self._reconnect_delay = 1.0
        self._reconnect_after = 0.0
        self._ready_subscriptions = deque()
        self._subscriptions_by_id = {}
        self.subscriptions = []
        self.connection = None
        self._channel = None
        self._connect(restore=False)

    def _connection_parameters(self):
        url = urlparse(self._uri)
        if url.scheme not in {"amqp", "amqps"}:
            raise ValueError("RabbitMQ URI must use the amqp or amqps scheme")

        hostname = url.hostname or "localhost"
        port = url.port if url.port is not None else (5671 if url.scheme == "amqps" else 5672)
        if not 0 < port <= 65535:
            raise ValueError("RabbitMQ port must be between 1 and 65535")
        ssl_config = False
        if url.scheme == "amqps":
            ssl_config = {
                "cert_reqs": ssl.CERT_REQUIRED,
                "server_hostname": hostname,
            }
            if self._ssl_options:
                if self._ssl_options.get("cert_reqs", ssl.CERT_REQUIRED) != ssl.CERT_REQUIRED:
                    raise ValueError("amqps requires certificate validation")
                if self._ssl_options.get("server_hostname", hostname) != hostname:
                    raise ValueError("amqps must verify the URI hostname")
                if self._ssl_options.get("server_side", False):
                    raise ValueError("amqps requires a client TLS connection")
                ssl_config.update(self._ssl_options)

        return {
            "host": f"[{hostname}]:{port}" if ":" in hostname else f"{hostname}:{port}",
            "userid": unquote("guest" if url.username is None else url.username),
            "password": unquote("guest" if url.password is None else url.password),
            "virtual_host": "/" if not url.path or url.path == "/" else unquote(url.path[1:]),
            "connect_timeout": self._connect_timeout,
            "read_timeout": self._read_timeout,
            "write_timeout": self._write_timeout,
            "heartbeat": self._heartbeat,
            "ssl": ssl_config,
        }

    def _collect_connection(self):
        connection, self.connection = self.connection, None
        self._channel = None
        self._ready_subscriptions.clear()
        # Buffered delivery tags belong to the discarded connection, too.
        # In particular, a stream may consume its local buffer before polling
        # and reconnecting. Never hand out those stale deliveries.
        for subscription in self.subscriptions:
            subscription._clear_deliveries()
        if connection is not None:
            try:
                # No protocol round trip on a broken transport.
                connection.collect()
            except Exception:
                logging.getLogger(__name__).debug("RabbitMQ cleanup failed", exc_info=True)

    def _connect(self, *, restore, deadline=None):
        parameters = self._connection_parameters()
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError()
            configured = parameters["connect_timeout"]
            parameters["connect_timeout"] = (
                remaining if configured is None else min(configured, remaining)
            )
        self.connection = amqp.Connection(**parameters)
        try:
            self.connection.connect()
            if self._closed:
                raise ConnectionError("RabbitMQ connection was closed while connecting")
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise TimeoutError()
            context = (
                nullcontext() if remaining is None
                else self.connection.transport.having_timeout(remaining)
            )
            with context:
                self._channel = self.connection.channel()
                self._channel.auto_decode = False
                self._channel.exchange_declare(
                    exchange=self._exchange,
                    type="topic",
                    durable=False,
                    auto_delete=False,
                )
                if restore:
                    self._ready_subscriptions.clear()
                    for subscription in tuple(self.subscriptions):
                        subscription._restore(self._channel)
            self.connection.connect_timeout = self._connect_timeout
        except BaseException:
            self._collect_connection()
            raise

    def _reconnect(self, *, deadline=None, stop_event=None):
        if self._closed or not self._reconnect_enabled:
            raise ConnectionError("RabbitMQ connection is closed")

        while not self._closed:
            if stop_event is not None and stop_event.is_set():
                raise TimeoutError()
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError()
            while time.monotonic() < self._reconnect_after:
                if self._closed:
                    raise ConnectionError("RabbitMQ connection was closed while reconnecting")
                if stop_event is not None and stop_event.is_set():
                    raise TimeoutError()
                remaining = self._reconnect_after - time.monotonic()
                if deadline is not None:
                    remaining = min(remaining, deadline - time.monotonic())
                    if remaining <= 0:
                        raise TimeoutError()
                self._close_event.wait(min(0.1, remaining))
            if self._closed:
                break
            RECONNECTIONS.labels(self._exchange).inc()
            self._collect_connection()
            try:
                self._connect(restore=True, deadline=deadline)
                self._reconnect_delay = 1.0
                self._reconnect_after = 0.0
                return
            except ssl.SSLCertVerificationError:
                raise
            except (amqp.exceptions.RecoverableConnectionError, OSError):
                wait = random.uniform(self._reconnect_delay / 2, self._reconnect_delay)
                self._reconnect_after = time.monotonic() + wait
                self._reconnect_delay = min(self._reconnect_delay * 2, 30.0)
                logging.getLogger(__name__).warning(
                    "RabbitMQ reconnect failed; retrying in %.1fs", wait
                )
                # Persist backoff across timed consume() calls so run() loops
                # cannot reset the retry rate during a prolonged outage.

        raise ConnectionError("RabbitMQ connection was closed while reconnecting")

    def _drain_events(self, *, deadline=None, stop_event=None):
        if self._closed:
            raise ConnectionError("RabbitMQ connection is closed")
        if self.connection is None:
            self._reconnect(deadline=deadline, stop_event=stop_event)
        remaining = 1.0 if deadline is None else max(0.0, deadline - time.monotonic())
        try:
            self.connection.heartbeat_tick()
            self.connection.drain_events(min(1.0, remaining))
        except TimeoutError:
            if deadline is not None and time.monotonic() >= deadline:
                raise
        except (amqp.exceptions.RecoverableConnectionError, OSError):
            self._collect_connection()
            self._reconnect(deadline=deadline, stop_event=stop_event)

    def _register_subscription(self, subscription):
        self.subscriptions.append(subscription)
        self._subscriptions_by_id[subscription.id] = subscription

    def _unregister_subscription(self, subscription):
        self._subscriptions_by_id.pop(subscription.id, None)
        self.subscriptions.remove(subscription)
        self._ready_subscriptions = deque(
            identifier for identifier in self._ready_subscriptions
            if identifier != subscription.id
        )

    def _delivery_ready(self, subscription):
        self._ready_subscriptions.append(subscription.id)

    def _convert_delivery(self, delivery, subscription, *, profile="standard"):
        received_at = now() if self._commtrace is not None else None
        acknowledgeable = not subscription.auto_ack
        try:
            message = WireV1.from_amqp_message(delivery, acknowledgeable=acknowledgeable)
        except InvalidMessageError as error:
            subscription._discard_invalid_delivery(delivery)
            # Exception messages and tracebacks may include bodies or headers.
            logging.getLogger(__name__).warning(
                "Ignoring malformed IS wire AMQP envelope (%s)", type(error.__cause__).__name__
            )
            return None
        MESSAGES_RECEIVED.labels(self._exchange, message.topic, profile).inc()
        RECEIVED_BYTES.labels(self._exchange, message.topic, profile).inc(len(message.body))
        if self._commtrace is not None:
            self._commtrace.send(message, received_at=received_at)
        return message

    def publish(self, message: Message, topic: str | None = None) -> None:
        """Publica uma mensagem sem repeti-la após uma falha incerta."""
        if self._closed or self._channel is None:
            raise ConnectionError("RabbitMQ connection is closed or unavailable")
        routing_key = message.topic if topic is None else topic
        if not routing_key:
            raise RuntimeError("Trying to publish message without topic")

        amqp_message = amqp.Message(
            body=message.body,
            channel=self._channel,
            **WireV1.to_amqp_properties(message),
        )
        try:
            self._channel.basic_publish(
                amqp_message,
                exchange=self._exchange,
                routing_key=routing_key,
                immediate=False,
                mandatory=False,
            )
        except (amqp.exceptions.RecoverableConnectionError, OSError):
            self._collect_connection()
            raise
        MESSAGES_PUBLISHED.labels(self._exchange, routing_key, "standard").inc()
        PUBLISHED_BYTES.labels(self._exchange, routing_key, "standard").inc(len(message.body))

    def publish_stream(
        self, message: Message, topic: str | None = None,
        *, expiration: float = STREAM_EXPIRATION_SECONDS,
    ) -> None:
        """Publica um payload não persistente e de curta duração para tempo real."""
        if self._closed or self._channel is None:
            raise ConnectionError("RabbitMQ connection is closed or unavailable")
        routing_key = message.topic if topic is None else topic
        if not routing_key:
            raise RuntimeError("Trying to publish stream message without topic")
        if not math.isfinite(expiration) or expiration <= 0:
            raise ValueError("stream expiration must be finite and greater than zero")
        if len(message.body) > LARGE_STREAM_PAYLOAD:
            warnings.warn(
                f"stream payload is larger than 16 MiB ({len(message.body)} bytes)",
                RuntimeWarning,
                stacklevel=2,
            )

        amqp_message = amqp.Message(
            body=message.body,
            channel=self._channel,
            **WireV1.to_amqp_properties(
                message,
                expiration=expiration,
                delivery_mode=1,
            ),
        )
        try:
            self._channel.basic_publish(
                amqp_message,
                exchange=self._exchange,
                routing_key=routing_key,
                immediate=False,
                mandatory=False,
            )
        except (amqp.exceptions.RecoverableConnectionError, OSError):
            self._collect_connection()
            raise
        MESSAGES_PUBLISHED.labels(self._exchange, routing_key, "stream").inc()
        PUBLISHED_BYTES.labels(self._exchange, routing_key, "stream").inc(len(message.body))

    def consume(self, timeout: float | None = None) -> Message:
        """Bloqueia até que uma entrega de assinatura legada esteja disponível."""
        if self._closed:
            raise ConnectionError("RabbitMQ connection is closed")
        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("timeout must be finite and greater than or equal to zero")

        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            while not self._ready_subscriptions:
                self._drain_events(deadline=deadline)
                if (
                    deadline is not None
                    and time.monotonic() >= deadline
                    and not self._ready_subscriptions
                ):
                    raise TimeoutError()
            subscription_id = self._ready_subscriptions.popleft()
            subscription = self._subscriptions_by_id[subscription_id]
            message = self._convert_delivery(subscription._deliveries.popleft(), subscription)
            if message is not None:
                return message
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError()

    def close(self, *, timeout: float = 5.0) -> None:
        if self._closed:
            return
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("close timeout must be finite and non-negative")
        self._closed = True
        self._close_event.set()
        if self.connection is not None:
            try:
                if self.connection.connected:
                    with self.connection.transport.having_timeout(timeout):
                        self.connection.close()
            except (amqp.exceptions.ConnectionError, OSError):
                pass
            finally:
                self._collect_connection()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False
