"""Fault injection without a broker: ownership, deadlines and uncertain delivery."""

import ssl
import threading
from importlib.metadata import version
from unittest.mock import MagicMock

import amqp
import pytest
from google.protobuf.struct_pb2 import Struct

from is_wire.core import Channel, Message, StreamSubscription, Subscription
from is_wire.core.tracing.propagation import TextFormatPropagator, TracingContext
from is_wire.core.tracing.tracer import Tracer
from is_wire.core.wire.conversion import WireV1


@pytest.fixture
def channel(monkeypatch):
    connection = MagicMock()
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: connection)
    return Channel(reconnect=True)


class Clock:
    time = 0.0

    def monotonic(self):
        return self.time

    def wait(self, duration):
        self.time += duration
        return False


def test_reconnect_obeys_consume_deadline(channel, monkeypatch):
    clock = Clock()
    monkeypatch.setattr("is_wire.core.channel.time.monotonic", clock.monotonic)
    monkeypatch.setattr("is_wire.core.channel.random.uniform", lambda low, high: high)
    channel._close_event.wait = clock.wait
    channel.connection.drain_events.side_effect = ConnectionResetError()
    broken = MagicMock()
    broken.connect.side_effect = OSError("offline")
    factory = MagicMock(return_value=broken)
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", factory)

    with pytest.raises(TimeoutError):
        channel.consume(timeout=0.25)

    assert clock.time == pytest.approx(0.25)
    assert factory.call_count == 1
    assert factory.call_args.kwargs["connect_timeout"] == 0.25
    assert channel.connection is None
    broken.collect.assert_called_once()


def test_close_interrupts_backoff(channel, monkeypatch):
    broken = MagicMock()
    broken.connect.side_effect = OSError("offline")
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: broken)
    channel._close_event.wait = lambda duration: (channel.close() or True)
    with pytest.raises(ConnectionError, match="closed while reconnecting"):
        channel._reconnect()
    broken.collect.assert_called_once()
    channel.close()  # Idempotent after failed reconnect.


def test_stop_interrupts_reconnect(channel, monkeypatch):
    stopped = threading.Event()
    broken = MagicMock()
    broken.connect.side_effect = OSError("offline")
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: broken)
    channel._close_event.wait = lambda duration: stopped.set()
    with pytest.raises(TimeoutError):
        channel._reconnect(stop_event=stopped)
    assert channel.connection is None


def test_partial_restore_is_collected_and_can_be_retried(channel, monkeypatch):
    subscription = Subscription(channel)
    subscription.subscribe("Camera.*.Frame")
    old_connection = channel.connection
    new_connection = MagicMock()
    new_connection.channel.return_value.basic_consume.side_effect = RuntimeError("restore failed")
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: new_connection)
    channel._collect_connection()
    with pytest.raises(RuntimeError, match="restore failed"):
        channel._connect(restore=True)
    assert channel.connection is None
    assert channel._channel is None
    assert not channel._ready_subscriptions
    old_connection.collect.assert_called_once()
    new_connection.collect.assert_called_once()
    new_connection.channel.return_value.basic_consume.side_effect = None
    channel._connect(restore=True)
    assert subscription._channel is channel._channel
    assert subscription.id in channel._subscriptions_by_id
    assert subscription.topics == {"Camera.*.Frame"}


@pytest.mark.parametrize("error", [amqp.exceptions.IrrecoverableConnectionError(),
                                  ssl.SSLCertVerificationError("invalid certificate")])
def test_permanent_connect_errors_are_not_retried(channel, monkeypatch, error):
    connection = MagicMock()
    connection.connect.side_effect = error
    factory = MagicMock(return_value=connection)
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", factory)
    with pytest.raises(type(error)):
        channel._reconnect()
    assert factory.call_count == 1
    connection.collect.assert_called_once()


def test_consume_services_heartbeats_across_idle_polls(channel, monkeypatch):
    clock = Clock()
    monkeypatch.setattr("is_wire.core.channel.time.monotonic", clock.monotonic)
    def drain(timeout):
        clock.time += timeout
        raise TimeoutError()
    channel.connection.drain_events.side_effect = drain
    with pytest.raises(TimeoutError):
        channel.consume(timeout=2.5)
    assert channel.connection.heartbeat_tick.call_count == 3
    assert clock.time == 2.5


def test_publish_failure_is_never_replayed(channel):
    original = channel._channel
    connection = channel.connection
    original.basic_publish.side_effect = ConnectionResetError()
    with pytest.raises(ConnectionResetError):
        channel.publish(Message(b"uncertain"), topic="Event")
    assert original.basic_publish.call_count == 1
    connection.connect.assert_called_once()


def test_subscription_close_cancels_unregisters_and_requeues_buffered_messages(channel):
    subscription = Subscription(channel, name="service", auto_ack=False, prefetch=1)
    delivery = MagicMock(delivery_info={"delivery_tag": 9})
    subscription._enqueue(delivery)
    subscription.subscribe("Event")
    subscription.subscribe("Event")
    assert channel._channel.queue_bind.call_count == 2  # implicit name plus explicit topic
    with pytest.raises(KeyError):
        subscription.unsubscribe("missing")
    channel._channel.queue_unbind.assert_not_called()
    subscription.close()
    subscription.close()
    channel._channel.basic_cancel.assert_called_once_with(subscription.id)
    channel._channel.basic_reject.assert_called_once_with(9, requeue=True)
    channel._channel.queue_delete.assert_not_called()
    assert not channel.subscriptions
    assert not channel._subscriptions_by_id
    assert not channel._ready_subscriptions
    with pytest.raises(RuntimeError, match="closed"):
        subscription.subscribe("Event")


def test_cancel_failure_drops_ghost_consumer_connection(channel):
    subscription = Subscription(channel)
    channel._channel.basic_cancel.side_effect = ConnectionResetError()
    connection = channel.connection
    subscription.close()
    connection.collect.assert_called_once()
    assert channel.connection is None
    assert not channel.subscriptions


def test_stream_close_releases_owned_channel_without_deleting_shared_queue(channel):
    stream = StreamSubscription(channel, "group")
    owned = stream._channel
    stream.close()
    owned.basic_cancel.assert_called_once_with(stream.id)
    owned.close.assert_called_once()
    owned.queue_delete.assert_not_called()
    assert not channel.subscriptions


def test_stale_stream_settlement_never_uses_restored_channel(channel):
    stream = StreamSubscription(channel, "group")
    old = MagicMock()
    message = Message()
    message._set_delivery(old, 1, True)
    stream._settle(message)
    old.basic_ack.assert_not_called()
    stream._channel.basic_ack.assert_not_called()


def test_failed_ack_remains_unsettled():
    old = MagicMock()
    old.basic_ack.side_effect = ConnectionResetError()
    message = Message()
    message._set_delivery(old, 1, True)
    with pytest.raises(ConnectionResetError):
        message.ack()
    assert message.acknowledgeable


def test_run_cannot_accumulate_abandoned_callback_threads(channel, monkeypatch):
    from is_wire.core import subscription as module
    monkeypatch.setattr(module, "STREAM_SHUTDOWN_TIMEOUT_SECONDS", 0.01)
    stream = StreamSubscription(channel, "blocked")
    message = Message(b"frame")
    message._set_delivery(stream._channel, 5, True)
    stream.consume = MagicMock(return_value=message)
    channel._drain_events = MagicMock()
    release = threading.Event()
    def callback(message):
        stream.stop()
        release.wait(2.0)
    try:
        stream.run(callback)
        assert not message.acknowledgeable
        with pytest.raises(RuntimeError, match="still running"):
            stream.run(callback)
    finally:
        release.set()
        stream._callback_thread.join(1.0)


def test_closed_channel_rejects_operations(channel):
    channel.close()
    with pytest.raises(ConnectionError):
        channel.consume(0)
    with pytest.raises(ConnectionError):
        channel.publish(Message(), topic="Event")


@pytest.mark.parametrize("options", [{"server_hostname": None},
                                     {"server_hostname": "other.example"},
                                     {"server_side": True}])
def test_tls_hostname_verification_cannot_be_overridden(channel, options):
    channel._uri = "amqps://rabbit.example"
    channel._ssl_options = options
    with pytest.raises(ValueError):
        channel._connection_parameters()


def test_ipv6_and_explicit_empty_password_are_preserved(channel):
    channel._uri = "amqp://user:@[::1]:5672/%2F"
    parameters = channel._connection_parameters()
    assert parameters["host"] == "[::1]:5672"
    assert parameters["password"] == ""
    channel._uri = "amqp://localhost:0"
    with pytest.raises(ValueError):
        channel._connection_parameters()


def test_json_unicode_and_legacy_ascii_bytes():
    message = Message({"text": "ação 日本語 🦀"})
    assert message.unpack() == {"text": "ação 日本語 🦀"}
    legacy = Message({"camera": "front"})
    assert legacy.body == b'{\n"camera": "front"\n}'
    raw = '{"text":"ação 日本語 🦀"}'
    delivery = amqp.Message(raw, content_type="application/json", content_encoding="utf-8")
    delivery.delivery_info = {"routing_key": "Event", "consumer_tag": "consumer"}
    decoded = WireV1.from_amqp_message(delivery)
    assert decoded.body == raw.encode("utf-8")
    assert decoded.unpack()["text"] == "ação 日本語 🦀"


def test_optional_amqp_properties_and_basic_get_delivery_info():
    delivery = amqp.Message(b"", content_type=None, application_headers=None, correlation_id=None)
    delivery.delivery_info = {"routing_key": "Event"}
    message = WireV1.from_amqp_message(delivery)
    assert message.body == b""
    assert message.subscription_id is None
    assert message.metadata == {}


@pytest.mark.parametrize("value", [-1, 2**64])
def test_correlation_ids_must_fit_wire_uint64(value):
    message = Message()
    message.correlation_id = value
    with pytest.raises(ValueError, match="uint64"):
        WireV1.to_amqp_properties(message)


@pytest.mark.parametrize("schema", [Struct(), str, object, None])
def test_invalid_schema_fails_with_specific_type_error(schema):
    with pytest.raises(TypeError, match="schema"):
        Message(b"").unpack(schema)


@pytest.mark.parametrize("trace_id,span_id", [("0" * 16, "a" * 16),
                                            ("no-hex" * 4, "a" * 16),
                                            ("a" * 33, "b" * 16),
                                            ("a" * 32, "0" * 16)])
def test_invalid_b3_context_is_ignored(trace_id, span_id):
    assert TextFormatPropagator.from_carrier({"x-b3-traceid": trace_id,
                                            "x-b3-spanid": span_id}) is None


def test_local_tracing_preserves_parent_sampling_without_sdk(monkeypatch):
    monkeypatch.setattr("is_wire.core.tracing.tracer.TracerProvider", None)
    parent = TracingContext("a" * 16, "b" * 16, sampled=False)
    with Tracer(span_context=parent).span() as span:
        carrier = TextFormatPropagator.to_carrier(span, {})
    assert carrier["x-b3-sampled"] == "0"


def test_instrumentation_version_comes_from_distribution():
    provider = MagicMock()
    Tracer(provider=provider)
    provider.get_tracer.assert_called_once_with("is-wire-sea", version("is-wire-sea"))


def test_short_consume_deadlines_do_not_reset_reconnect_backoff(channel, monkeypatch):
    clock = Clock()
    monkeypatch.setattr("is_wire.core.channel.time.monotonic", clock.monotonic)
    monkeypatch.setattr("is_wire.core.channel.random.uniform", lambda low, high: high)
    channel._close_event.wait = clock.wait
    channel.connection.drain_events.side_effect = ConnectionResetError()
    broken = MagicMock()
    broken.connect.side_effect = OSError("offline")
    factory = MagicMock(return_value=broken)
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", factory)
    for _ in range(3):
        with pytest.raises(TimeoutError):
            channel.consume(timeout=0.25)
    assert clock.time == pytest.approx(0.75)
    assert factory.call_count == 1
    assert channel._reconnect_delay == 2.0


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
def test_non_finite_deadlines_and_expirations_are_rejected(channel, value):
    with pytest.raises(ValueError):
        channel.consume(value)
    with pytest.raises(ValueError):
        channel.publish_stream(Message(), "Event", expiration=value)
    with pytest.raises(ValueError):
        Message().timeout = value


@pytest.mark.parametrize("value", [-1, float("nan"), float("inf"), 2**64])
def test_timestamps_are_validated_before_amqp_uint64_serialization(value):
    message = Message()
    message.created_at = value
    with pytest.raises(ValueError, match="timestamp"):
        WireV1.to_amqp_properties(message)


def test_close_bounds_protocol_wait_and_collects_after_timeout(channel):
    connection = channel.connection
    connection.close.side_effect = TimeoutError()
    channel.close(timeout=0.5)
    connection.transport.having_timeout.assert_called_once_with(0.5)
    connection.collect.assert_called_once()
    assert channel.connection is None
    channel.close()
    connection.close.assert_called_once()


def test_opt_in_polling_keeps_io_on_run_thread_during_slow_callback(channel):
    stream = StreamSubscription(channel, "heartbeat")
    message = Message(b"frame")
    message._set_delivery(stream._channel, 1, True)
    stream.consume = MagicMock(return_value=message)
    release = threading.Event()
    owner = threading.get_ident()
    polled_by = []
    def poll(**kwargs):
        polled_by.append(threading.get_ident())
        release.set()
    channel._drain_events = poll
    def callback(message):
        assert release.wait(1)
        stream.stop()
    stream.run(callback, poll_during_callback=True)
    assert polled_by == [owner]
    stream._channel.basic_ack.assert_called_once_with(1)
    assert not stream._callback_thread.is_alive()


def test_empty_optional_amqp_string_properties_do_not_invent_correlation_ids():
    delivery = amqp.Message(b"", content_type="", correlation_id="", reply_to="")
    delivery.delivery_info = {"routing_key": "Event", "consumer_tag": "consumer"}
    message = WireV1.from_amqp_message(delivery)
    assert message.content_type is None
    assert message.correlation_id is None
    assert message.reply_to is None
