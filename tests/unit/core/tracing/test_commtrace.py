import json
import socket
from types import SimpleNamespace
from unittest.mock import MagicMock

import amqp
import pytest

from is_wire.core import Channel, CommTraceClient, Message, StreamSubscription, Subscription
from is_wire.core.wire.conversion import WireV1


@pytest.fixture
def udp(monkeypatch):
    transport = MagicMock()
    transport.sendto.side_effect = lambda payload, address: len(payload)
    factory = MagicMock(return_value=transport)
    resolver = MagicMock(return_value=[
        (socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP, "", ("127.0.0.1", 9999)),
    ])
    monkeypatch.setattr("is_wire.core.tracing.commtrace.socket.socket", factory)
    monkeypatch.setattr("is_wire.core.tracing.commtrace.socket.getaddrinfo", resolver)
    return SimpleNamespace(socket=transport, factory=factory, resolver=resolver)


def traced_message():
    message = Message(b"private-image-body")
    message.created_at = 1_700_000_000.125
    message.metadata = {
        "x-b3-flags": "0",
        "x-b3-parentspanid": "a" * 16,
        "x-b3-sampled": "1",
        "x-b3-spanid": "b" * 16,
        "x-b3-traceid": "c" * 16,
        "private-header": "private-value",
    }
    return message


def test_datagram_matches_reference_protocol_without_mutating_wire_message(udp):
    message = traced_message()
    properties = WireV1.to_amqp_properties(message)
    with CommTraceClient("collector", 9999) as client:
        assert client.send(message, received_at=1_700_000_000.25)
        payload, address = udp.socket.sendto.call_args.args
        assert address == ("127.0.0.1", 9999)
        assert json.loads(payload) == {
            "timestamp_send": "1700000000125000",
            "timestamp_rcvd": "1700000000250000",
            "x-b3-flags": "0",
            "x-b3-parentspanid": "a" * 16,
            "x-b3-sampled": "1",
            "x-b3-spanid": "b" * 16,
            "x-b3-traceid": "c" * 16,
            "spanname": "frame",
        }
        assert b"private" not in payload
        assert WireV1.to_amqp_properties(message) == properties
        assert message.body == b"private-image-body"
        assert client.send(message, received_at=1_700_000_001)
        udp.factory.assert_called_once_with(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        udp.resolver.assert_called_once_with(
            "collector", 9999, type=socket.SOCK_DGRAM, proto=socket.IPPROTO_UDP,
        )
        udp.socket.settimeout.assert_called_once_with(0.0)
    udp.socket.close.assert_called_once()


@pytest.mark.parametrize("width,sampled", [(16, "0"), (32, "1")])
def test_b3_width_sampling_and_optional_headers_are_preserved(udp, width, sampled):
    message = traced_message()
    message.metadata["x-b3-traceid"] = "C" * width
    message.metadata["x-b3-sampled"] = sampled
    del message.metadata["x-b3-parentspanid"]
    del message.metadata["x-b3-flags"]
    with CommTraceClient("collector", 9999) as client:
        assert client.send(message, received_at=1_700_000_001)
    report = json.loads(udp.socket.sendto.call_args.args[0])
    assert report["x-b3-traceid"] == "c" * width
    assert report["x-b3-sampled"] == sampled
    assert report["x-b3-parentspanid"] == "0" * 16
    assert report["x-b3-flags"] == "0"


def test_debug_flag_and_escaped_span_name(udp, monkeypatch):
    monkeypatch.setattr("is_wire.core.tracing.commtrace.now", lambda: 1_700_000_001.5)
    message = traced_message()
    message.metadata.update({"x-b3-sampled": "0", "x-b3-flags": "1"})
    name = 'recepção "câmera"\nframe'
    with CommTraceClient("collector", 9999, span_name="fallback") as client:
        assert client.send(message, span_name=name)
    report = json.loads(udp.socket.sendto.call_args.args[0])
    assert report["timestamp_rcvd"] == "1700000001500000"
    assert report["x-b3-flags"] == "1"
    assert report["x-b3-sampled"] == "1"
    assert report["spanname"] == name


@pytest.mark.parametrize("metadata", [
    {}, {"unrelated": "header"}, {"x-b3-traceid": "c" * 16},
    {"x-b3-traceid": "invalid", "x-b3-spanid": "b" * 16},
    {"x-b3-traceid": "0" * 16, "x-b3-spanid": "b" * 16},
])
def test_missing_or_invalid_trace_never_opens_a_socket(udp, metadata):
    message = Message()
    message.metadata = metadata
    with CommTraceClient("collector", 9999) as client:
        assert client.send(message) is False
    udp.resolver.assert_not_called()
    udp.factory.assert_not_called()


@pytest.mark.parametrize("name", ["created_at", "received_at"])
@pytest.mark.parametrize("value", [-1, float("nan"), float("inf"), 1e308, True, "invalid"])
def test_invalid_timestamps_fail_before_network_io(udp, name, value):
    message = traced_message()
    received_at = 1_700_000_001
    if name == "created_at":
        # Public Message setters reject strings; exercise a malformed external timestamp too.
        message._created_at = value
    else:
        received_at = value
    with CommTraceClient("collector", 9999) as client, pytest.raises((TypeError, ValueError)):
        client.send(message, received_at=received_at)
    udp.factory.assert_not_called()


def test_udp_failure_is_not_retried_and_logs_once_until_recovery(udp, caplog):
    with CommTraceClient("collector", 9999) as client:
        udp.socket.sendto.side_effect = OSError("private-network-error")
        assert client.send(traced_message()) is False
        assert client.send(traced_message()) is False
        assert udp.socket.sendto.call_count == 2
        assert len(caplog.records) == 1
        assert "private" not in caplog.text
        udp.socket.sendto.side_effect = lambda payload, address: len(payload)
        assert client.send(traced_message())
        udp.socket.sendto.side_effect = TimeoutError()
        assert client.send(traced_message()) is False
        assert len(caplog.records) == 2
    udp.factory.assert_called_once()


def test_dns_failure_is_best_effort_and_next_report_can_recover(udp):
    udp.resolver.side_effect = socket.gaierror("unavailable")
    with CommTraceClient("collector", 9999) as client:
        assert client.send(traced_message()) is False
        udp.factory.assert_not_called()
        udp.resolver.side_effect = None
        assert client.send(traced_message())


def test_partial_socket_setup_is_closed_before_returning_failure(udp):
    udp.socket.settimeout.side_effect = OSError()
    with CommTraceClient("collector", 9999) as client:
        assert client.send(traced_message()) is False
    udp.socket.close.assert_called_once()
    udp.socket.sendto.assert_not_called()


def test_ipv6_destination_uses_resolved_socket_family_and_address(udp):
    udp.resolver.return_value = [
        (socket.AF_INET6, socket.SOCK_DGRAM, socket.IPPROTO_UDP, "", ("::1", 9999, 0, 0)),
    ]
    with CommTraceClient("::1", 9999) as client:
        assert client.send(traced_message())
    udp.factory.assert_called_once_with(socket.AF_INET6, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    assert udp.socket.sendto.call_args.args[1] == ("::1", 9999, 0, 0)


def test_close_is_idempotent_and_a_closed_client_cannot_reopen(udp):
    client = CommTraceClient("collector", 9999)
    assert client.send(traced_message())
    client.close()
    client.close()
    assert client.send(traced_message()) is False
    udp.factory.assert_called_once()
    udp.socket.close.assert_called_once()
    assert udp.socket.sendto.call_count == 1


@pytest.mark.parametrize("options", [
    {"host": ""}, {"port": 0}, {"port": 65536}, {"port": True},
    {"timeout": -1}, {"timeout": float("inf")}, {"span_name": " "},
])
def test_invalid_configuration_does_not_allocate_resources(udp, options):
    with pytest.raises(ValueError):
        CommTraceClient(**({"host": "collector", "port": 9999} | options))
    udp.resolver.assert_not_called()
    udp.factory.assert_not_called()


def mock_channel(monkeypatch, **kwargs):
    connection = MagicMock()
    connection.channel.side_effect = lambda: MagicMock()
    monkeypatch.setattr("is_wire.core.channel.amqp.Connection", lambda **kwargs: connection)
    return Channel(**kwargs)


def enqueue(subscription):
    message = traced_message()
    raw = amqp.Message(message.body, channel=subscription._channel,
                       **WireV1.to_amqp_properties(message))
    raw.delivery_info = {
        "routing_key": "CameraGateway.0.Frame",
        "consumer_tag": subscription.id,
        "delivery_tag": 7,
    }
    subscription._on_message(raw)


@pytest.mark.parametrize("streaming", [False, True])
def test_channel_reports_receipts_only_when_explicitly_enabled(udp, monkeypatch, streaming):
    monkeypatch.setattr("is_wire.core.channel.now", lambda: 1_700_000_001.5)
    with CommTraceClient("collector", 9999) as client:
        with mock_channel(monkeypatch, commtrace=client) as channel:
            subscription = (
                StreamSubscription(channel, "frames") if streaming
                else Subscription(channel, auto_ack=False, prefetch=1)
            )
            enqueue(subscription)
            message = subscription.consume(0) if streaming else channel.consume(0)
            assert message.body == b"private-image-body"
            assert message.ack()
            subscription._channel.basic_ack.assert_called_once_with(7)
        # A Channel never closes the caller's client, which may serve other channels.
        udp.socket.close.assert_not_called()
    report = json.loads(udp.socket.sendto.call_args.args[0])
    assert report["timestamp_rcvd"] == "1700000001500000"
    assert report["timestamp_send"] == "1700000000125000"
    assert udp.socket.sendto.call_count == 1


def test_default_channel_performs_no_commtrace_io(udp, monkeypatch):
    with mock_channel(monkeypatch) as channel:
        subscription = Subscription(channel)
        enqueue(subscription)
        assert channel.consume(0).body == b"private-image-body"
    udp.resolver.assert_not_called()
    udp.factory.assert_not_called()


def test_commtrace_network_failure_does_not_interrupt_amqp_consumption(udp, monkeypatch):
    udp.socket.sendto.side_effect = OSError()
    with CommTraceClient("collector", 9999) as client:
        with mock_channel(monkeypatch, commtrace=client) as channel:
            subscription = Subscription(channel, auto_ack=False)
            enqueue(subscription)
            message = channel.consume(0)
            assert message.body == b"private-image-body"
            assert message.ack()
    assert udp.socket.sendto.call_count == 1
