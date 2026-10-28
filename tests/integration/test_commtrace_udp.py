"""A local UDP collector verifies the datagram independently of RabbitMQ."""

import json
import socket

import pytest

from is_wire.core import CommTraceClient, Message
from is_wire.core.tracing.propagation import TracingContext

pytestmark = pytest.mark.integration


def test_commtrace_report_reaches_a_real_udp_collector():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as collector:
        collector.bind(("127.0.0.1", 0))
        collector.settimeout(2)
        with CommTraceClient(*collector.getsockname()) as client:
            message = Message(b"image-body-not-for-collector")
            message.created_at = 1_700_000_000.125
            message.inject_tracing(TracingContext("a" * 32, "b" * 16, sampled=False))
            assert client.send(message, received_at=1_700_000_000.25)
            payload, _ = collector.recvfrom(2048)

    report = json.loads(payload)
    assert report == {
        "timestamp_send": "1700000000125000",
        "timestamp_rcvd": "1700000000250000",
        "x-b3-flags": "0",
        "x-b3-parentspanid": "0" * 16,
        "x-b3-sampled": "0",
        "x-b3-spanid": "b" * 16,
        "x-b3-traceid": "a" * 32,
        "spanname": "frame",
    }
