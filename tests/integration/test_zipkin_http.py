"""Exercise the real Zipkin exporter and batch worker against a local collector."""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import pytest

from is_wire.core import Message, ZipkinTracing
from is_wire.core.tracing.propagation import TracingContext

pytestmark = pytest.mark.integration
pytest.importorskip("opentelemetry.exporter.zipkin.json")


def test_batch_exporter_posts_zipkin_v2_and_preserves_b3_parent():
    received = []

    class Collector(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append((self.path, json.loads(self.rfile.read(
                int(self.headers["Content-Length"])
            ))))
            self.send_response(202)
            self.end_headers()

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Collector) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            with ZipkinTracing(
                "local-export-test", f"http://127.0.0.1:{server.server_port}", sample_ratio=1.0,
            ) as tracing:
                parent = TracingContext("a" * 16, "b" * 16)
                with tracing.tracer(span_context=parent).span("frame") as span:
                    message = Message()
                    message.inject_tracing(span)
                assert tracing.force_flush(timeout_millis=5000)
        finally:
            server.shutdown()
            worker.join(timeout=2)

    path, spans = received[0]
    assert path == "/api/v2/spans"
    assert len(spans) == 1
    exported = spans[0]
    assert exported["localEndpoint"]["serviceName"] == "local-export-test"
    assert int(exported["traceId"], 16) == int(parent.trace_id, 16)
    assert exported["parentId"] == parent.span_id
    assert exported["id"] == message.extract_tracing().span_id
    assert exported["name"] == "frame"
