import pytest

from is_wire.core import Tracer
from is_wire.core.tracing.propagation import TracingContext

trace_export = pytest.importorskip("opentelemetry.sdk.trace.export")


def test_otel_exporter_receives_a_completed_span():
    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    exporter = exporter_module.InMemorySpanExporter()
    tracer = Tracer(exporter=exporter)

    with tracer.span("camera.receive") as span:
        span.set_attribute("camera", "front")
    tracer.shutdown()

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    assert spans[0].name == "camera.receive"
    assert spans[0].attributes["camera"] == "front"


def test_otel_accepts_a_64_bit_b3_parent_trace_id():
    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    exporter = exporter_module.InMemorySpanExporter()
    parent = TracingContext(
        trace_id="f047c6f208eb36ab",
        span_id="ef81a2f9c261473d",
    )
    tracer = Tracer(exporter=exporter, span_context=parent)

    with tracer.span("rpc"):
        pass
    tracer.shutdown()

    exported = exporter.get_finished_spans()[0]
    assert exported.context.trace_id == int(parent.trace_id, 16)


def test_exporter_and_shared_provider_are_mutually_exclusive():
    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    provider_module = pytest.importorskip("opentelemetry.sdk.trace")

    with pytest.raises(ValueError, match="mutually exclusive"):
        Tracer(
            exporter=exporter_module.InMemorySpanExporter(),
            provider=provider_module.TracerProvider(),
        )


def test_nested_spans_use_active_parent_instead_of_repeating_remote_parent():
    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    exporter = exporter_module.InMemorySpanExporter()
    parent = TracingContext("a" * 16, "b" * 16)
    tracer = Tracer(exporter=exporter, span_context=parent)
    with tracer.span("outer") as outer, tracer.span("inner") as inner:
        assert inner.get_span_context().trace_id == outer.get_span_context().trace_id
    tracer.shutdown()
    inner_span, outer_span = exporter.get_finished_spans()
    assert outer_span.parent.span_id == int(parent.span_id, 16)
    assert inner_span.parent.span_id == outer_span.context.span_id


def test_span_records_an_exception_once_and_restores_context():
    from opentelemetry import trace

    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    exporter = exporter_module.InMemorySpanExporter()
    tracer = Tracer(exporter=exporter)
    previous = trace.get_current_span().get_span_context()
    with pytest.raises(ValueError), tracer.span("failed"):
        raise ValueError("failed work")
    tracer.shutdown()

    assert trace.get_current_span().get_span_context() == previous
    exported, = exporter.get_finished_spans()
    assert exported.status.status_code == trace.StatusCode.ERROR
    assert len(exported.events) == 1


def test_rpc_interceptor_reuses_provider_across_calls(monkeypatch):
    from unittest.mock import Mock

    from is_wire.core import Message, Status, StatusCode
    from is_wire.core.tracing import tracer as module
    from is_wire.rpc import TracingInterceptor
    from is_wire.rpc.context import Context

    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    factory = Mock(wraps=module.TracerProvider)
    monkeypatch.setattr(module, "TracerProvider", factory)
    exporter = exporter_module.InMemorySpanExporter()
    interceptor = TracingInterceptor(exporter=exporter)
    tracers = []
    try:
        for index in range(10):
            request = Message()
            request.topic = "Service.Echo"
            request.inject_tracing(TracingContext(f"{index + 1:032x}", "b" * 16))
            reply = request.create_reply()
            reply.status = Status(StatusCode.OK)
            context = Context(request, reply)
            interceptor.before_call(context)
            tracers.append(context.addons["tracer"])
            interceptor.after_call(context)
        assert len(exporter.get_finished_spans()) == 10
        assert factory.call_count == 1
        for index, span in enumerate(exporter.get_finished_spans()):
            assert span.context.trace_id == index + 1
            assert span.parent.span_id == int("b" * 16, 16)
    finally:
        # Also clean up providers when running this regression against old code.
        for tracer in tracers:
            tracer.shutdown()
        interceptor.shutdown()


def test_rpc_tracing_failure_restores_ambient_context():
    from unittest.mock import Mock

    from opentelemetry import trace

    from is_wire.core import Message, Status, StatusCode
    from is_wire.rpc import TracingInterceptor
    from is_wire.rpc.context import Context

    exporter_module = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    exporter = exporter_module.InMemorySpanExporter()
    interceptor = TracingInterceptor(exporter=exporter)
    request = Message()
    request.topic = "Service.Echo"
    reply = request.create_reply()
    reply.status = Status(StatusCode.OK)
    reply.inject_tracing = Mock(side_effect=ValueError("injection failed"))
    context = Context(request, reply)
    initial = trace.get_current_span().get_span_context()
    interceptor.before_call(context)
    try:
        with pytest.raises(ValueError, match="injection failed"):
            interceptor.after_call(context)
        assert trace.get_current_span().get_span_context() == initial
        assert len(exporter.get_finished_spans()) == 1
    finally:
        context.addons["tracer"].end_span()
        context.addons["tracer"].shutdown()
        interceptor.shutdown()
