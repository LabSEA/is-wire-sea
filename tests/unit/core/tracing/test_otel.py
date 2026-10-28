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
