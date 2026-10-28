import pytest
from opentelemetry import trace

from is_wire.core import Message, Tracer
from is_wire.core.tracing.propagation import TracingContext


@pytest.fixture(autouse=True)
def without_sdk(monkeypatch):
    monkeypatch.setattr("is_wire.core.tracing.tracer.TracerProvider", None)


def test_nested_local_spans_share_trace_and_restore_ambient_context():
    initial = trace.get_current_span().get_span_context()
    tracer = Tracer()
    with tracer.span("outer") as outer:
        outer_context = outer.get_span_context()
        assert trace.get_current_span().get_span_context() == outer_context
        with tracer.span("inner") as inner:
            inner_context = inner.get_span_context()
            assert inner_context.trace_id == outer_context.trace_id
            assert inner_context.span_id != outer_context.span_id
            assert trace.get_current_span().get_span_context() == inner_context
        assert trace.get_current_span().get_span_context() == outer_context
    assert trace.get_current_span().get_span_context() == initial
    with tracer.span("next-root") as next_root:
        assert next_root.get_span_context().trace_id != outer_context.trace_id


def test_separate_facades_inherit_the_active_local_span():
    with Tracer().span("producer") as parent, Tracer().span("child") as child:
        assert child.get_span_context().trace_id == parent.get_span_context().trace_id


def test_nested_spans_keep_unsampled_remote_trace():
    parent = TracingContext("a" * 16, "b" * 16, sampled=False)
    tracer = Tracer(span_context=parent)
    with tracer.span("outer"), tracer.span("inner") as inner:
        message = Message()
        message.inject_tracing(inner)
        context = message.extract_tracing()
        assert int(context.trace_id, 16) == int(parent.trace_id, 16)
        assert context.sampled is False


def test_local_span_exception_does_not_leak_context():
    initial = trace.get_current_span().get_span_context()
    tracer = Tracer()
    with pytest.raises(ValueError), tracer.span("failing"):
        raise ValueError("failed work")
    assert trace.get_current_span().get_span_context() == initial
    assert tracer._current_context.get() is None


def test_manual_spans_nest_with_context_managers_and_restore_context():
    initial = trace.get_current_span().get_span_context()
    tracer = Tracer()
    outer = tracer.start_span("outer")
    inner = tracer.start_span("inner")
    assert inner.get_span_context().trace_id == outer.get_span_context().trace_id
    with tracer.span("child") as child:
        assert child.get_span_context().trace_id == outer.get_span_context().trace_id
    assert tracer.end_span() is inner
    assert trace.get_current_span().get_span_context() == outer.get_span_context()
    assert tracer.end_span() is outer
    assert trace.get_current_span().get_span_context() == initial
    assert tracer.end_span() is None
