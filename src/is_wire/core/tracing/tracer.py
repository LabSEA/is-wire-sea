import contextlib
import secrets
from contextvars import ContextVar
from importlib.metadata import PackageNotFoundError, version
from types import SimpleNamespace

from opentelemetry import trace
from opentelemetry.trace import (
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
    TraceState,
    set_span_in_context,
)

from .propagation import TracingContext

try:
    PACKAGE_VERSION = version("is-wire-sea")
except PackageNotFoundError:
    PACKAGE_VERSION = None

try:
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
except ImportError:  # O SDK fica intencionalmente na dependência opcional de tracing.
    TracerProvider = None
    SimpleSpanProcessor = None


class _SpanAdapter:
    def __init__(self, span=None, trace_id=None, span_id=None, sampled=True):
        self._span = span
        if span is not None:
            context = span.get_span_context()
            trace_id = f"{context.trace_id:032x}"
            span_id = f"{context.span_id:016x}"
        self.context_tracer = SimpleNamespace(trace_id=trace_id)
        self.span_id = span_id
        self._attributes = {}
        self._sampled = sampled

    def get_span_context(self):
        if self._span is not None:
            return self._span.get_span_context()
        return SpanContext(
            trace_id=int(self.context_tracer.trace_id, 16),
            span_id=int(self.span_id, 16),
            is_remote=False,
            trace_flags=TraceFlags(TraceFlags.SAMPLED if self._sampled else 0),
            trace_state=TraceState(),
        )

    def set_attribute(self, key, value):
        if self._span is not None:
            self._span.set_attribute(key, value)
        else:
            self._attributes[key] = value
        return self

    def add_attribute(self, key, value):
        return self.set_attribute(key, value)

    def end(self):
        if self._span is not None:
            self._span.end()


class _TracerCompat:
    def __init__(self, delegate):
        self._delegate = delegate
        self.span_context = SimpleNamespace(trace_id=None)

    def __getattr__(self, name):
        return getattr(self._delegate, name)


class Tracer:
    """Fachada baseada em OpenTelemetry que preserva a API original do is-wire."""

    def __init__(self, exporter=None, span_context=None, provider=None):
        if exporter is not None and provider is not None:
            raise ValueError("exporter and provider are mutually exclusive")
        self._parent_context = _otel_parent_context(span_context)
        self._current_context = ContextVar("is_wire.tracer.current_context", default=None)
        self._active = []
        self._provider = None
        self._owns_provider = False

        if provider is not None:
            self._provider = provider
            self._otel_tracer = provider.get_tracer("is-wire-sea", PACKAGE_VERSION)
        elif TracerProvider is not None:
            self._provider = TracerProvider()
            self._owns_provider = True
            if exporter is not None:
                self._provider.add_span_processor(SimpleSpanProcessor(exporter))
            self._otel_tracer = self._provider.get_tracer("is-wire-sea", PACKAGE_VERSION)
        else:
            if exporter is not None:
                raise RuntimeError(
                    "An exporter requires the 'is-wire-sea[tracing]' optional dependency"
                )
            self._otel_tracer = trace.get_tracer("is-wire-sea", PACKAGE_VERSION)
        self.tracer = _TracerCompat(self._otel_tracer)

    @contextlib.contextmanager
    def span(self, name="span"):
        parent_context = self._current_context.get() or self._parent_context
        if self._provider is None:
            adapter = _local_span(parent_context)
            with self._activate_span(adapter):
                yield adapter
            return

        with self._otel_tracer.start_as_current_span(name, context=parent_context) as span:
            adapter = _SpanAdapter(span=span)
            with self._activate_span(adapter):
                yield adapter

    @contextlib.contextmanager
    def _activate_span(self, adapter):
        span = adapter._span or NonRecordingSpan(adapter.get_span_context())
        token = self._current_context.set(set_span_in_context(span))
        self.tracer.span_context.trace_id = adapter.context_tracer.trace_id
        try:
            with trace.use_span(span, record_exception=False, set_status_on_exception=False):
                yield adapter
        finally:
            self._current_context.reset(token)

    def start_span(self, name="span"):
        parent_context = self._current_context.get() or self._parent_context
        if self._provider is None:
            adapter = _local_span(parent_context)
        else:
            adapter = _SpanAdapter(
                span=self._otel_tracer.start_span(name, context=parent_context)
            )
        scope = self._activate_span(adapter)
        scope.__enter__()
        self._active.append((adapter, scope))
        return adapter

    def end_span(self):
        if not self._active:
            return None
        span, scope = self._active.pop()
        try:
            span.end()
        finally:
            scope.__exit__(None, None, None)
        return span

    def shutdown(self):
        if self._provider is not None and self._owns_provider:
            self._provider.shutdown()


def _local_span(parent_context):
    sampled = True
    parent = trace.get_current_span(parent_context).get_span_context()
    if parent.is_valid:
        trace_id = f"{parent.trace_id:032x}"
        sampled = bool(parent.trace_flags & TraceFlags.SAMPLED)
    else:
        trace_id = secrets.token_hex(16)
    return _SpanAdapter(trace_id=trace_id, span_id=secrets.token_hex(8), sampled=sampled)


def _otel_parent_context(span_context):
    if span_context is None:
        return None
    if isinstance(span_context, TracingContext):
        trace_id = span_context.trace_id.rjust(32, "0")
        context = SpanContext(
            trace_id=int(trace_id, 16),
            span_id=int(span_context.span_id, 16),
            is_remote=True,
            trace_flags=TraceFlags(TraceFlags.SAMPLED if span_context.sampled else 0),
            trace_state=TraceState(),
        )
        return set_span_in_context(NonRecordingSpan(context))
    if isinstance(span_context, SpanContext):
        return set_span_in_context(NonRecordingSpan(span_context))
    return span_context
