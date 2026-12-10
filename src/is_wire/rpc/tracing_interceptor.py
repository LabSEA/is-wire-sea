from ..core import Logger, Tracer
from ..rpc import Interceptor


def service_name(context):
    return context.request.topic.split(".")[-1]


class TracingInterceptor(Interceptor):
    def __init__(self, exporter=None, span_namer=service_name, tracing=None):
        if exporter is not None and tracing is not None:
            raise ValueError("exporter and tracing are mutually exclusive")
        self.log = Logger(name="TracingInterceptor")
        self.exporter = exporter
        self.namer = span_namer
        self.tracing = tracing
        # One owned provider per interceptor, never one per request. Request
        # facades still have independent parent contexts and active span stacks.
        self._tracer = Tracer(exporter=exporter) if tracing is None else None
        self._closed = False

    def before_call(self, context):
        if self._closed:
            raise RuntimeError("Tracing interceptor is closed")
        parent = context.request.extract_tracing()
        if self.tracing is None:
            tracer = Tracer(provider=self._tracer._provider, span_context=parent)
        else:
            tracer = self.tracing.tracer(span_context=parent)
        span = tracer.start_span(name=self.namer(context))
        context.addons["tracer"] = tracer
        context.addons["tracing_interceptor.span"] = span

    def after_call(self, context):
        tracer = context.addons["tracer"]
        span = context.addons["tracing_interceptor.span"]
        try:
            status = context.reply.status
            if not status.ok():
                span.set_attribute("reply_to", context.request.reply_to or "")
                span.set_attribute("status_code", status.code.name)
                span.set_attribute("status_why", status.why)

            context.reply.inject_tracing(span)
        finally:
            tracer.end_span()

    def shutdown(self):
        """Release the owned provider/exporter after calls finish.

        A provider supplied through tracing= remains owned by its caller.
        """
        if not self._closed:
            self._closed = True
            if self._tracer is not None:
                self._tracer.shutdown()
