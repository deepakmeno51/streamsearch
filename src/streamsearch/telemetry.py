"""Per-request stage timings (always on) plus OpenTelemetry spans (when opentelemetry-sdk is installed)."""
import contextvars
import os
import time
from contextlib import contextmanager, nullcontext

from streamsearch.metrics import STAGE_SECONDS

try:
    from opentelemetry import trace

    _tracer = trace.get_tracer("streamsearch")
except ImportError:
    _tracer = None

_timings: contextvars.ContextVar[dict | None] = contextvars.ContextVar("timings", default=None)


@contextmanager
def request_timings():
    timings: dict[str, float] = {}
    token = _timings.set(timings)
    try:
        yield timings
    finally:
        _timings.reset(token)


@contextmanager
def stage(name: str):
    """Times a search stage into the current request, the Prometheus histogram, and an OTel span."""
    start = time.perf_counter()
    span = _tracer.start_as_current_span(f"search.{name}") if _tracer else nullcontext()
    try:
        with span:
            yield
    finally:
        elapsed = time.perf_counter() - start
        STAGE_SECONDS.labels(name).observe(elapsed)
        timings = _timings.get()
        if timings is not None:
            timings[name] = timings.get(name, 0.0) + elapsed * 1000


def setup_tracing(mode: str | None = None) -> bool:
    """OTEL_TRACES=console prints one span tree per request. Returns True when enabled."""
    if (mode if mode is not None else os.getenv("OTEL_TRACES", "")) != "console":
        return False
    try:
        from opentelemetry import trace as t
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
    except ImportError:
        print("OTEL_TRACES=console needs: uv pip install opentelemetry-sdk")
        return False
    provider = TracerProvider(resource=Resource.create({"service.name": "streamsearch"}))
    provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
    t.set_tracer_provider(provider)
    return True
