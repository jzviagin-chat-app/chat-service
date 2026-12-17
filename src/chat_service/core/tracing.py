"""Tracing: OpenTelemetry spans, sent over OTLP to Alloy, which forwards them to Tempo.

Like auth-service, with one difference: a WebSocket lives for hours, so there is no span per
request. The gateway makes its own spans instead, one per frame received and one per message on
its Redis channel (gateway/), and the Redis instrumentation adds a child span for every Redis
command made inside them. The current span lives in a contextvar (≈ AsyncLocalStorage in Node), so
core/logging.py can put its trace_id on log lines.

Off when OTEL_EXPORTER_OTLP_ENDPOINT is unset (local, CI): no provider, nothing patched.

Privacy: the redis instrumentation records only the command name and key placeholders
("SET ? ? ? ?"), never values; our spans hold the frame type only, never frame contents or tokens.
"""

import asyncio

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.redis import RedisInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from chat_service.config import Settings

TRACER_NAME = "chat_service"


def make_tracer_provider(settings: Settings) -> TracerProvider | None:
    """The provider that collects spans and exports them in batches (a background thread, so a
    slow or dead Alloy never delays a frame; spans it can't send are dropped). None = off."""
    if not settings.otel_exporter_otlp_endpoint:
        return None
    provider = TracerProvider(
        resource=Resource.create(
            {
                "service.name": settings.service_name,
                "k8s.pod.name": settings.pod_name,
                "deployment.environment.name": settings.environment,
            }
        )
    )
    # http:// = plain gRPC (inside the cluster), as the exporter decides from the scheme.
    exporter = OTLPSpanExporter(endpoint=settings.otel_exporter_otlp_endpoint)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    return provider


def get_tracer(provider: TracerProvider | None) -> trace.Tracer:
    """The tracer the gateway makes its spans with. Without a provider its spans do nothing."""
    if provider is None:
        return trace.NoOpTracer()
    return provider.get_tracer(TRACER_NAME)


def instrument_redis(provider: TracerProvider) -> None:
    """A span per Redis command. Patches redis-py for the whole process: call before creating the
    Redis client (main.lifespan)."""
    # The instrumentation package has no type hints for its constructor, hence the ignore.
    RedisInstrumentor().instrument(tracer_provider=provider)  # type: ignore[no-untyped-call]


async def shutdown(provider: TracerProvider) -> None:
    """Undo the patch and send the spans still waiting. Flushing blocks (it waits for the
    exporter), so it runs on a worker thread, never on the event loop."""
    instrumentor = RedisInstrumentor()  # type: ignore[no-untyped-call]
    if instrumentor.is_instrumented_by_opentelemetry:
        instrumentor.uninstrument()
    await asyncio.to_thread(provider.shutdown)
