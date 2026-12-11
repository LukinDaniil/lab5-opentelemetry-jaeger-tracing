import os
import signal

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator


TRACE_CONTEXT = TraceContextTextMapPropagator()


def run_service(service_name, main):
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    provider = TracerProvider(
        resource=Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", service_name)}),
        shutdown_on_exit=False,
    )
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(timeout=3)))
    trace.set_tracer_provider(provider)

    try:
        main()
    except KeyboardInterrupt:
        pass
    finally:
        # Отправляем накопленные спаны при остановке контейнера
        provider.shutdown()
