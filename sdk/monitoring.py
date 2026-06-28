"""Monitoring helpers: Prometheus metrics and optional OpenTelemetry tracing.

This module tries to initialize Prometheus metric objects and an OpenTelemetry
tracer provider. All imports are optional and failures fall back gracefully so
the project can run without these dependencies.
"""

import logging

logger = logging.getLogger("fluxium.monitoring")


def init_opentelemetry(service_name: str = "fluxium-broker"):
    try:
        # Try configuring OTLP exporter; if unavailable, fall back to console exporter
        from opentelemetry import trace
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider, sampling
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.instrumentation.asyncio import AsyncioInstrumentor

        provider = TracerProvider(
            resource=Resource.create({"service.name": service_name}),
            sampler=sampling.TraceIdRatioBased(0.001),
        )
        trace.set_tracer_provider(provider)

        try:
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
                OTLPSpanExporter,
            )

            exporter = OTLPSpanExporter(insecure=True)
            provider.add_span_processor(BatchSpanProcessor(exporter))
            logger.info("OpenTelemetry OTLP exporter configured")

            AsyncioInstrumentor().instrument(
                service_name=service_name, tracer_provider=provider
            )
        except Exception:
            # console exporter fallback
            from opentelemetry.sdk.trace.export import ConsoleSpanExporter

            provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
            logger.info("OpenTelemetry console exporter configured as fallback")

    except Exception:
        logger.exception("opentelemetry not available; tracing disabled")
