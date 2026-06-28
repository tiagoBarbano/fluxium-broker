"""Monitoring helpers: Prometheus metrics and optional OpenTelemetry tracing.

This module tries to initialize Prometheus metric objects and an OpenTelemetry
tracer provider. All imports are optional and failures fall back gracefully so
the project can run without these dependencies.
"""

from typing import Optional
import logging

logger = logging.getLogger("fluxium.monitoring")

# Prometheus objects
_prom_counters = {}
_prom_gauges = {}
_prom_server_started = False


def init_prometheus(port: int = 8000):
    global _prom_server_started
    if _prom_server_started:
        return
    try:
        from prometheus_client import start_http_server, Counter, Gauge

        # basic metrics
        _prom_counters["requests_total"] = Counter(
            "fluxium_requests_total", "Total requests handled"
        )
        _prom_counters["cache_hits"] = Counter(
            "fluxium_cache_hits_total", "Cache hit count"
        )
        _prom_counters["cache_misses"] = Counter(
            "fluxium_cache_misses_total", "Cache miss count"
        )
        _prom_counters["queue_publishes"] = Counter(
            "fluxium_queue_publishes_total", "Queue publish count"
        )

        _prom_gauges["queue_messages"] = Gauge(
            "fluxium_queue_messages", "Number of messages in queue", []
        )
        _prom_gauges["queue_consumers"] = Gauge(
            "fluxium_queue_consumers", "Number of consumers for queue", []
        )
        _prom_gauges["writer_queue_len"] = Gauge(
            "fluxium_writer_queue_len", "Per-connection writer queue length"
        )
        _prom_gauges["workers_total"] = Gauge(
            "fluxium_workers_total", "Number of registered workers"
        )
        _prom_gauges["cache_size"] = Gauge(
            "fluxium_cache_size", "Number of keys in cache"
        )

        start_http_server(port, addr="0.0.0.0")
        _prom_server_started = True
        logger.info("Prometheus metrics available on :%d/", port)
    except Exception:
        logger.exception("prometheus_client not available; metrics disabled")


def inc_counter(name: str, amount: int = 1):
    try:
        c = _prom_counters.get(name)
        if c:
            c.inc(amount)
    except Exception:
        pass


def set_gauge(name: str, value: float):
    try:
        g = _prom_gauges.get(name)
        if g:
            g.set(value)
    except Exception:
        pass


def observe_queue(qname: str, messages: int, consumers: int):
    try:
        g_msg = _prom_gauges.get("queue_messages")
        g_c = _prom_gauges.get("queue_consumers")
        if g_msg:
            g_msg.set(messages)
        if g_c:
            g_c.set(consumers)
    except Exception:
        pass


def set_writer_queue_len(value: int):
    try:
        set_gauge("writer_queue_len", value)
    except Exception:
        pass


def set_workers_count(n: int):
    try:
        set_gauge("workers_total", n)
    except Exception:
        pass


def set_cache_size(n: int):
    try:
        set_gauge("cache_size", n)
    except Exception:
        pass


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
