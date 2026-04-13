"""
Observability infrastructure: tracing, metrics, and structured logging.

Integrates OpenTelemetry for distributed tracing and metrics export, with
structured JSON logging that automatically injects ``correlation_id`` and
``service`` into every log record.

Setup functions are designed to be called once at service startup::

    from shared.observability import setup_tracing, setup_metrics, setup_logging

    setup_tracing("classification-worker")
    setup_metrics("classification-worker")
    setup_logging("classification-worker")
"""

from __future__ import annotations

import contextvars
import json
import logging
import sys
from datetime import datetime, timezone
from typing import Optional

from opentelemetry import metrics, trace
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from shared.config import Settings

# ── Context Variables ────────────────────────────────────────────────────────

#: Correlation ID propagated across async boundaries for log enrichment.
correlation_id_ctx: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "correlation_id", default=None
)


# ── Tracing ──────────────────────────────────────────────────────────────────


def setup_tracing(
    service_name: str,
    settings: Optional[Settings] = None,
) -> trace.Tracer:
    """Configure OpenTelemetry distributed tracing with OTLP/gRPC export.

    Args:
        service_name: Logical name of the service (appears in trace metadata).
        settings: Application settings. Uses defaults if not provided.

    Returns:
        A :class:`Tracer` instance for the given service name.
    """
    if settings is None:
        settings = Settings()

    resource = Resource.create(
        {
            "service.name": service_name,
            "service.namespace": "document-processing-pipeline",
        }
    )

    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=settings.OTEL_EXPORTER_ENDPOINT, insecure=True)
    provider.add_span_processor(BatchSpanProcessor(exporter))

    trace.set_tracer_provider(provider)

    logging.getLogger(__name__).info(
        "Tracing initialized: service=%s endpoint=%s",
        service_name,
        settings.OTEL_EXPORTER_ENDPOINT,
    )

    return trace.get_tracer(service_name)


def get_tracer(name: str) -> trace.Tracer:
    """Return a named tracer from the global TracerProvider.

    Args:
        name: Tracer name, typically ``__name__`` of the calling module.
    """
    return trace.get_tracer(name)


# ── Metrics ──────────────────────────────────────────────────────────────────

# Metric instrument references (initialized by setup_metrics)
_documents_processed_counter: Optional[metrics.Counter] = None
_processing_duration_histogram: Optional[metrics.Histogram] = None
_llm_calls_counter: Optional[metrics.Counter] = None
_errors_counter: Optional[metrics.Counter] = None


def setup_metrics(
    service_name: str,
    settings: Optional[Settings] = None,
) -> metrics.Meter:
    """Configure OpenTelemetry metrics with OTLP/gRPC export.

    Creates the following instruments:

    - ``documents_processed`` (Counter): Total documents processed, labeled by status.
    - ``processing_duration_ms`` (Histogram): Per-document processing time in milliseconds.
    - ``llm_calls`` (Counter): Total LLM API calls, labeled by provider and model.
    - ``errors`` (Counter): Total errors, labeled by stage and error type.

    Args:
        service_name: Logical name of the service.
        settings: Application settings. Uses defaults if not provided.

    Returns:
        A :class:`Meter` instance for the given service name.
    """
    global _documents_processed_counter, _processing_duration_histogram
    global _llm_calls_counter, _errors_counter

    if settings is None:
        settings = Settings()

    resource = Resource.create(
        {
            "service.name": service_name,
            "service.namespace": "document-processing-pipeline",
        }
    )

    exporter = OTLPMetricExporter(endpoint=settings.OTEL_EXPORTER_ENDPOINT, insecure=True)
    reader = PeriodicExportingMetricReader(exporter, export_interval_millis=15_000)
    provider = MeterProvider(resource=resource, metric_readers=[reader])

    metrics.set_meter_provider(provider)

    meter = provider.get_meter(service_name)

    _documents_processed_counter = meter.create_counter(
        name="documents_processed",
        description="Total number of documents processed",
        unit="1",
    )
    _processing_duration_histogram = meter.create_histogram(
        name="processing_duration_ms",
        description="Document processing duration in milliseconds",
        unit="ms",
    )
    _llm_calls_counter = meter.create_counter(
        name="llm_calls",
        description="Total number of LLM API calls",
        unit="1",
    )
    _errors_counter = meter.create_counter(
        name="errors",
        description="Total number of processing errors",
        unit="1",
    )

    logging.getLogger(__name__).info(
        "Metrics initialized: service=%s endpoint=%s",
        service_name,
        settings.OTEL_EXPORTER_ENDPOINT,
    )

    return metrics.get_meter(service_name)


def get_meter(name: str) -> metrics.Meter:
    """Return a named meter from the global MeterProvider.

    Args:
        name: Meter name, typically ``__name__`` of the calling module.
    """
    return metrics.get_meter(name)


def record_document_processed(status: str) -> None:
    """Increment the documents_processed counter."""
    if _documents_processed_counter:
        _documents_processed_counter.add(1, {"status": status})


def record_processing_duration(duration_ms: float, stage: str) -> None:
    """Record a processing duration observation."""
    if _processing_duration_histogram:
        _processing_duration_histogram.record(duration_ms, {"stage": stage})


def record_llm_call(provider: str, model: str) -> None:
    """Increment the LLM calls counter."""
    if _llm_calls_counter:
        _llm_calls_counter.add(1, {"provider": provider, "model": model})


def record_error(stage: str, error_type: str) -> None:
    """Increment the errors counter."""
    if _errors_counter:
        _errors_counter.add(1, {"stage": stage, "error_type": error_type})


# ── Structured Logging ───────────────────────────────────────────────────────


class StructuredJsonFormatter(logging.Formatter):
    """Formats log records as single-line JSON objects.

    Automatically injects:
    - ``service``: The service name configured at setup time.
    - ``correlation_id``: From the context variable, if set.
    - ``timestamp``: ISO-8601 UTC timestamp.
    """

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self._service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        log_entry: dict = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "service": self._service_name,
        }

        # Inject correlation ID from context if available
        cid = correlation_id_ctx.get()
        if cid:
            log_entry["correlation_id"] = cid

        # Include exception info if present
        if record.exc_info and record.exc_info[1]:
            log_entry["exception"] = {
                "type": type(record.exc_info[1]).__name__,
                "message": str(record.exc_info[1]),
            }

        # Include any extra fields attached to the record
        for key in ("correlation_id", "event_type", "document_id", "stage"):
            value = getattr(record, key, None)
            if value is not None and key not in log_entry:
                log_entry[key] = value

        return json.dumps(log_entry, default=str)


def setup_logging(
    service_name: str,
    settings: Optional[Settings] = None,
) -> None:
    """Configure structured JSON logging for the application.

    Replaces the root logger's handlers with a single stderr handler that
    emits JSON-formatted log lines suitable for log aggregation systems
    (ELK, Loki, CloudWatch, etc.).

    Args:
        service_name: Logical name of the service (included in every log line).
        settings: Application settings. Uses defaults if not provided.
    """
    if settings is None:
        settings = Settings()

    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO))

    # Remove existing handlers to avoid duplicate output
    root_logger.handlers.clear()

    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(StructuredJsonFormatter(service_name))
    root_logger.addHandler(handler)

    # Quiet down noisy third-party loggers
    for noisy_logger in ("confluent_kafka", "httpx", "openai", "sqlalchemy.engine"):
        logging.getLogger(noisy_logger).setLevel(logging.WARNING)

    root_logger.info("Structured logging initialized: service=%s level=%s", service_name, settings.LOG_LEVEL)
