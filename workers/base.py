"""
Base worker abstraction for pipeline stage processors.

Provides a consistent lifecycle for every worker: observability setup,
Kafka consumer/producer wiring, graceful shutdown, and Kubernetes
liveness-probe health-check file management.
"""

from __future__ import annotations

import abc
import logging
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

from shared.config import Settings
from shared.kafka_utils import EventConsumer, EventProducer
from shared.observability import setup_logging, setup_metrics, setup_tracing

logger = logging.getLogger(__name__)

HEALTH_FILE = Path(os.getenv("HEALTH_FILE", "/tmp/health"))


class BaseWorker(abc.ABC):
    """Skeleton for every pipeline worker.

    Subclasses implement ``handle_event`` with stage-specific logic.
    The base class owns the infrastructure plumbing so individual workers
    stay focused on business rules.

    Args:
        service_name: Human-readable name used for tracing, metrics, and logs.
        consumer_group: Kafka consumer-group ID for offset management.
        topics: List of Kafka topics this worker subscribes to.
    """

    def __init__(
        self,
        service_name: str,
        consumer_group: str,
        topics: list[str],
    ) -> None:
        self.service_name = service_name
        self.consumer_group = consumer_group
        self.topics = topics
        self._running = True

        # ── Configuration ───────────────────────────────────────────────
        self.settings = Settings()

        # ── Observability ───────────────────────────────────────────────
        self.logger = setup_logging(service_name, self.settings)
        self.tracer = setup_tracing(service_name, self.settings)
        self.meter = setup_metrics(service_name, self.settings)

        # ── Kafka I/O ───────────────────────────────────────────────────
        self.producer = EventProducer(self.settings)
        self.consumer = EventConsumer(self.settings, consumer_group, topics)

        logger.info(
            "Worker initialised",
            extra={
                "service": service_name,
                "consumer_group": consumer_group,
                "topics": topics,
            },
        )

    # ── Abstract contract ───────────────────────────────────────────────

    @abc.abstractmethod
    def handle_event(self, event: Any) -> None:
        """Process a single inbound event.

        Implementations must be idempotent — the consumer guarantees
        at-least-once delivery, and failed messages are routed to the
        dead-letter queue automatically by ``EventConsumer``.
        """

    # ── Lifecycle ───────────────────────────────────────────────────────

    def run(self) -> None:
        """Start the consume loop with graceful-shutdown support."""
        self._register_signal_handlers()
        logger.info("Starting consume loop for %s", self.service_name)

        try:
            self.consumer.consume(self._dispatch)
        except KeyboardInterrupt:
            logger.info("Interrupted — shutting down %s", self.service_name)
        finally:
            self.shutdown()

    def _dispatch(self, event: Any) -> None:
        """Dispatch wrapper that updates the health probe on every message."""
        self._write_health()
        self.handle_event(event)

    def shutdown(self) -> None:
        """Release resources cleanly."""
        self._running = False
        logger.info("Shutting down %s", self.service_name)
        try:
            self.consumer.close()
        except Exception:
            logger.exception("Error closing consumer")
        try:
            self.producer.close()
        except Exception:
            logger.exception("Error closing producer")
        logger.info("%s shutdown complete", self.service_name)

    # ── Health probe ────────────────────────────────────────────────────

    def _write_health(self) -> None:
        """Write current epoch to the health file for k8s liveness probes.

        A sidecar or liveness command checks whether the timestamp in this
        file is recent enough (e.g. within the last 60 s).
        """
        try:
            HEALTH_FILE.parent.mkdir(parents=True, exist_ok=True)
            HEALTH_FILE.write_text(str(time.time()))
        except OSError:
            logger.warning("Failed to write health file at %s", HEALTH_FILE)

    # ── Signal handling ─────────────────────────────────────────────────

    def _register_signal_handlers(self) -> None:
        """Trap SIGTERM/SIGINT for graceful container shutdown."""
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, self._handle_signal)

    def _handle_signal(self, signum: int, _frame: Any) -> None:
        logger.info("Received signal %s — initiating shutdown", signum)
        self._running = False
        sys.exit(0)
