"""
Notification Service — terminal consumer in the document processing pipeline.

Consumes ``document.processed`` and ``document.failed`` events, delivers
webhook notifications with exponential-backoff retry logic, and emits
structured audit logs for every terminal pipeline event.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

import httpx

from shared.config import Settings
from shared.events import DocumentFailed, DocumentProcessed
from workers.base import BaseWorker

logger = logging.getLogger(__name__)

# ── Retry configuration ────────────────────────────────────────────────────

MAX_RETRIES = 3
INITIAL_BACKOFF_SECONDS = 1.0
BACKOFF_MULTIPLIER = 2.0
WEBHOOK_TIMEOUT_SECONDS = 10.0


class NotificationWorker(BaseWorker):
    """Sends webhook notifications for completed and failed documents."""

    def __init__(self) -> None:
        super().__init__(
            service_name="notification-worker",
            consumer_group="notifier-group",
            topics=["document.processed", "document.failed"],
        )

        self.webhook_url: str | None = self.settings.WEBHOOK_URL
        self._http_client = httpx.Client(timeout=WEBHOOK_TIMEOUT_SECONDS)

        # ── Metrics ──────────────────────────────────────────────────────
        self.notifications_sent = self.meter.create_counter(
            name="notifications_sent_total",
            description="Total webhook notifications sent by status",
        )
        self.notification_failures = self.meter.create_counter(
            name="notification_failures_total",
            description="Total webhook delivery failures after all retries",
        )

        if self.webhook_url:
            logger.info("Webhook notifications enabled → %s", self.webhook_url)
        else:
            logger.info("No WEBHOOK_URL configured — logging only")

    # ── Core handler ────────────────────────────────────────────────────

    def handle_event(self, event: Any) -> None:
        """Route the event to the appropriate notification handler."""
        if isinstance(event, DocumentProcessed):
            self._handle_processed(event)
        elif isinstance(event, DocumentFailed):
            self._handle_failed(event)
        else:
            logger.warning(
                "Received unexpected event type: %s",
                type(event).__name__,
            )

    # ── Processed documents ─────────────────────────────────────────────

    def _handle_processed(self, event: DocumentProcessed) -> None:
        """Deliver a success webhook and log a structured summary."""
        correlation_id = str(event.correlation_id)
        document_id = str(event.document_id)

        log_ctx = {
            "correlation_id": correlation_id,
            "document_id": document_id,
            "document_type": event.document_type.value,
            "is_valid": event.is_valid,
        }

        logger.info(
            "Document processing complete — generating notification",
            extra=log_ctx,
        )

        payload = self._build_processed_payload(event)
        self._deliver_webhook(payload, log_ctx)
        self.notifications_sent.add(1, {"status": "processed"})

        # Structured audit summary
        logger.info(
            "AUDIT | document_id=%s correlation_id=%s status=PROCESSED "
            "document_type=%s is_valid=%s fields_extracted=%d",
            document_id,
            correlation_id,
            event.document_type.value,
            event.is_valid,
            len(event.extracted_fields) if event.extracted_fields else 0,
            extra=log_ctx,
        )

    # ── Failed documents ────────────────────────────────────────────────

    def _handle_failed(self, event: DocumentFailed) -> None:
        """Deliver a failure webhook with alert flag and log a summary."""
        correlation_id = str(event.correlation_id)
        document_id = str(event.document_id)

        log_ctx = {
            "correlation_id": correlation_id,
            "document_id": document_id,
            "stage": event.stage,
        }

        logger.error(
            "Document processing failed at stage=%s — generating alert notification",
            event.stage,
            extra=log_ctx,
        )

        payload = self._build_failed_payload(event)
        self._deliver_webhook(payload, log_ctx)
        self.notifications_sent.add(1, {"status": "failed"})

        # Structured audit summary
        logger.error(
            "AUDIT | document_id=%s correlation_id=%s status=FAILED "
            "stage=%s error=%s",
            document_id,
            correlation_id,
            event.stage,
            event.error_message,
            extra=log_ctx,
        )

    # ── Payload builders ────────────────────────────────────────────────

    @staticmethod
    def _build_processed_payload(event: DocumentProcessed) -> dict[str, Any]:
        return {
            "correlation_id": str(event.correlation_id),
            "document_id": str(event.document_id),
            "status": "processed",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "alert": False,
            "details": {
                "document_type": event.document_type.value,
                "is_valid": event.is_valid,
                "validation_errors": event.validation_errors or [],
                "extracted_fields": event.extracted_fields or {},
                "processed_at": (
                    event.processed_at.isoformat()
                    if event.processed_at
                    else None
                ),
            },
        }

    @staticmethod
    def _build_failed_payload(event: DocumentFailed) -> dict[str, Any]:
        return {
            "correlation_id": str(event.correlation_id),
            "document_id": str(event.document_id),
            "status": "failed",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "alert": True,
            "details": {
                "stage": event.stage,
                "error_message": event.error_message,
            },
        }

    # ── Webhook delivery with retry ─────────────────────────────────────

    def _deliver_webhook(
        self,
        payload: dict[str, Any],
        log_ctx: dict[str, str],
    ) -> None:
        """POST the payload to the configured webhook URL with exponential backoff.

        Silently returns if no webhook URL is configured (logging-only mode).
        """
        if not self.webhook_url:
            return

        backoff = INITIAL_BACKOFF_SECONDS

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                response = self._http_client.post(
                    self.webhook_url,
                    json=payload,
                    headers={
                        "Content-Type": "application/json",
                        "X-Correlation-ID": payload.get("correlation_id", ""),
                    },
                )
                response.raise_for_status()
                logger.info(
                    "Webhook delivered successfully (attempt %d/%d)",
                    attempt,
                    MAX_RETRIES,
                    extra=log_ctx,
                )
                return

            except httpx.HTTPStatusError as exc:
                logger.warning(
                    "Webhook returned HTTP %d on attempt %d/%d",
                    exc.response.status_code,
                    attempt,
                    MAX_RETRIES,
                    extra=log_ctx,
                )
            except httpx.RequestError as exc:
                logger.warning(
                    "Webhook request failed on attempt %d/%d: %s",
                    attempt,
                    MAX_RETRIES,
                    str(exc),
                    extra=log_ctx,
                )

            if attempt < MAX_RETRIES:
                logger.info(
                    "Retrying webhook in %.1f s …",
                    backoff,
                    extra=log_ctx,
                )
                time.sleep(backoff)
                backoff *= BACKOFF_MULTIPLIER

        # All retries exhausted
        self.notification_failures.add(1, {"reason": "max_retries_exceeded"})
        logger.error(
            "Webhook delivery failed after %d attempts — payload dropped",
            MAX_RETRIES,
            extra=log_ctx,
        )

    # ── Cleanup ─────────────────────────────────────────────────────────

    def shutdown(self) -> None:
        """Close the HTTP client before the base shutdown sequence."""
        try:
            self._http_client.close()
        except Exception:
            logger.exception("Error closing HTTP client")
        super().shutdown()


# ── Entrypoint ──────────────────────────────────────────────────────────────

def main() -> None:
    """Start the Notification Worker."""
    worker = NotificationWorker()
    worker.run()


if __name__ == "__main__":
    main()
