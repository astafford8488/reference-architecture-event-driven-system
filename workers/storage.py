"""
Storage Worker — Stage 4 (final) of the document processing pipeline.

Consumes ``document.validated`` events, persists the final processing
state to PostgreSQL, creates an audit-trail record, and publishes
``document.processed`` to signal pipeline completion.
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from shared.db import Document, ProcessingEvent, ProcessingStatus, get_sync_session
from shared.events import (
    DocumentProcessed,
    DocumentValidated,
)
from workers.base import BaseWorker

logger = logging.getLogger(__name__)


class StorageWorker(BaseWorker):
    """Finalises document processing and writes the audit record."""

    def __init__(self) -> None:
        super().__init__(
            service_name="storage-worker",
            consumer_group="storage-group",
            topics=["document.validated"],
        )

        # ── Metrics ──────────────────────────────────────────────────────
        self.documents_completed_total = self.meter.create_counter(
            name="documents_completed_total",
            description="Total documents that reached the COMPLETED state",
        )
        self.end_to_end_duration = self.meter.create_histogram(
            name="end_to_end_duration_seconds",
            description="Wall-clock time from upload to completion",
            unit="s",
        )

    # ── Core handler ────────────────────────────────────────────────────

    def handle_event(self, event: DocumentValidated) -> None:  # type: ignore[override]
        """Persist final state and publish the terminal pipeline event."""
        correlation_id = str(event.correlation_id)
        document_id = str(event.document_id)

        log_ctx = {
            "correlation_id": correlation_id,
            "document_id": document_id,
            "document_type": event.document_type,
            "is_valid": event.is_valid,
        }
        logger.info("Received document for final storage", extra=log_ctx)

        now = datetime.now(timezone.utc)

        try:
            # ── 1. Update document record ────────────────────────────────
            doc_info = self._finalise_document(event, now)
            duration = doc_info["duration"]

            # ── 2. Write audit trail ─────────────────────────────────────
            self._create_processing_event(event, now)

            # ── 3. Record metrics ────────────────────────────────────────
            self.documents_completed_total.add(
                1,
                {
                    "document_type": event.document_type,
                    "is_valid": str(event.is_valid).lower(),
                },
            )
            if duration is not None:
                self.end_to_end_duration.record(
                    duration,
                    {"document_type": event.document_type},
                )

            # ── 4. Publish terminal event ────────────────────────────────
            processing_duration_ms = int(duration * 1000) if duration is not None else None
            processed_event = DocumentProcessed(
                document_id=event.document_id,
                correlation_id=event.correlation_id,
                filename=doc_info["filename"],
                document_type=event.document_type,
                extracted_fields=event.validated_fields,
                is_valid=event.is_valid,
                validation_errors=event.validation_errors,
                storage_path=doc_info["storage_path"],
                processed_at=now,
                processing_duration_ms=processing_duration_ms,
            )
            self.producer.publish("document.processed", processed_event)

            logger.info(
                "Document processing complete — published document.processed",
                extra=log_ctx,
            )

        except Exception:
            logger.exception("Failed to finalise document storage", extra=log_ctx)
            raise  # Let the base consumer route to DLQ

    # ── DB helpers ──────────────────────────────────────────────────────

    @staticmethod
    def _finalise_document(
        event: DocumentValidated,
        now: datetime,
    ) -> dict[str, Any]:
        """Update the Document row to COMPLETED and return doc metadata.

        Returns a dict with ``duration``, ``filename``, and ``storage_path``.
        """
        result: dict[str, Any] = {"duration": None, "filename": "", "storage_path": ""}
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(event.document_id)).first()
                if doc:
                    doc.processing_status = ProcessingStatus.COMPLETED
                    doc.processed_at = now
                    doc.extracted_data = event.validated_fields
                    doc.validation_status = "VALID" if event.is_valid else "INVALID"
                    doc.validation_errors = (
                        event.validation_errors if event.validation_errors else None
                    )

                    result["filename"] = doc.filename or ""
                    result["storage_path"] = doc.storage_path or ""

                    # Calculate end-to-end duration if created_at is available
                    if hasattr(doc, "created_at") and doc.created_at:
                        created = doc.created_at
                        if created.tzinfo is None:
                            created = created.replace(tzinfo=timezone.utc)
                        result["duration"] = (now - created).total_seconds()
        except Exception:
            logger.exception("Failed to finalise document record")
            raise
        return result

    @staticmethod
    def _create_processing_event(
        event: DocumentValidated,
        now: datetime,
    ) -> None:
        """Insert an outbox / audit-trail ProcessingEvent record."""
        try:
            with get_sync_session() as session:
                pe = ProcessingEvent(
                    id=str(uuid4()),
                    document_id=str(event.document_id),
                    event_type="document.processed",
                    event_data={
                        "document_type": event.document_type,
                        "is_valid": event.is_valid,
                        "validation_errors": event.validation_errors,
                        "extracted_fields": list(event.validated_fields.keys())
                        if event.validated_fields
                        else [],
                    },
                    published=False,
                    correlation_id=str(event.correlation_id),
                    worker_name="storage-worker",
                    status="COMPLETED",
                    created_at=now,
                )
                session.add(pe)
        except Exception:
            logger.exception("Failed to create ProcessingEvent audit record")


# ── Entrypoint ──────────────────────────────────────────────────────────────

def main() -> None:
    """Start the Storage Worker."""
    worker = StorageWorker()
    worker.run()


if __name__ == "__main__":
    main()
