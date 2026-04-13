"""
Classification Worker — Stage 1 of the document processing pipeline.

Consumes ``document.uploaded`` events, sends document text to an LLM for
classification, and publishes ``document.classified`` with the predicted
document type, confidence score, and reasoning.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any
from uuid import UUID

from shared.config import Settings
from shared.db import Document, ProcessingEvent, ProcessingStatus, get_sync_session
from shared.events import (
    DocumentClassified,
    DocumentFailed,
    DocumentType,
    DocumentUploaded,
)
from shared.llm_adapter import create_llm_adapter
from workers.base import BaseWorker

logger = logging.getLogger(__name__)

# ── LLM Prompt Engineering ──────────────────────────────────────────────────

CLASSIFICATION_SYSTEM_PROMPT = """\
You are an expert document classification system used in enterprise document
processing pipelines. Your task is to analyse the provided document text and
determine the most appropriate document type.

## Classification Categories

| Category  | Description |
|-----------|-------------|
| INVOICE   | Bills, purchase orders, payment requests from vendors or suppliers |
| CONTRACT  | Legal agreements, service-level agreements, NDAs, licensing terms |
| RECEIPT   | Proof-of-purchase records from merchants, expense receipts |
| REPORT    | Analytical reports, research summaries, status updates, white papers |
| OTHER     | Documents that do not clearly fit any of the above categories |

## Response Format

Return **only** a valid JSON object — no markdown fences, no commentary:

{
  "document_type": "<INVOICE|CONTRACT|RECEIPT|REPORT|OTHER>",
  "confidence": <float between 0.0 and 1.0>,
  "reasoning": "<one-sentence justification for the classification>"
}

## Guidelines

1. Examine structural cues: headers, tables, legal language, line items, totals.
2. Weight recurring patterns (e.g. "Invoice #", "Total Due", "WHEREAS") heavily.
3. If the text is ambiguous or too short, prefer OTHER with a lower confidence.
4. Confidence should reflect genuine certainty — reserve >0.9 for unambiguous documents.
"""

CLASSIFICATION_USER_PROMPT_TEMPLATE = """\
Classify the following document text:

---
{document_text}
---
"""


class ClassificationWorker(BaseWorker):
    """Classifies uploaded documents using an LLM and publishes the result."""

    def __init__(self) -> None:
        super().__init__(
            service_name="classification-worker",
            consumer_group="classifier-group",
            topics=["document.uploaded"],
        )

        # ── LLM client ──────────────────────────────────────────────────
        self.llm = create_llm_adapter(self.settings)

        # ── Metrics ──────────────────────────────────────────────────────
        self.classification_duration = self.meter.create_histogram(
            name="classification_duration_seconds",
            description="Time taken to classify a document via the LLM",
            unit="s",
        )
        self.classifications_total = self.meter.create_counter(
            name="classifications_total",
            description="Total number of classifications by document type",
        )

    # ── Core handler ────────────────────────────────────────────────────

    def handle_event(self, event: DocumentUploaded) -> None:  # type: ignore[override]
        """Classify a single document and publish the outcome."""
        correlation_id = str(event.correlation_id)
        document_id = str(event.document_id)

        log_ctx = {
            "correlation_id": correlation_id,
            "document_id": document_id,
        }
        logger.info("Received document for classification", extra=log_ctx)

        try:
            # ── 1. Read document text ────────────────────────────────────
            document_text = self._read_document_text(event.storage_path)

            # ── 2. Update DB status ──────────────────────────────────────
            self._update_status_classifying(event.document_id)

            # ── 3. Call LLM ──────────────────────────────────────────────
            start = time.monotonic()
            llm_response = self.llm.complete(
                prompt=CLASSIFICATION_USER_PROMPT_TEMPLATE.format(
                    document_text=document_text,
                ),
                system_prompt=CLASSIFICATION_SYSTEM_PROMPT,
            )
            duration = time.monotonic() - start
            self.classification_duration.record(duration, {"document_id": document_id})

            # ── 4. Parse LLM response ───────────────────────────────────
            result = self._parse_llm_response(llm_response)
            doc_type = DocumentType(result["document_type"])
            confidence: float = float(result["confidence"])
            reasoning: str = result.get("reasoning", "")

            self.classifications_total.add(1, {"document_type": doc_type.value})

            logger.info(
                "Classification complete: %s (confidence=%.2f)",
                doc_type.value,
                confidence,
                extra={**log_ctx, "document_type": doc_type.value, "confidence": confidence},
            )

            # ── 5. Update DB with classification ────────────────────────
            self._update_document_type(event.document_id, doc_type)

            # ── 6. Publish downstream event ─────────────────────────────
            classified_event = DocumentClassified(
                document_id=event.document_id,
                correlation_id=event.correlation_id,
                document_type=doc_type,
                confidence=confidence,
                reasoning=reasoning,
                storage_path=event.storage_path,
                model_used=self.settings.LLM_MODEL,
            )
            self.producer.publish("document.classified", classified_event)
            logger.info("Published document.classified", extra=log_ctx)

        except Exception as exc:
            logger.exception("Classification failed", extra=log_ctx)
            failed_event = DocumentFailed(
                document_id=event.document_id,
                correlation_id=event.correlation_id,
                stage="classification",
                error_message=str(exc),
            )
            self.producer.publish("document.failed", failed_event)

    # ── Helpers ─────────────────────────────────────────────────────────

    @staticmethod
    def _read_document_text(storage_path: str) -> str:
        """Read the first 500 characters from the stored document.

        Falls back to demo sample text when the file is unavailable,
        allowing the pipeline to run without real document storage.
        """
        try:
            path = Path(storage_path)
            if path.exists():
                return path.read_text(encoding="utf-8", errors="replace")[:500]
        except Exception:
            logger.warning("Could not read file at %s — using sample text", storage_path)

        return (
            "INVOICE\nInvoice #: INV-2024-00142\nDate: 2024-11-15\n"
            "Vendor: Acme Corp\nAmount Due: $4,250.00\n"
            "Description: Professional services — November 2024\n"
            "Payment Terms: Net 30"
        )

    @staticmethod
    def _parse_llm_response(raw: str) -> dict[str, Any]:
        """Extract a JSON object from the LLM response text.

        Handles common LLM quirks such as markdown code fences wrapping
        the JSON payload.
        """
        text = raw.strip()
        # Strip markdown code fences if present
        if text.startswith("```"):
            lines = text.split("\n")
            text = "\n".join(
                line for line in lines if not line.strip().startswith("```")
            )
        return json.loads(text)

    @staticmethod
    def _update_status_classifying(document_id: UUID) -> None:
        """Mark the document as currently being classified."""
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(document_id)).first()
                if doc:
                    doc.processing_status = ProcessingStatus.CLASSIFYING
        except Exception:
            logger.exception("Failed to update document status to CLASSIFYING")

    @staticmethod
    def _update_document_type(document_id: UUID, doc_type: DocumentType) -> None:
        """Persist the classified document type."""
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(document_id)).first()
                if doc:
                    doc.document_type = doc_type.value
        except Exception:
            logger.exception("Failed to update document type in database")


# ── Entrypoint ──────────────────────────────────────────────────────────────

def main() -> None:
    """Start the Classification Worker."""
    worker = ClassificationWorker()
    worker.run()


if __name__ == "__main__":
    main()
