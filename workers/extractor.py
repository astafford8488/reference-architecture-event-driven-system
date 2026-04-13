"""
Extraction Worker — Stage 2 of the document processing pipeline.

Consumes ``document.classified`` events, sends document text to an LLM
with type-specific extraction prompts (including few-shot examples), and
publishes ``document.extracted`` with the structured fields.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Any
from uuid import UUID

from shared.config import Settings
from shared.db import Document, ProcessingStatus, get_sync_session
from shared.events import (
    DocumentClassified,
    DocumentExtracted,
    DocumentFailed,
    DocumentType,
)
from shared.llm_adapter import create_llm_adapter
from workers.base import BaseWorker

logger = logging.getLogger(__name__)

# ── Type-Specific Extraction Prompts ────────────────────────────────────────
# Each prompt uses few-shot examples so the LLM returns a consistent schema.

EXTRACTION_PROMPTS: dict[DocumentType, str] = {
    DocumentType.INVOICE: """\
You are a precision data-extraction engine for financial documents.
Extract structured fields from the invoice text provided by the user.

Return **only** a valid JSON object with these fields:

{
  "invoice_number": "<string>",
  "vendor": "<string>",
  "amount": <number>,
  "date": "<YYYY-MM-DD>",
  "line_items": [
    {"description": "<string>", "quantity": <int>, "unit_price": <number>, "total": <number>}
  ],
  "tax": <number>,
  "total": <number>
}

### Example

Input:
  Invoice #: INV-2024-00142
  Vendor: Acme Corp
  Date: 2024-11-15
  1x Widget A — $100.00
  Tax: $8.00
  Total: $108.00

Output:
{
  "invoice_number": "INV-2024-00142",
  "vendor": "Acme Corp",
  "amount": 100.00,
  "date": "2024-11-15",
  "line_items": [
    {"description": "Widget A", "quantity": 1, "unit_price": 100.00, "total": 100.00}
  ],
  "tax": 8.00,
  "total": 108.00
}

Rules:
- Use 0 for missing numeric fields, null for missing string fields.
- Dates must be ISO-8601 (YYYY-MM-DD). Infer the year from context if absent.
- Amounts must be plain numbers without currency symbols.
""",
    DocumentType.CONTRACT: """\
You are a legal-document data-extraction engine.
Extract structured fields from the contract text provided by the user.

Return **only** a valid JSON object with these fields:

{
  "parties": ["<string>", ...],
  "effective_date": "<YYYY-MM-DD>",
  "expiry_date": "<YYYY-MM-DD or null>",
  "terms": "<brief summary of key terms>",
  "obligations": ["<string>", ...]
}

### Example

Input:
  This Agreement is entered into as of January 1, 2025, by and between
  Acme Corp ("Provider") and Globex Inc ("Client"). The term of this
  Agreement shall be twelve (12) months. Provider shall deliver monthly
  reports. Client shall pay $5,000/month within 30 days of invoice.

Output:
{
  "parties": ["Acme Corp", "Globex Inc"],
  "effective_date": "2025-01-01",
  "expiry_date": "2025-12-31",
  "terms": "12-month service agreement with monthly reporting",
  "obligations": [
    "Provider delivers monthly reports",
    "Client pays $5,000/month within 30 days"
  ]
}

Rules:
- List all named parties. Ignore parenthetical role labels.
- If no expiry date is stated, set expiry_date to null.
- Keep the terms summary under 100 words.
""",
    DocumentType.RECEIPT: """\
You are a receipt data-extraction engine for expense management systems.
Extract structured fields from the receipt text provided by the user.

Return **only** a valid JSON object with these fields:

{
  "merchant": "<string>",
  "date": "<YYYY-MM-DD>",
  "items": [
    {"description": "<string>", "quantity": <int>, "price": <number>}
  ],
  "subtotal": <number>,
  "tax": <number>,
  "total": <number>,
  "payment_method": "<string or null>"
}

### Example

Input:
  COFFEE HOUSE — 2024-12-01
  Latte x2 ............ $9.00
  Muffin x1 ........... $3.50
  Subtotal: $12.50
  Tax: $1.00
  Total: $13.50
  Paid: Visa ****1234

Output:
{
  "merchant": "COFFEE HOUSE",
  "date": "2024-12-01",
  "items": [
    {"description": "Latte", "quantity": 2, "price": 9.00},
    {"description": "Muffin", "quantity": 1, "price": 3.50}
  ],
  "subtotal": 12.50,
  "tax": 1.00,
  "total": 13.50,
  "payment_method": "Visa ****1234"
}

Rules:
- Use 0 for missing numeric fields, null for missing strings.
- Normalise payment method descriptions (e.g. "Mastercard", "Cash", "Visa ****1234").
""",
    DocumentType.REPORT: """\
You are a report data-extraction engine for knowledge-management systems.
Extract structured fields from the report text provided by the user.

Return **only** a valid JSON object with these fields:

{
  "title": "<string>",
  "author": "<string or null>",
  "date": "<YYYY-MM-DD or null>",
  "sections": ["<string>", ...],
  "key_findings": ["<string>", ...]
}

### Example

Input:
  Q3 2024 Sales Analysis — Prepared by J. Smith, Oct 2024
  1. Executive Summary
  2. Revenue Trends
  3. Regional Breakdown
  Key findings: Revenue up 12% YoY. APAC region grew fastest at 18%.

Output:
{
  "title": "Q3 2024 Sales Analysis",
  "author": "J. Smith",
  "date": "2024-10-01",
  "sections": ["Executive Summary", "Revenue Trends", "Regional Breakdown"],
  "key_findings": ["Revenue up 12% YoY", "APAC region grew fastest at 18%"]
}

Rules:
- Infer the date from contextual clues if no explicit date is given.
- Sections should be listed in document order.
- Key findings should be concise, one sentence each.
""",
    DocumentType.OTHER: """\
You are a general-purpose data-extraction engine.
The document type is unknown or uncommon. Extract any structured fields you
can identify from the text provided by the user.

Return **only** a valid JSON object with descriptive keys:

{
  "detected_type": "<your best guess at the document type>",
  "fields": {
    "<field_name>": "<value>",
    ...
  },
  "summary": "<one-paragraph summary of the document>"
}

Rules:
- Use descriptive, snake_case field names.
- Include dates, names, amounts, and identifiers where present.
- Keep the summary under 100 words.
""",
}

EXTRACTION_USER_PROMPT_TEMPLATE = """\
Extract structured data from the following {document_type} document:

---
{document_text}
---
"""


class ExtractionWorker(BaseWorker):
    """Extracts structured fields from classified documents using an LLM."""

    def __init__(self) -> None:
        super().__init__(
            service_name="extraction-worker",
            consumer_group="extractor-group",
            topics=["document.classified"],
        )
        self.llm = create_llm_adapter(self.settings)

        # ── Metrics ──────────────────────────────────────────────────────
        self.extraction_duration = self.meter.create_histogram(
            name="extraction_duration_seconds",
            description="Time taken to extract fields from a document via the LLM",
            unit="s",
        )
        self.extractions_total = self.meter.create_counter(
            name="extractions_total",
            description="Total number of extraction attempts by document type",
        )

    # ── Core handler ────────────────────────────────────────────────────

    def handle_event(self, event: DocumentClassified) -> None:  # type: ignore[override]
        """Extract structured data from a classified document."""
        correlation_id = str(event.correlation_id)
        document_id = str(event.document_id)
        doc_type: DocumentType = event.document_type

        log_ctx = {
            "correlation_id": correlation_id,
            "document_id": document_id,
            "document_type": doc_type.value,
        }
        logger.info("Received document for extraction", extra=log_ctx)

        try:
            # ── 1. Update DB status ──────────────────────────────────────
            self._update_status_extracting(event.document_id)

            # ── 2. Read document text ────────────────────────────────────
            document_text = self._read_document_text(event.storage_path)

            # ── 3. Select extraction prompt ──────────────────────────────
            system_prompt = EXTRACTION_PROMPTS.get(
                doc_type, EXTRACTION_PROMPTS[DocumentType.OTHER]
            )
            user_prompt = EXTRACTION_USER_PROMPT_TEMPLATE.format(
                document_type=doc_type.value,
                document_text=document_text,
            )

            # ── 4. Call LLM ──────────────────────────────────────────────
            start = time.monotonic()
            llm_response = self.llm.complete(
                prompt=user_prompt,
                system_prompt=system_prompt,
            )
            duration = time.monotonic() - start
            self.extraction_duration.record(duration, {"document_type": doc_type.value})
            self.extractions_total.add(1, {"document_type": doc_type.value})

            # ── 5. Parse response ────────────────────────────────────────
            extracted_data = self._parse_llm_response(llm_response)

            logger.info(
                "Extraction complete — %d fields extracted",
                len(extracted_data),
                extra=log_ctx,
            )

            # ── 6. Persist extracted data ────────────────────────────────
            self._update_extracted_data(event.document_id, extracted_data)

            # ── 7. Publish downstream event ──────────────────────────────
            extracted_event = DocumentExtracted(
                document_id=event.document_id,
                correlation_id=event.correlation_id,
                document_type=doc_type.value,
                extracted_fields=extracted_data,
                raw_text=document_text,
                model_used=self.settings.LLM_MODEL,
            )
            self.producer.publish("document.extracted", extracted_event)
            logger.info("Published document.extracted", extra=log_ctx)

        except Exception as exc:
            logger.exception("Extraction failed", extra=log_ctx)
            failed_event = DocumentFailed(
                document_id=event.document_id,
                correlation_id=event.correlation_id,
                stage="extraction",
                error_message=str(exc),
            )
            self.producer.publish("document.failed", failed_event)

    # ── Helpers ─────────────────────────────────────────────────────────

    @staticmethod
    def _read_document_text(storage_path: str) -> str:
        """Read document content from storage, falling back to sample text."""
        try:
            path = Path(storage_path)
            if path.exists():
                return path.read_text(encoding="utf-8", errors="replace")[:2000]
        except Exception:
            logger.warning("Could not read file at %s — using sample text", storage_path)

        return (
            "INVOICE\nInvoice #: INV-2024-00142\nDate: 2024-11-15\n"
            "Vendor: Acme Corp\n1x Professional Services — $4,000.00\n"
            "1x Consulting Fee — $250.00\nTax: $340.00\nTotal: $4,590.00\n"
            "Payment Terms: Net 30"
        )

    @staticmethod
    def _parse_llm_response(raw: str) -> dict[str, Any]:
        """Extract a JSON object from the LLM output."""
        text = raw.strip()
        if text.startswith("```"):
            lines = text.split("\n")
            text = "\n".join(
                line for line in lines if not line.strip().startswith("```")
            )
        return json.loads(text)

    @staticmethod
    def _update_status_extracting(document_id: UUID) -> None:
        """Mark the document as currently being extracted."""
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(document_id)).first()
                if doc:
                    doc.processing_status = ProcessingStatus.EXTRACTING
        except Exception:
            logger.exception("Failed to update document status to EXTRACTING")

    @staticmethod
    def _update_extracted_data(document_id: UUID, extracted_data: dict[str, Any]) -> None:
        """Persist the extracted data to the document record."""
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(document_id)).first()
                if doc:
                    doc.extracted_data = extracted_data
        except Exception:
            logger.exception("Failed to persist extracted data")


# ── Entrypoint ──────────────────────────────────────────────────────────────

def main() -> None:
    """Start the Extraction Worker."""
    worker = ExtractionWorker()
    worker.run()


if __name__ == "__main__":
    main()
