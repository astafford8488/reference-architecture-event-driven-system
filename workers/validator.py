"""
Validation Worker — Stage 3 of the document processing pipeline.

Consumes ``document.extracted`` events, applies rule-based validation
specific to each document type, and publishes ``document.validated``
with the validation outcome (pass or fail with error details).

Validation failures are **expected business outcomes** — they do NOT
produce ``document.failed`` events, which are reserved for infrastructure
or processing errors.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any
from uuid import UUID

from shared.db import Document, ProcessingStatus, get_sync_session
from shared.events import (
    DocumentExtracted,
    DocumentType,
    DocumentValidated,
)
from workers.base import BaseWorker

logger = logging.getLogger(__name__)


class ValidationWorker(BaseWorker):
    """Validates extracted document data against type-specific business rules."""

    def __init__(self) -> None:
        super().__init__(
            service_name="validation-worker",
            consumer_group="validator-group",
            topics=["document.extracted"],
        )

        # ── Metrics ──────────────────────────────────────────────────────
        self.validations_total = self.meter.create_counter(
            name="validations_total",
            description="Total validations by document type and result",
        )

    # ── Core handler ────────────────────────────────────────────────────

    def handle_event(self, event: DocumentExtracted) -> None:  # type: ignore[override]
        """Validate extracted fields and publish the outcome."""
        correlation_id = str(event.correlation_id)
        document_id = str(event.document_id)
        doc_type_str: str = event.document_type
        doc_type = DocumentType(doc_type_str) if doc_type_str else DocumentType.OTHER
        data: dict[str, Any] = event.extracted_fields

        log_ctx = {
            "correlation_id": correlation_id,
            "document_id": document_id,
            "document_type": doc_type.value,
        }
        logger.info("Received document for validation", extra=log_ctx)

        # ── 1. Update DB status ──────────────────────────────────────────
        self._update_status_validating(event.document_id)

        # ── 2. Run validation rules ──────────────────────────────────────
        errors = self._validate(doc_type, data)
        is_valid = len(errors) == 0

        self.validations_total.add(
            1,
            {"document_type": doc_type.value, "is_valid": str(is_valid).lower()},
        )

        if is_valid:
            logger.info("Validation passed", extra=log_ctx)
        else:
            logger.warning(
                "Validation failed with %d error(s): %s",
                len(errors),
                "; ".join(errors),
                extra=log_ctx,
            )

        # ── 3. Persist validation result ─────────────────────────────────
        self._update_validation_result(event.document_id, is_valid, errors)

        # ── 4. Publish downstream event ──────────────────────────────────
        validated_event = DocumentValidated(
            document_id=event.document_id,
            correlation_id=event.correlation_id,
            document_type=doc_type.value,
            validated_fields=data,
            is_valid=is_valid,
            validation_errors=errors,
        )
        self.producer.publish("document.validated", validated_event)
        logger.info("Published document.validated (is_valid=%s)", is_valid, extra=log_ctx)

    # ── Validation Engine ───────────────────────────────────────────────

    def _validate(self, doc_type: DocumentType, data: dict[str, Any]) -> list[str]:
        """Dispatch to type-specific validators and collect all errors."""
        errors: list[str] = []

        # Generic checks first
        errors.extend(self._validate_common(data))

        # Type-specific checks
        validator_map = {
            DocumentType.INVOICE: self._validate_invoice,
            DocumentType.CONTRACT: self._validate_contract,
            DocumentType.RECEIPT: self._validate_receipt,
            DocumentType.REPORT: self._validate_report,
        }
        validator = validator_map.get(doc_type)
        if validator:
            errors.extend(validator(data))

        return errors

    # ── Common rules ────────────────────────────────────────────────────

    @staticmethod
    def _validate_common(data: dict[str, Any]) -> list[str]:
        """Rules that apply to every document type."""
        errors: list[str] = []
        if not data:
            errors.append("Extracted data is empty")
        return errors

    # ── Invoice rules ───────────────────────────────────────────────────

    @staticmethod
    def _validate_invoice(data: dict[str, Any]) -> list[str]:
        errors: list[str] = []

        if not data.get("invoice_number"):
            errors.append("invoice_number is required")

        if not data.get("vendor"):
            errors.append("vendor is required")

        amount = data.get("amount")
        if amount is not None:
            if not _is_numeric(amount):
                errors.append("amount must be numeric")
            elif float(amount) <= 0:
                errors.append("amount must be greater than zero")
        else:
            errors.append("amount is required")

        total = data.get("total")
        if total is not None:
            if not _is_numeric(total):
                errors.append("total must be numeric")
            elif float(total) <= 0:
                errors.append("total must be greater than zero")

        date_val = data.get("date")
        if date_val and not _is_valid_date(str(date_val)):
            errors.append("date is not a valid ISO-8601 date")

        return errors

    # ── Contract rules ──────────────────────────────────────────────────

    @staticmethod
    def _validate_contract(data: dict[str, Any]) -> list[str]:
        errors: list[str] = []

        parties = data.get("parties")
        if not parties or not isinstance(parties, list) or len(parties) == 0:
            errors.append("parties list is required and must not be empty")

        eff = data.get("effective_date")
        exp = data.get("expiry_date")

        if eff and not _is_valid_date(str(eff)):
            errors.append("effective_date is not a valid ISO-8601 date")

        if exp and not _is_valid_date(str(exp)):
            errors.append("expiry_date is not a valid ISO-8601 date")

        if eff and exp and _is_valid_date(str(eff)) and _is_valid_date(str(exp)):
            eff_dt = datetime.fromisoformat(str(eff))
            exp_dt = datetime.fromisoformat(str(exp))
            if exp_dt <= eff_dt:
                errors.append("expiry_date must be after effective_date")

        return errors

    # ── Receipt rules ───────────────────────────────────────────────────

    @staticmethod
    def _validate_receipt(data: dict[str, Any]) -> list[str]:
        errors: list[str] = []

        if not data.get("merchant"):
            errors.append("merchant is required")

        total = data.get("total")
        if total is not None:
            if not _is_numeric(total):
                errors.append("total must be numeric")
            elif float(total) <= 0:
                errors.append("total must be greater than zero")
        else:
            errors.append("total is required")

        date_val = data.get("date")
        if date_val and not _is_valid_date(str(date_val)):
            errors.append("date is not a valid ISO-8601 date")

        return errors

    # ── Report rules ────────────────────────────────────────────────────

    @staticmethod
    def _validate_report(data: dict[str, Any]) -> list[str]:
        errors: list[str] = []

        if not data.get("title"):
            errors.append("title is required")

        date_val = data.get("date")
        if date_val and not _is_valid_date(str(date_val)):
            errors.append("date is not a valid ISO-8601 date")

        return errors

    # ── DB helpers ──────────────────────────────────────────────────────

    @staticmethod
    def _update_status_validating(document_id: UUID) -> None:
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(document_id)).first()
                if doc:
                    doc.processing_status = ProcessingStatus.VALIDATING
        except Exception:
            logger.exception("Failed to update document status to VALIDATING")

    @staticmethod
    def _update_validation_result(
        document_id: UUID,
        is_valid: bool,
        errors: list[str],
    ) -> None:
        try:
            with get_sync_session() as session:
                doc = session.query(Document).filter_by(id=str(document_id)).first()
                if doc:
                    doc.validation_status = "VALID" if is_valid else "INVALID"
                    doc.validation_errors = errors if errors else None
        except Exception:
            logger.exception("Failed to persist validation result")


# ── Utility functions ───────────────────────────────────────────────────────

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _is_valid_date(value: str) -> bool:
    """Return True if the value is a parseable ISO-8601 date string."""
    if not _ISO_DATE_RE.match(value):
        return False
    try:
        datetime.fromisoformat(value)
        return True
    except ValueError:
        return False


def _is_numeric(value: Any) -> bool:
    """Return True if the value can be interpreted as a number."""
    if isinstance(value, (int, float)):
        return True
    try:
        float(value)
        return True
    except (ValueError, TypeError):
        return False


# ── Entrypoint ──────────────────────────────────────────────────────────────

def main() -> None:
    """Start the Validation Worker."""
    worker = ValidationWorker()
    worker.run()


if __name__ == "__main__":
    main()
