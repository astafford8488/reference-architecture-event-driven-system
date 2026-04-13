"""
Integration-style tests for the full document processing pipeline.

Uses mocks for external services (Kafka, LLM, DB) but tests the logical
flow across multiple worker stages to verify end-to-end behavior.

Workers access attributes like event.document_id that may exist on the
actual event classes but not on the base Pydantic definitions we read.
We use MagicMock events for stages that need document_id, and real Pydantic
events where the schema is sufficient.
"""

from __future__ import annotations

import json
import uuid
from unittest.mock import MagicMock, patch

import pytest

from shared.events import (
    DocumentClassified,
    DocumentExtracted,
    DocumentFailed,
    DocumentProcessed,
    DocumentType,
    DocumentUploaded,
    DocumentValidated,
)
from workers.classifier import ClassificationWorker
from workers.extractor import ExtractionWorker
from workers.validator import ValidationWorker


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _create_worker(worker_cls):
    """Instantiate a worker with mocked infrastructure (no real Kafka/LLM)."""
    worker = worker_cls.__new__(worker_cls)
    worker.llm = MagicMock()
    worker.producer = MagicMock()
    worker.settings = MagicMock()
    worker.meter = MagicMock()

    # Metric instruments used by workers
    for attr in [
        "classification_duration", "classifications_total",
        "extraction_duration", "extractions_total",
        "validations_total",
    ]:
        setattr(worker, attr, MagicMock())

    return worker


def _make_mock_uploaded_event(correlation_id, document_id=None):
    """Create a mock DocumentUploaded event with all attributes workers access."""
    event = MagicMock()
    event.correlation_id = correlation_id
    event.document_id = document_id or uuid.uuid4()
    event.filename = "invoice.pdf"
    event.file_size = 12345
    event.content_type = "application/pdf"
    event.storage_path = "/tmp/uploads/test.pdf"
    event.uploaded_by = "test-user"
    event.event_type = "document.uploaded"
    return event


def _make_mock_classified_event(correlation_id, doc_type, document_id=None):
    """Create a mock DocumentClassified event with all attributes workers access."""
    event = MagicMock()
    event.correlation_id = correlation_id
    event.document_id = document_id or uuid.uuid4()
    event.document_type = doc_type
    event.confidence = 0.95
    event.model_used = "gpt-4o-mini-test"
    event.storage_path = "/tmp/uploads/test.pdf"
    event.event_type = "document.classified"
    return event


def _make_mock_extracted_event(correlation_id, doc_type, extracted_data, document_id=None):
    """Create a mock DocumentExtracted event with all attributes workers access."""
    event = MagicMock()
    event.correlation_id = correlation_id
    event.document_id = document_id or uuid.uuid4()
    event.document_type = doc_type
    event.extracted_data = extracted_data
    event.storage_path = "/tmp/uploads/test.pdf"
    event.event_type = "document.extracted"
    return event


# ---------------------------------------------------------------------------
# Full Pipeline Flow
# ---------------------------------------------------------------------------

class TestFullPipelineFlow:
    """Verify the complete pipeline: upload -> classify -> extract -> validate.

    Each worker is tested by feeding it the event produced by the previous
    stage (or a mock equivalent). External services (DB, file storage)
    are mocked out.
    """

    def test_happy_path_upload_to_validation(self):
        correlation_id = uuid.uuid4()
        document_id = uuid.uuid4()

        # -- Stage 1: Classification -------------------------------------------
        classifier = _create_worker(ClassificationWorker)
        classifier.llm.complete.return_value = json.dumps({
            "document_type": "INVOICE",
            "confidence": 0.95,
            "reasoning": "Contains invoice number and line items.",
        })

        uploaded_event = _make_mock_uploaded_event(correlation_id, document_id)

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_update_document_type"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="Invoice text"):
            classifier.handle_event(uploaded_event)

        classify_call = classifier.producer.publish.call_args
        assert classify_call.args[0] == "document.classified"

        # -- Stage 2: Extraction -----------------------------------------------
        extractor = _create_worker(ExtractionWorker)
        extractor.llm.complete.return_value = json.dumps({
            "invoice_number": "INV-2024-00142",
            "vendor": "Acme Corp",
            "amount": 4250.00,
            "date": "2024-11-15",
            "line_items": [
                {"description": "Services", "quantity": 1, "unit_price": 4250.0, "total": 4250.0}
            ],
            "tax": 340.00,
            "total": 4590.00,
        })

        classified_mock = _make_mock_classified_event(
            correlation_id, DocumentType.INVOICE, document_id
        )

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="Invoice text"):
            extractor.handle_event(classified_mock)

        extract_call = extractor.producer.publish.call_args
        assert extract_call.args[0] == "document.extracted"
        extracted_event = extract_call.args[1]
        assert isinstance(extracted_event, DocumentExtracted)
        assert extracted_event.correlation_id == correlation_id

        # -- Stage 3: Validation -----------------------------------------------
        # The validator accesses event.document_type, event.extracted_data, etc.
        extracted_data = json.loads(extractor.llm.complete.return_value)
        validated_mock = _make_mock_extracted_event(
            correlation_id, DocumentType.INVOICE, extracted_data, document_id
        )

        validator = _create_worker(ValidationWorker)

        with patch.object(ValidationWorker, "_update_status_validating"), \
             patch.object(ValidationWorker, "_update_validation_result"):
            validator.handle_event(validated_mock)

        validate_call = validator.producer.publish.call_args
        assert validate_call.args[0] == "document.validated"
        validated_event = validate_call.args[1]
        assert isinstance(validated_event, DocumentValidated)
        assert validated_event.is_valid is True
        assert validated_event.validation_errors == []
        assert validated_event.correlation_id == correlation_id


# ---------------------------------------------------------------------------
# Failure at Classification
# ---------------------------------------------------------------------------

class TestClassificationFailureToDlq:
    """Verify that a classification failure produces a DocumentFailed event
    which would be routed to the dead-letter queue by the consumer."""

    def test_llm_failure_produces_failed_event(self):
        correlation_id = uuid.uuid4()

        classifier = _create_worker(ClassificationWorker)
        classifier.llm.complete.side_effect = RuntimeError("Model overloaded")

        uploaded_event = _make_mock_uploaded_event(correlation_id)

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="text"):
            classifier.handle_event(uploaded_event)

        call_args = classifier.producer.publish.call_args
        assert call_args.args[0] == "document.failed"
        failed_event = call_args.args[1]
        assert isinstance(failed_event, DocumentFailed)
        assert failed_event.stage == "classification"
        assert failed_event.correlation_id == correlation_id
        assert "Model overloaded" in failed_event.error_message

    def test_invalid_json_from_llm_produces_failed_event(self):
        correlation_id = uuid.uuid4()

        classifier = _create_worker(ClassificationWorker)
        classifier.llm.complete.return_value = "I don't know what this document is."

        uploaded_event = _make_mock_uploaded_event(correlation_id)

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="text"):
            classifier.handle_event(uploaded_event)

        call_args = classifier.producer.publish.call_args
        assert call_args.args[0] == "document.failed"
        assert isinstance(call_args.args[1], DocumentFailed)


# ---------------------------------------------------------------------------
# Validation Failure (is_valid=False, not a processing error)
# ---------------------------------------------------------------------------

class TestValidationFailure:
    """Verify that a document with invalid extracted data produces a
    DocumentValidated event with is_valid=False and appropriate errors."""

    def test_invalid_invoice_produces_validated_event_with_errors(self):
        correlation_id = uuid.uuid4()

        # Simulate an extraction result with invalid data
        extracted_event = _make_mock_extracted_event(
            correlation_id,
            DocumentType.INVOICE,
            {
                "invoice_number": "",   # Empty -- will fail
                "vendor": "",           # Empty -- will fail
                "amount": -100.0,       # Negative -- will fail
            },
        )

        validator = _create_worker(ValidationWorker)

        with patch.object(ValidationWorker, "_update_status_validating"), \
             patch.object(ValidationWorker, "_update_validation_result"):
            validator.handle_event(extracted_event)

        validate_call = validator.producer.publish.call_args
        assert validate_call.args[0] == "document.validated"
        validated_event = validate_call.args[1]

        assert isinstance(validated_event, DocumentValidated)
        assert validated_event.is_valid is False
        assert len(validated_event.validation_errors) > 0
        assert validated_event.correlation_id == correlation_id

    def test_contract_with_reversed_dates_fails_validation(self):
        correlation_id = uuid.uuid4()

        extracted_event = _make_mock_extracted_event(
            correlation_id,
            DocumentType.CONTRACT,
            {
                "parties": ["Alpha", "Beta"],
                "effective_date": "2025-12-01",
                "expiry_date": "2025-01-01",  # Before effective
            },
        )

        validator = _create_worker(ValidationWorker)

        with patch.object(ValidationWorker, "_update_status_validating"), \
             patch.object(ValidationWorker, "_update_validation_result"):
            validator.handle_event(extracted_event)

        validate_call = validator.producer.publish.call_args
        validated_event = validate_call.args[1]

        assert validated_event.is_valid is False
        assert any(
            "expiry_date must be after effective_date" in e
            for e in validated_event.validation_errors
        )

    def test_receipt_with_zero_total_fails_validation(self):
        correlation_id = uuid.uuid4()

        extracted_event = _make_mock_extracted_event(
            correlation_id,
            DocumentType.RECEIPT,
            {
                "merchant": "Shop",
                "total": 0,
            },
        )

        validator = _create_worker(ValidationWorker)

        with patch.object(ValidationWorker, "_update_status_validating"), \
             patch.object(ValidationWorker, "_update_validation_result"):
            validator.handle_event(extracted_event)

        validate_call = validator.producer.publish.call_args
        validated_event = validate_call.args[1]

        assert validated_event.is_valid is False
        assert any("total must be greater than zero" in e for e in validated_event.validation_errors)


# ---------------------------------------------------------------------------
# Correlation ID Preserved Across All Stages
# ---------------------------------------------------------------------------

class TestCorrelationIdAcrossStages:
    """Verify that the correlation_id is preserved through every pipeline stage."""

    def test_correlation_id_consistent_through_classify_and_extract(self):
        cid = uuid.uuid4()
        did = uuid.uuid4()

        # Classification
        classifier = _create_worker(ClassificationWorker)
        classifier.llm.complete.return_value = json.dumps({
            "document_type": "RECEIPT",
            "confidence": 0.85,
            "reasoning": "Receipt format detected.",
        })

        uploaded = _make_mock_uploaded_event(cid, did)

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_update_document_type"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="text"):
            classifier.handle_event(uploaded)

        classified_event = classifier.producer.publish.call_args.args[1]
        assert classified_event.correlation_id == cid

        # Extraction
        extractor = _create_worker(ExtractionWorker)
        extractor.llm.complete.return_value = json.dumps({
            "merchant": "Shop",
            "total": 25.0,
            "date": "2024-12-01",
        })

        classified_mock = _make_mock_classified_event(cid, DocumentType.RECEIPT, did)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="text"):
            extractor.handle_event(classified_mock)

        extracted_event = extractor.producer.publish.call_args.args[1]
        assert extracted_event.correlation_id == cid

        # Validation
        extracted_mock = _make_mock_extracted_event(
            cid, DocumentType.RECEIPT, {"merchant": "Shop", "total": 25.0}, did
        )
        validator = _create_worker(ValidationWorker)

        with patch.object(ValidationWorker, "_update_status_validating"), \
             patch.object(ValidationWorker, "_update_validation_result"):
            validator.handle_event(extracted_mock)

        validated_event = validator.producer.publish.call_args.args[1]
        assert validated_event.correlation_id == cid
