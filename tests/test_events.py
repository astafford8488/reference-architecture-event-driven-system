"""
Tests for shared/events.py — canonical event schemas.

Verifies event construction, JSON round-trip serialization, auto-generated
fields, correlation ID propagation, the EVENT_REGISTRY, and the
deserialize_event() dispatcher.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import pytest

from shared.events import (
    BaseEvent,
    DocumentClassified,
    DocumentExtracted,
    DocumentFailed,
    DocumentProcessed,
    DocumentType,
    DocumentUploaded,
    DocumentValidated,
    EVENT_REGISTRY,
    deserialize_event,
)


# ---------------------------------------------------------------------------
# DocumentType enum
# ---------------------------------------------------------------------------

class TestDocumentType:
    """Verify the DocumentType enum has the expected members."""

    def test_enum_values(self):
        assert DocumentType.INVOICE.value == "INVOICE"
        assert DocumentType.CONTRACT.value == "CONTRACT"
        assert DocumentType.RECEIPT.value == "RECEIPT"
        assert DocumentType.REPORT.value == "REPORT"
        assert DocumentType.OTHER.value == "OTHER"

    def test_enum_count(self):
        assert len(DocumentType) == 5

    def test_enum_is_str(self):
        # DocumentType members are also strings
        assert isinstance(DocumentType.INVOICE, str)
        assert DocumentType.INVOICE == "INVOICE"


# ---------------------------------------------------------------------------
# Event construction
# ---------------------------------------------------------------------------

class TestEventConstruction:
    """Verify each event type constructs correctly with all fields."""

    def test_document_uploaded_creates_with_all_fields(self, correlation_id):
        event = DocumentUploaded(
            correlation_id=correlation_id,
            filename="test.pdf",
            file_size=1024,
            content_type="application/pdf",
            storage_path="/tmp/test.pdf",
            uploaded_by="user-1",
        )
        assert event.event_type == "document.uploaded"
        assert event.filename == "test.pdf"
        assert event.file_size == 1024
        assert event.content_type == "application/pdf"
        assert event.storage_path == "/tmp/test.pdf"
        assert event.uploaded_by == "user-1"
        assert event.correlation_id == correlation_id

    def test_document_classified_creates_with_all_fields(self, correlation_id):
        event = DocumentClassified(
            correlation_id=correlation_id,
            document_type=DocumentType.CONTRACT,
            confidence=0.87,
            model_used="gpt-4o-mini",
        )
        assert event.event_type == "document.classified"
        assert event.document_type == DocumentType.CONTRACT
        assert event.confidence == 0.87
        assert event.model_used == "gpt-4o-mini"

    def test_document_extracted_creates_with_all_fields(self, correlation_id):
        fields = {"vendor": "Acme", "amount": 100.0}
        event = DocumentExtracted(
            correlation_id=correlation_id,
            extracted_fields=fields,
            raw_text="Some raw text",
            model_used="gpt-4o-mini",
        )
        assert event.event_type == "document.extracted"
        assert event.extracted_fields == fields
        assert event.raw_text == "Some raw text"

    def test_document_validated_creates_with_all_fields(self, correlation_id):
        event = DocumentValidated(
            correlation_id=correlation_id,
            is_valid=False,
            validation_errors=["amount must be greater than zero"],
            validated_fields={"amount": -5},
        )
        assert event.event_type == "document.validated"
        assert event.is_valid is False
        assert len(event.validation_errors) == 1

    def test_document_failed_creates_with_all_fields(self, correlation_id):
        event = DocumentFailed(
            correlation_id=correlation_id,
            stage="extraction",
            error_message="Timeout",
            retry_count=2,
            max_retries=3,
        )
        assert event.event_type == "document.failed"
        assert event.stage == "extraction"
        assert event.retry_count == 2
        assert event.max_retries == 3

    def test_document_processed_creates_with_all_fields(self, correlation_id):
        event = DocumentProcessed(
            correlation_id=correlation_id,
            filename="report.pdf",
            document_type=DocumentType.REPORT,
            extracted_fields={"title": "Q3 Report"},
            validation_errors=[],
            storage_path="/archive/report.pdf",
            processing_duration_ms=5432,
        )
        assert event.event_type == "document.processed"
        assert event.filename == "report.pdf"
        assert event.document_type == DocumentType.REPORT
        assert event.processing_duration_ms == 5432


# ---------------------------------------------------------------------------
# Auto-generated fields
# ---------------------------------------------------------------------------

class TestAutoGeneratedFields:
    """Verify event_id and timestamp are auto-generated."""

    def test_event_id_is_auto_generated(self, sample_uploaded_event):
        assert isinstance(sample_uploaded_event.event_id, uuid.UUID)

    def test_event_ids_are_unique(self, correlation_id):
        e1 = DocumentUploaded(
            correlation_id=correlation_id,
            filename="a.pdf", file_size=1,
            content_type="application/pdf",
            storage_path="/tmp/a", uploaded_by="u",
        )
        e2 = DocumentUploaded(
            correlation_id=correlation_id,
            filename="b.pdf", file_size=2,
            content_type="application/pdf",
            storage_path="/tmp/b", uploaded_by="u",
        )
        assert e1.event_id != e2.event_id

    def test_timestamp_is_auto_generated(self, sample_uploaded_event):
        assert isinstance(sample_uploaded_event.timestamp, datetime)

    def test_timestamp_is_utc(self, sample_uploaded_event):
        ts = sample_uploaded_event.timestamp
        assert ts.tzinfo is not None
        # Should be close to UTC now
        delta = abs((datetime.now(timezone.utc) - ts).total_seconds())
        assert delta < 5  # Within 5 seconds


# ---------------------------------------------------------------------------
# Correlation ID propagation
# ---------------------------------------------------------------------------

class TestCorrelationIdPropagation:
    """Verify correlation_id is preserved across event types."""

    def test_correlation_id_matches_across_pipeline(self, correlation_id):
        uploaded = DocumentUploaded(
            correlation_id=correlation_id,
            filename="x.pdf", file_size=1,
            content_type="application/pdf",
            storage_path="/tmp/x", uploaded_by="u",
        )
        classified = DocumentClassified(
            correlation_id=correlation_id,
            document_type=DocumentType.INVOICE,
            confidence=0.9, model_used="test",
        )
        assert uploaded.correlation_id == classified.correlation_id == correlation_id


# ---------------------------------------------------------------------------
# JSON round-trip serialization
# ---------------------------------------------------------------------------

class TestJsonRoundTrip:
    """Verify events survive JSON serialization and deserialization."""

    def test_uploaded_event_round_trip(self, sample_uploaded_event):
        json_str = sample_uploaded_event.model_dump_json()
        data = json.loads(json_str)
        restored = DocumentUploaded.model_validate(data)

        assert restored.event_type == sample_uploaded_event.event_type
        assert restored.filename == sample_uploaded_event.filename
        assert restored.file_size == sample_uploaded_event.file_size
        assert restored.correlation_id == sample_uploaded_event.correlation_id
        assert restored.event_id == sample_uploaded_event.event_id

    def test_classified_event_round_trip(self, sample_classified_event):
        json_str = sample_classified_event.model_dump_json()
        data = json.loads(json_str)
        restored = DocumentClassified.model_validate(data)

        assert restored.document_type == sample_classified_event.document_type
        assert restored.confidence == sample_classified_event.confidence

    def test_extracted_event_round_trip(self, sample_extracted_event):
        json_str = sample_extracted_event.model_dump_json()
        data = json.loads(json_str)
        restored = DocumentExtracted.model_validate(data)

        assert restored.extracted_fields == sample_extracted_event.extracted_fields
        assert restored.raw_text == sample_extracted_event.raw_text

    def test_validated_event_round_trip(self, sample_validated_event):
        json_str = sample_validated_event.model_dump_json()
        data = json.loads(json_str)
        restored = DocumentValidated.model_validate(data)

        assert restored.is_valid == sample_validated_event.is_valid
        assert restored.validation_errors == sample_validated_event.validation_errors

    def test_failed_event_round_trip(self, sample_failed_event):
        json_str = sample_failed_event.model_dump_json()
        data = json.loads(json_str)
        restored = DocumentFailed.model_validate(data)

        assert restored.stage == sample_failed_event.stage
        assert restored.error_message == sample_failed_event.error_message

    def test_processed_event_round_trip(self, sample_processed_event):
        json_str = sample_processed_event.model_dump_json()
        data = json.loads(json_str)
        restored = DocumentProcessed.model_validate(data)

        assert restored.filename == sample_processed_event.filename
        assert restored.document_type == sample_processed_event.document_type
        assert restored.processing_duration_ms == sample_processed_event.processing_duration_ms


# ---------------------------------------------------------------------------
# EVENT_REGISTRY and deserialize_event
# ---------------------------------------------------------------------------

class TestEventRegistry:
    """Verify the EVENT_REGISTRY and deserialize_event() function."""

    def test_registry_contains_all_event_types(self):
        expected_types = {
            "document.uploaded",
            "document.classified",
            "document.extracted",
            "document.validated",
            "document.failed",
            "document.processed",
        }
        assert set(EVENT_REGISTRY.keys()) == expected_types

    def test_registry_maps_to_correct_classes(self):
        assert EVENT_REGISTRY["document.uploaded"] is DocumentUploaded
        assert EVENT_REGISTRY["document.classified"] is DocumentClassified
        assert EVENT_REGISTRY["document.extracted"] is DocumentExtracted
        assert EVENT_REGISTRY["document.validated"] is DocumentValidated
        assert EVENT_REGISTRY["document.failed"] is DocumentFailed
        assert EVENT_REGISTRY["document.processed"] is DocumentProcessed

    def test_deserialize_event_returns_correct_type(self, sample_uploaded_event):
        data = json.loads(sample_uploaded_event.model_dump_json())
        restored = deserialize_event(data)
        assert isinstance(restored, DocumentUploaded)
        assert restored.filename == sample_uploaded_event.filename

    def test_deserialize_classified_event(self, sample_classified_event):
        data = json.loads(sample_classified_event.model_dump_json())
        restored = deserialize_event(data)
        assert isinstance(restored, DocumentClassified)

    def test_deserialize_event_raises_on_unknown_type(self):
        with pytest.raises(ValueError, match="Unknown or missing event_type"):
            deserialize_event({"event_type": "document.unknown"})

    def test_deserialize_event_raises_on_missing_type(self):
        with pytest.raises(ValueError, match="Unknown or missing event_type"):
            deserialize_event({"some_key": "some_value"})

    def test_deserialize_event_raises_on_empty_type(self):
        with pytest.raises(ValueError, match="Unknown or missing event_type"):
            deserialize_event({"event_type": ""})
