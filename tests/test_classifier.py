"""
Tests for workers/classifier.py -- classification worker (Stage 1).

Verifies the happy path (valid LLM classification), invalid JSON handling,
unexpected document type fallback, and database updates.
"""

from __future__ import annotations

import json
import uuid
from unittest.mock import MagicMock, patch

import pytest

from shared.events import DocumentClassified, DocumentFailed, DocumentType
from workers.classifier import ClassificationWorker


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_uploaded_event_mock(
    correlation_id=None,
    document_id=None,
    storage_path="/tmp/uploads/test.pdf",
):
    """Create a mock DocumentUploaded event with the attributes the worker expects.

    The worker accesses event.document_id, event.correlation_id, and
    event.storage_path which may not all be defined on the Pydantic model
    (depending on the revision), so we use a MagicMock to guarantee they exist.
    """
    event = MagicMock()
    event.correlation_id = correlation_id or uuid.uuid4()
    event.document_id = document_id or uuid.uuid4()
    event.filename = "invoice.pdf"
    event.file_size = 12345
    event.content_type = "application/pdf"
    event.storage_path = storage_path
    event.uploaded_by = "test-user"
    event.event_type = "document.uploaded"
    return event


# ---------------------------------------------------------------------------
# Parse LLM Response
# ---------------------------------------------------------------------------

class TestParseLlmResponse:
    """Verify the static _parse_llm_response helper."""

    def test_parses_clean_json(self):
        raw = '{"document_type": "INVOICE", "confidence": 0.95, "reasoning": "test"}'
        result = ClassificationWorker._parse_llm_response(raw)
        assert result["document_type"] == "INVOICE"
        assert result["confidence"] == 0.95

    def test_parses_json_with_markdown_fences(self):
        raw = '```json\n{"document_type": "CONTRACT", "confidence": 0.8}\n```'
        result = ClassificationWorker._parse_llm_response(raw)
        assert result["document_type"] == "CONTRACT"

    def test_parses_json_with_leading_whitespace(self):
        raw = '   \n  {"document_type": "RECEIPT", "confidence": 0.7}\n  '
        result = ClassificationWorker._parse_llm_response(raw)
        assert result["document_type"] == "RECEIPT"

    def test_raises_on_invalid_json(self):
        with pytest.raises(json.JSONDecodeError):
            ClassificationWorker._parse_llm_response("not valid json at all")


# ---------------------------------------------------------------------------
# Read Document Text
# ---------------------------------------------------------------------------

class TestReadDocumentText:
    """Verify the _read_document_text fallback behavior."""

    def test_returns_sample_text_for_nonexistent_path(self):
        text = ClassificationWorker._read_document_text("/nonexistent/path/doc.pdf")
        # Should return the demo sample text
        assert "INVOICE" in text
        assert "INV-2024-00142" in text

    def test_reads_existing_file(self, tmp_path):
        test_file = tmp_path / "test.txt"
        test_file.write_text("This is a contract between parties.")
        text = ClassificationWorker._read_document_text(str(test_file))
        assert "contract" in text


# ---------------------------------------------------------------------------
# Handle Event -- Happy Path
# ---------------------------------------------------------------------------

class TestClassificationHappyPath:
    """Verify that a valid LLM response produces a DocumentClassified event."""

    @patch.object(ClassificationWorker, "__init__", lambda self: None)
    def test_valid_classification_publishes_classified_event(self):
        worker = ClassificationWorker.__new__(ClassificationWorker)

        # Wire up mocks
        worker.llm = MagicMock()
        worker.llm.complete.return_value = json.dumps({
            "document_type": "INVOICE",
            "confidence": 0.95,
            "reasoning": "Contains invoice number and line items.",
        })
        worker.producer = MagicMock()
        worker.classification_duration = MagicMock()
        worker.classifications_total = MagicMock()
        worker.settings = MagicMock()
        worker.meter = MagicMock()

        event = _make_uploaded_event_mock()

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_update_document_type"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="Invoice text"):
            worker.handle_event(event)

        # Verify classified event was published
        worker.producer.publish.assert_called_once()
        call_args = worker.producer.publish.call_args
        assert call_args.args[0] == "document.classified"

    @patch.object(ClassificationWorker, "__init__", lambda self: None)
    def test_classification_preserves_correlation_id(self):
        worker = ClassificationWorker.__new__(ClassificationWorker)

        cid = uuid.uuid4()
        worker.llm = MagicMock()
        worker.llm.complete.return_value = json.dumps({
            "document_type": "REPORT",
            "confidence": 0.88,
            "reasoning": "Report structure detected.",
        })
        worker.producer = MagicMock()
        worker.classification_duration = MagicMock()
        worker.classifications_total = MagicMock()
        worker.settings = MagicMock()
        worker.meter = MagicMock()

        event = _make_uploaded_event_mock(correlation_id=cid)

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_update_document_type"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="Report text"):
            worker.handle_event(event)

        published_event = worker.producer.publish.call_args.args[1]
        assert published_event.correlation_id == cid


# ---------------------------------------------------------------------------
# Handle Event -- Invalid JSON from LLM
# ---------------------------------------------------------------------------

class TestClassificationInvalidJson:
    """Verify that invalid LLM output produces a DocumentFailed event."""

    @patch.object(ClassificationWorker, "__init__", lambda self: None)
    def test_invalid_json_publishes_failed_event(self):
        worker = ClassificationWorker.__new__(ClassificationWorker)

        worker.llm = MagicMock()
        worker.llm.complete.return_value = "Sorry, I cannot classify this document."
        worker.producer = MagicMock()
        worker.classification_duration = MagicMock()
        worker.classifications_total = MagicMock()
        worker.settings = MagicMock()
        worker.meter = MagicMock()

        event = _make_uploaded_event_mock()

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="Some text"):
            worker.handle_event(event)

        # Should publish a failed event
        worker.producer.publish.assert_called_once()
        call_args = worker.producer.publish.call_args
        assert call_args.args[0] == "document.failed"
        failed_event = call_args.args[1]
        assert isinstance(failed_event, DocumentFailed)
        assert failed_event.stage == "classification"


# ---------------------------------------------------------------------------
# Handle Event -- Unexpected Document Type
# ---------------------------------------------------------------------------

class TestClassificationUnexpectedType:
    """Verify that an unrecognized document_type from the LLM raises and
    produces a failed event (because DocumentType() will raise ValueError)."""

    @patch.object(ClassificationWorker, "__init__", lambda self: None)
    def test_unknown_type_publishes_failed_event(self):
        worker = ClassificationWorker.__new__(ClassificationWorker)

        worker.llm = MagicMock()
        worker.llm.complete.return_value = json.dumps({
            "document_type": "MEMO",  # Not a valid DocumentType
            "confidence": 0.6,
            "reasoning": "Looks like a memo.",
        })
        worker.producer = MagicMock()
        worker.classification_duration = MagicMock()
        worker.classifications_total = MagicMock()
        worker.settings = MagicMock()
        worker.meter = MagicMock()

        event = _make_uploaded_event_mock()

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="Memo text"):
            worker.handle_event(event)

        # DocumentType("MEMO") raises ValueError, caught by the except block
        worker.producer.publish.assert_called_once()
        call_args = worker.producer.publish.call_args
        assert call_args.args[0] == "document.failed"


# ---------------------------------------------------------------------------
# DB Update on Successful Classification
# ---------------------------------------------------------------------------

class TestClassificationDbUpdate:
    """Verify that the classifier updates the database on success."""

    @patch.object(ClassificationWorker, "__init__", lambda self: None)
    def test_updates_document_type_in_db(self):
        worker = ClassificationWorker.__new__(ClassificationWorker)

        worker.llm = MagicMock()
        worker.llm.complete.return_value = json.dumps({
            "document_type": "CONTRACT",
            "confidence": 0.88,
            "reasoning": "Legal language detected.",
        })
        worker.producer = MagicMock()
        worker.classification_duration = MagicMock()
        worker.classifications_total = MagicMock()
        worker.settings = MagicMock()
        worker.meter = MagicMock()

        event = _make_uploaded_event_mock()

        with patch.object(ClassificationWorker, "_update_status_classifying") as mock_status, \
             patch.object(ClassificationWorker, "_update_document_type") as mock_type, \
             patch.object(ClassificationWorker, "_read_document_text", return_value="Contract text"):
            worker.handle_event(event)

        # Both DB methods should have been called
        mock_status.assert_called_once()
        mock_type.assert_called_once_with(event.document_id, DocumentType.CONTRACT)

    @patch.object(ClassificationWorker, "__init__", lambda self: None)
    def test_llm_complete_called_with_system_prompt(self):
        """Verify the LLM is called with the classification system prompt."""
        worker = ClassificationWorker.__new__(ClassificationWorker)

        worker.llm = MagicMock()
        worker.llm.complete.return_value = json.dumps({
            "document_type": "OTHER",
            "confidence": 0.5,
            "reasoning": "Unclear.",
        })
        worker.producer = MagicMock()
        worker.classification_duration = MagicMock()
        worker.classifications_total = MagicMock()
        worker.settings = MagicMock()
        worker.meter = MagicMock()

        event = _make_uploaded_event_mock()

        with patch.object(ClassificationWorker, "_update_status_classifying"), \
             patch.object(ClassificationWorker, "_update_document_type"), \
             patch.object(ClassificationWorker, "_read_document_text", return_value="text"):
            worker.handle_event(event)

        call_kwargs = worker.llm.complete.call_args.kwargs
        assert "system_prompt" in call_kwargs
        assert "Classification Categories" in call_kwargs["system_prompt"]
