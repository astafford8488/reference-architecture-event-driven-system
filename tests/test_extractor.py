"""
Tests for workers/extractor.py -- extraction worker (Stage 2).

Verifies extraction for each document type, type-specific prompt selection,
and LLM error handling.
"""

from __future__ import annotations

import json
import uuid
from unittest.mock import MagicMock, patch

import pytest

from shared.events import (
    DocumentExtracted,
    DocumentFailed,
    DocumentType,
)
from workers.extractor import (
    EXTRACTION_PROMPTS,
    EXTRACTION_USER_PROMPT_TEMPLATE,
    ExtractionWorker,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_classified_event_mock(
    doc_type: DocumentType = DocumentType.INVOICE,
    correlation_id=None,
    document_id=None,
    storage_path="/tmp/uploads/test.pdf",
):
    """Create a mock DocumentClassified event with the attributes the worker expects.

    The worker accesses event.document_id, event.document_type,
    event.correlation_id, and event.storage_path.
    """
    event = MagicMock()
    event.correlation_id = correlation_id or uuid.uuid4()
    event.document_id = document_id or uuid.uuid4()
    event.document_type = doc_type
    event.confidence = 0.9
    event.model_used = "gpt-4o-mini-test"
    event.storage_path = storage_path
    event.event_type = "document.classified"
    return event


def _setup_worker():
    """Create an ExtractionWorker with mocked infrastructure."""
    worker = ExtractionWorker.__new__(ExtractionWorker)
    worker.llm = MagicMock()
    worker.producer = MagicMock()
    worker.extraction_duration = MagicMock()
    worker.extractions_total = MagicMock()
    worker.settings = MagicMock()
    worker.meter = MagicMock()
    return worker


# ---------------------------------------------------------------------------
# Type-Specific Prompt Selection
# ---------------------------------------------------------------------------

class TestPromptSelection:
    """Verify that each document type has a dedicated extraction prompt."""

    def test_invoice_prompt_exists(self):
        assert DocumentType.INVOICE in EXTRACTION_PROMPTS
        assert "invoice_number" in EXTRACTION_PROMPTS[DocumentType.INVOICE]

    def test_contract_prompt_exists(self):
        assert DocumentType.CONTRACT in EXTRACTION_PROMPTS
        assert "parties" in EXTRACTION_PROMPTS[DocumentType.CONTRACT]

    def test_receipt_prompt_exists(self):
        assert DocumentType.RECEIPT in EXTRACTION_PROMPTS
        assert "merchant" in EXTRACTION_PROMPTS[DocumentType.RECEIPT]

    def test_report_prompt_exists(self):
        assert DocumentType.REPORT in EXTRACTION_PROMPTS
        assert "title" in EXTRACTION_PROMPTS[DocumentType.REPORT]

    def test_other_prompt_exists(self):
        assert DocumentType.OTHER in EXTRACTION_PROMPTS
        assert "detected_type" in EXTRACTION_PROMPTS[DocumentType.OTHER]

    def test_all_document_types_have_prompts(self):
        for doc_type in DocumentType:
            assert doc_type in EXTRACTION_PROMPTS, f"Missing prompt for {doc_type}"

    def test_user_prompt_template_includes_placeholders(self):
        assert "{document_type}" in EXTRACTION_USER_PROMPT_TEMPLATE
        assert "{document_text}" in EXTRACTION_USER_PROMPT_TEMPLATE


# ---------------------------------------------------------------------------
# Extraction per Document Type
# ---------------------------------------------------------------------------

class TestExtractionByDocumentType:
    """Verify extraction works for each document type."""

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_invoice_extraction(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = json.dumps({
            "invoice_number": "INV-001",
            "vendor": "Acme",
            "amount": 500.0,
            "date": "2024-01-15",
            "line_items": [],
            "tax": 40.0,
            "total": 540.0,
        })

        event = _make_classified_event_mock(DocumentType.INVOICE)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="Invoice text"):
            worker.handle_event(event)

        worker.producer.publish.assert_called_once()
        topic, published_event = worker.producer.publish.call_args.args
        assert topic == "document.extracted"
        assert isinstance(published_event, DocumentExtracted)

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_contract_extraction(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = json.dumps({
            "parties": ["Acme Corp", "Globex Inc"],
            "effective_date": "2025-01-01",
            "expiry_date": "2025-12-31",
            "terms": "12-month agreement",
            "obligations": ["Deliver reports", "Pay monthly"],
        })

        event = _make_classified_event_mock(DocumentType.CONTRACT)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="Contract text"):
            worker.handle_event(event)

        topic, published_event = worker.producer.publish.call_args.args
        assert topic == "document.extracted"

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_receipt_extraction(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = json.dumps({
            "merchant": "Coffee House",
            "date": "2024-12-01",
            "items": [{"description": "Latte", "quantity": 2, "price": 9.0}],
            "subtotal": 9.0,
            "tax": 0.72,
            "total": 9.72,
            "payment_method": "Visa",
        })

        event = _make_classified_event_mock(DocumentType.RECEIPT)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="Receipt text"):
            worker.handle_event(event)

        topic, _ = worker.producer.publish.call_args.args
        assert topic == "document.extracted"

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_report_extraction(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = json.dumps({
            "title": "Q3 Sales Report",
            "author": "J. Smith",
            "date": "2024-10-01",
            "sections": ["Summary", "Trends"],
            "key_findings": ["Revenue up 12%"],
        })

        event = _make_classified_event_mock(DocumentType.REPORT)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="Report text"):
            worker.handle_event(event)

        topic, _ = worker.producer.publish.call_args.args
        assert topic == "document.extracted"

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_other_extraction(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = json.dumps({
            "detected_type": "memo",
            "fields": {"subject": "Team meeting"},
            "summary": "A short memo about a meeting.",
        })

        event = _make_classified_event_mock(DocumentType.OTHER)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="Other text"):
            worker.handle_event(event)

        topic, _ = worker.producer.publish.call_args.args
        assert topic == "document.extracted"


# ---------------------------------------------------------------------------
# LLM calls the correct prompt for the document type
# ---------------------------------------------------------------------------

class TestExtractionPromptDispatching:
    """Verify the worker sends the correct system prompt to the LLM."""

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_invoice_uses_invoice_system_prompt(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = '{"invoice_number": "X"}'

        event = _make_classified_event_mock(DocumentType.INVOICE)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="text"):
            worker.handle_event(event)

        call_kwargs = worker.llm.complete.call_args.kwargs
        assert "invoice_number" in call_kwargs["system_prompt"]

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_contract_uses_contract_system_prompt(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = '{"parties": ["A"]}'

        event = _make_classified_event_mock(DocumentType.CONTRACT)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_update_extracted_data"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="text"):
            worker.handle_event(event)

        call_kwargs = worker.llm.complete.call_args.kwargs
        assert "parties" in call_kwargs["system_prompt"]


# ---------------------------------------------------------------------------
# LLM Error Handling
# ---------------------------------------------------------------------------

class TestExtractionLlmErrors:
    """Verify error handling when the LLM fails."""

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_llm_exception_publishes_failed_event(self):
        worker = _setup_worker()
        worker.llm.complete.side_effect = RuntimeError("LLM service unavailable")

        event = _make_classified_event_mock(DocumentType.INVOICE)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="text"):
            worker.handle_event(event)

        call_args = worker.producer.publish.call_args
        assert call_args.args[0] == "document.failed"
        failed_event = call_args.args[1]
        assert isinstance(failed_event, DocumentFailed)
        assert failed_event.stage == "extraction"
        assert "LLM service unavailable" in failed_event.error_message

    @patch.object(ExtractionWorker, "__init__", lambda self: None)
    def test_invalid_json_response_publishes_failed_event(self):
        worker = _setup_worker()
        worker.llm.complete.return_value = "This is not JSON"

        event = _make_classified_event_mock(DocumentType.INVOICE)

        with patch.object(ExtractionWorker, "_update_status_extracting"), \
             patch.object(ExtractionWorker, "_read_document_text", return_value="text"):
            worker.handle_event(event)

        call_args = worker.producer.publish.call_args
        assert call_args.args[0] == "document.failed"
