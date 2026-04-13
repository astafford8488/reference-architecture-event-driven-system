"""
Shared pytest fixtures for the document processing pipeline test suite.

Provides mock infrastructure (Kafka, LLM, DB) and sample event factories
so that tests can run without any external dependencies.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from shared.config import Settings
from shared.events import (
    BaseEvent,
    DocumentClassified,
    DocumentExtracted,
    DocumentFailed,
    DocumentProcessed,
    DocumentType,
    DocumentUploaded,
    DocumentValidated,
)


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

@pytest.fixture
def settings() -> Settings:
    """Return a Settings instance with safe test-only overrides."""
    return Settings(
        KAFKA_BOOTSTRAP_SERVERS="localhost:19092",
        POSTGRES_URL="postgresql://test:test@localhost:15432/testdb",
        LLM_PROVIDER="openai",
        LLM_MODEL="gpt-4o-mini-test",
        OPENAI_API_KEY="sk-test-key-not-real",
        OLLAMA_BASE_URL="http://localhost:11434",
        OTEL_EXPORTER_ENDPOINT="http://localhost:14317",
        LOG_LEVEL="DEBUG",
    )


# ---------------------------------------------------------------------------
# Kafka Producer Mock
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_kafka_producer() -> MagicMock:
    """Return a mock EventProducer that records all published events."""
    producer = MagicMock()
    producer.publish = MagicMock()
    producer.flush = MagicMock(return_value=0)
    producer.close = MagicMock()
    # Collect published events for assertions
    producer.published_events = []

    def _capture_publish(topic: str, event: BaseEvent) -> None:
        producer.published_events.append({"topic": topic, "event": event})

    producer.publish.side_effect = _capture_publish
    return producer


@pytest.fixture
def mock_async_kafka_producer() -> AsyncMock:
    """Return an async mock EventProducer for API-layer tests."""
    producer = AsyncMock()
    producer.publish = AsyncMock()
    producer.start = AsyncMock()
    producer.stop = AsyncMock()
    return producer


# ---------------------------------------------------------------------------
# LLM Adapter Mock
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_llm_adapter() -> MagicMock:
    """Return a mock LLM adapter that returns predictable JSON responses.

    Default response is a classification result. Tests can override
    ``mock_llm_adapter.complete.return_value`` for other scenarios.
    """
    adapter = MagicMock()
    adapter.complete.return_value = json.dumps({
        "document_type": "INVOICE",
        "confidence": 0.95,
        "reasoning": "Document contains invoice number, vendor, and line items.",
    })
    return adapter


@pytest.fixture
def mock_llm_extraction_response() -> str:
    """Return a predictable extraction JSON response for invoice documents."""
    return json.dumps({
        "invoice_number": "INV-2024-00142",
        "vendor": "Acme Corp",
        "amount": 4250.00,
        "date": "2024-11-15",
        "line_items": [
            {
                "description": "Professional services",
                "quantity": 1,
                "unit_price": 4250.00,
                "total": 4250.00,
            }
        ],
        "tax": 340.00,
        "total": 4590.00,
    })


# ---------------------------------------------------------------------------
# Sample Events Factory
# ---------------------------------------------------------------------------

@pytest.fixture
def correlation_id() -> uuid.UUID:
    """Return a fixed correlation ID for deterministic tests."""
    return uuid.UUID("12345678-1234-5678-1234-567812345678")


@pytest.fixture
def document_id() -> uuid.UUID:
    """Return a fixed document ID for deterministic tests."""
    return uuid.UUID("abcdef01-abcd-abcd-abcd-abcdef012345")


@pytest.fixture
def sample_uploaded_event(correlation_id: uuid.UUID) -> DocumentUploaded:
    """Create a sample DocumentUploaded event."""
    return DocumentUploaded(
        correlation_id=correlation_id,
        filename="invoice.pdf",
        file_size=12345,
        content_type="application/pdf",
        storage_path="/tmp/uploads/test-doc.pdf",
        uploaded_by="test-user",
    )


@pytest.fixture
def sample_classified_event(correlation_id: uuid.UUID) -> DocumentClassified:
    """Create a sample DocumentClassified event."""
    return DocumentClassified(
        correlation_id=correlation_id,
        document_type=DocumentType.INVOICE,
        confidence=0.95,
        model_used="gpt-4o-mini-test",
    )


@pytest.fixture
def sample_extracted_event(correlation_id: uuid.UUID) -> DocumentExtracted:
    """Create a sample DocumentExtracted event with invoice fields."""
    return DocumentExtracted(
        correlation_id=correlation_id,
        extracted_fields={
            "invoice_number": "INV-2024-00142",
            "vendor": "Acme Corp",
            "amount": 4250.00,
            "date": "2024-11-15",
            "total": 4590.00,
        },
        raw_text="INVOICE\nInvoice #: INV-2024-00142\n...",
        model_used="gpt-4o-mini-test",
    )


@pytest.fixture
def sample_validated_event(correlation_id: uuid.UUID) -> DocumentValidated:
    """Create a sample DocumentValidated event (valid)."""
    return DocumentValidated(
        correlation_id=correlation_id,
        is_valid=True,
        validation_errors=[],
        validated_fields={
            "invoice_number": "INV-2024-00142",
            "vendor": "Acme Corp",
            "amount": 4250.00,
        },
    )


@pytest.fixture
def sample_failed_event(correlation_id: uuid.UUID) -> DocumentFailed:
    """Create a sample DocumentFailed event."""
    return DocumentFailed(
        correlation_id=correlation_id,
        stage="classification",
        error_message="LLM request failed after 3 attempts",
        retry_count=3,
        max_retries=3,
    )


@pytest.fixture
def sample_processed_event(correlation_id: uuid.UUID) -> DocumentProcessed:
    """Create a sample DocumentProcessed event."""
    return DocumentProcessed(
        correlation_id=correlation_id,
        filename="invoice.pdf",
        document_type=DocumentType.INVOICE,
        extracted_fields={"invoice_number": "INV-2024-00142"},
        validation_errors=[],
        storage_path="/tmp/uploads/test-doc.pdf",
        processing_duration_ms=1234,
    )


# ---------------------------------------------------------------------------
# Database Session Mock
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_db_session() -> AsyncMock:
    """Return a mock async SQLAlchemy session.

    Provides commonly used methods: execute, add, flush, commit, rollback.
    """
    session = AsyncMock()
    session.add = MagicMock()
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.execute = AsyncMock()
    return session
