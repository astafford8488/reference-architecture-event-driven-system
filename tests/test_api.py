"""
Tests for the FastAPI API layer (api/main.py, api/routes.py).

Uses FastAPI's TestClient with mocked infrastructure (Kafka, DB, settings)
to verify endpoint behavior, status codes, and response schemas.
"""

from __future__ import annotations

import io
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.routes import router
from api.schemas import (
    DocumentUploadResponse,
    DocumentResponse,
    DocumentListResponse,
    HealthResponse,
)
from shared.config import Settings


# ---------------------------------------------------------------------------
# App fixture with mocked dependencies
# ---------------------------------------------------------------------------

@pytest.fixture
def test_settings() -> Settings:
    return Settings(
        KAFKA_BOOTSTRAP_SERVERS="localhost:19092",
        POSTGRES_URL="postgresql://test:test@localhost:15432/testdb",
        LLM_PROVIDER="openai",
        OPENAI_API_KEY="sk-test",
        LLM_MODEL="gpt-4o-mini-test",
    )


@pytest.fixture
def mock_session_factory():
    """Create an async session factory mock that yields a mock session."""
    session = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.execute = AsyncMock()
    session.add = MagicMock()
    session.flush = AsyncMock()

    factory = MagicMock()
    # Make the factory callable and return an async context manager
    cm = AsyncMock()
    cm.__aenter__ = AsyncMock(return_value=session)
    cm.__aexit__ = AsyncMock(return_value=False)
    factory.return_value = cm

    return factory, session


@pytest.fixture
def mock_producer():
    producer = AsyncMock()
    producer.publish = AsyncMock()
    producer.start = AsyncMock()
    producer.stop = AsyncMock()
    return producer


@pytest.fixture
def app(test_settings, mock_session_factory, mock_producer):
    """Create a test FastAPI app with mocked state (no lifespan)."""
    app = FastAPI()
    app.include_router(router)

    factory, session = mock_session_factory

    app.state.settings = test_settings
    app.state.db_session_factory = factory
    app.state.db_engine = MagicMock()
    app.state.kafka_producer = mock_producer

    return app


@pytest.fixture
def client(app):
    return TestClient(app)


@pytest.fixture
def db_session(mock_session_factory):
    """Return just the session from the factory tuple."""
    _, session = mock_session_factory
    return session


# ---------------------------------------------------------------------------
# Helper: create a mock Document row
# ---------------------------------------------------------------------------

def _make_mock_document(
    doc_id=None,
    filename="invoice.pdf",
    status="uploaded",
    document_type=None,
    correlation_id=None,
):
    doc = MagicMock()
    doc.id = doc_id or uuid.uuid4()
    doc.correlation_id = correlation_id or uuid.uuid4()
    doc.filename = filename
    doc.file_size_bytes = 12345
    doc.content_type = "application/pdf"
    doc.storage_path = "/tmp/uploads/test"
    doc.status = status
    doc.document_type = document_type
    doc.checksum = "abc123"
    doc.extracted_data = None
    doc.error_message = None
    doc.retry_count = 0
    doc.created_at = datetime.now(timezone.utc)
    doc.updated_at = datetime.now(timezone.utc)
    doc.processing_started_at = None
    doc.processing_completed_at = None
    return doc


# ---------------------------------------------------------------------------
# Health Endpoint
# ---------------------------------------------------------------------------

class TestHealthEndpoint:
    """Verify the /health endpoint from main.py."""

    def test_health_endpoint_exists(self):
        # The health endpoint is defined in main.py's create_app(), not on
        # the router. We test the router endpoints below. This test
        # confirms that we can at least import and create the app.
        from api.main import create_app
        assert create_app is not None


# ---------------------------------------------------------------------------
# Upload Endpoint
# ---------------------------------------------------------------------------

class TestUploadEndpoint:
    """Verify POST /api/v1/documents/upload."""

    def test_upload_returns_202_with_valid_pdf(self, client, db_session, mock_producer):
        file_content = b"%PDF-1.4 fake pdf content for testing"
        response = client.post(
            "/api/v1/documents/upload",
            files={"file": ("invoice.pdf", io.BytesIO(file_content), "application/pdf")},
        )
        assert response.status_code == 202
        data = response.json()
        assert data["filename"] == "invoice.pdf"
        assert data["status"] == "uploaded"
        assert "document_id" in data
        assert "correlation_id" in data

    def test_upload_rejects_unsupported_content_type(self, client):
        # application/zip is not in _ALLOWED_CONTENT_TYPES
        response = client.post(
            "/api/v1/documents/upload",
            files={"file": ("archive.zip", io.BytesIO(b"PK\x03\x04"), "application/zip")},
        )
        assert response.status_code == 415

    def test_upload_rejects_empty_file(self, client):
        response = client.post(
            "/api/v1/documents/upload",
            files={"file": ("empty.pdf", io.BytesIO(b""), "application/pdf")},
        )
        assert response.status_code == 400

    def test_upload_publishes_kafka_event(self, client, mock_producer):
        file_content = b"%PDF-1.4 test content"
        client.post(
            "/api/v1/documents/upload",
            files={"file": ("test.pdf", io.BytesIO(file_content), "application/pdf")},
        )
        mock_producer.publish.assert_called_once()
        call_args = mock_producer.publish.call_args
        assert call_args.args[0] == "document.uploaded"

    def test_upload_accepts_text_plain(self, client):
        response = client.post(
            "/api/v1/documents/upload",
            files={"file": ("notes.txt", io.BytesIO(b"Some text"), "text/plain")},
        )
        assert response.status_code == 202

    def test_upload_accepts_image_png(self, client):
        # Minimal PNG header bytes
        png_header = b"\x89PNG\r\n\x1a\n" + b"\x00" * 20
        response = client.post(
            "/api/v1/documents/upload",
            files={"file": ("scan.png", io.BytesIO(png_header), "image/png")},
        )
        assert response.status_code == 202


# ---------------------------------------------------------------------------
# Get Document Endpoint
# ---------------------------------------------------------------------------

class TestGetDocumentEndpoint:
    """Verify GET /api/v1/documents/{document_id}."""

    def test_get_document_returns_200(self, client, db_session):
        doc_id = uuid.uuid4()
        mock_doc = _make_mock_document(doc_id=doc_id)

        # Mock the execute result
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_doc
        db_session.execute.return_value = mock_result

        response = client.get(f"/api/v1/documents/{doc_id}")
        assert response.status_code == 200
        data = response.json()
        assert data["document_id"] == str(doc_id)
        assert data["filename"] == "invoice.pdf"

    def test_get_document_returns_404_for_missing(self, client, db_session):
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        db_session.execute.return_value = mock_result

        missing_id = uuid.uuid4()
        response = client.get(f"/api/v1/documents/{missing_id}")
        assert response.status_code == 404


# ---------------------------------------------------------------------------
# List Documents Endpoint
# ---------------------------------------------------------------------------

class TestListDocumentsEndpoint:
    """Verify GET /api/v1/documents with pagination."""

    def test_list_documents_returns_paginated_results(self, client, db_session):
        docs = [_make_mock_document(filename=f"doc{i}.pdf") for i in range(3)]

        # First execute: count query
        mock_count_result = MagicMock()
        mock_count_result.scalar_one.return_value = 3

        # Second execute: data query
        mock_data_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = docs
        mock_data_result.scalars.return_value = mock_scalars

        db_session.execute.side_effect = [mock_count_result, mock_data_result]

        response = client.get("/api/v1/documents?limit=10&offset=0")
        assert response.status_code == 200
        data = response.json()
        assert len(data["documents"]) == 3
        assert data["pagination"]["total"] == 3
        assert data["pagination"]["has_more"] is False

    def test_list_documents_with_status_filter(self, client, db_session):
        mock_count_result = MagicMock()
        mock_count_result.scalar_one.return_value = 0
        mock_data_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = []
        mock_data_result.scalars.return_value = mock_scalars

        db_session.execute.side_effect = [mock_count_result, mock_data_result]

        response = client.get("/api/v1/documents?status=completed")
        assert response.status_code == 200
        assert response.json()["documents"] == []


# ---------------------------------------------------------------------------
# Get Document Events Endpoint
# ---------------------------------------------------------------------------

class TestGetDocumentEventsEndpoint:
    """Verify GET /api/v1/documents/{document_id}/events."""

    def test_get_events_returns_audit_trail(self, client, db_session):
        doc_id = uuid.uuid4()

        # First execute: doc existence check
        mock_count_result = MagicMock()
        mock_count_result.scalar_one.return_value = 1

        # Second execute: events query
        mock_event = MagicMock()
        mock_event.id = uuid.uuid4()
        mock_event.document_id = doc_id
        mock_event.event_type = "document.uploaded"
        mock_event.status = "uploaded"
        mock_event.processor = None
        mock_event.details = None
        mock_event.error_message = None
        mock_event.created_at = datetime.now(timezone.utc)

        mock_events_result = MagicMock()
        mock_scalars = MagicMock()
        mock_scalars.all.return_value = [mock_event]
        mock_events_result.scalars.return_value = mock_scalars

        db_session.execute.side_effect = [mock_count_result, mock_events_result]

        response = client.get(f"/api/v1/documents/{doc_id}/events")
        assert response.status_code == 200
        data = response.json()
        assert data["total"] == 1
        assert data["events"][0]["event_type"] == "document.uploaded"

    def test_get_events_returns_404_for_missing_document(self, client, db_session):
        mock_count_result = MagicMock()
        mock_count_result.scalar_one.return_value = 0
        db_session.execute.return_value = mock_count_result

        missing_id = uuid.uuid4()
        response = client.get(f"/api/v1/documents/{missing_id}/events")
        assert response.status_code == 404


# ---------------------------------------------------------------------------
# Retry Endpoint
# ---------------------------------------------------------------------------

class TestRetryEndpoint:
    """Verify POST /api/v1/documents/{document_id}/retry."""

    def test_retry_resets_failed_document(self, client, db_session, mock_producer):
        doc_id = uuid.uuid4()
        mock_doc = _make_mock_document(doc_id=doc_id, status="failed")
        mock_doc.file_size_bytes = 5000

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_doc
        db_session.execute.return_value = mock_result

        response = client.post(f"/api/v1/documents/{doc_id}/retry")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "uploaded"
        assert data["retry_count"] == 1

    def test_retry_returns_404_for_missing_document(self, client, db_session):
        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = None
        db_session.execute.return_value = mock_result

        missing_id = uuid.uuid4()
        response = client.post(f"/api/v1/documents/{missing_id}/retry")
        assert response.status_code == 404

    def test_retry_returns_409_for_non_failed_document(self, client, db_session):
        doc_id = uuid.uuid4()
        mock_doc = _make_mock_document(doc_id=doc_id, status="completed")

        mock_result = MagicMock()
        mock_result.scalar_one_or_none.return_value = mock_doc
        db_session.execute.return_value = mock_result

        response = client.post(f"/api/v1/documents/{doc_id}/retry")
        assert response.status_code == 409


# ---------------------------------------------------------------------------
# Stats Endpoint
# ---------------------------------------------------------------------------

class TestStatsEndpoint:
    """Verify GET /api/v1/stats."""

    def test_stats_returns_aggregate_data(self, client, db_session):
        # Total count
        mock_total = MagicMock()
        mock_total.scalar_one.return_value = 10

        # Status breakdown
        mock_status = MagicMock()
        mock_status.all.return_value = [
            ("uploaded", 3),
            ("completed", 5),
            ("failed", 2),
        ]

        # Avg processing time
        mock_avg = MagicMock()
        mock_avg.scalar_one_or_none.return_value = 2.5

        # Recent 24h count
        mock_recent = MagicMock()
        mock_recent.scalar_one.return_value = 4

        db_session.execute.side_effect = [
            mock_total,
            mock_status,
            mock_avg,
            mock_recent,
        ]

        response = client.get("/api/v1/stats")
        assert response.status_code == 200
        data = response.json()
        assert data["total_documents"] == 10
        assert len(data["by_status"]) == 3
        assert data["error_rate"] == 0.2  # 2 failed out of 10
