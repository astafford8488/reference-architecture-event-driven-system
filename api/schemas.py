"""
Pydantic v2 request/response models for the Document Processing API.

All API-facing data contracts are defined here to maintain a clean separation
between internal domain models and the external HTTP interface.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

class HealthComponentStatus(BaseModel):
    """Health status of an individual infrastructure component."""

    model_config = ConfigDict(frozen=True)

    status: str = Field(..., examples=["healthy", "degraded", "unavailable"])
    latency_ms: float | None = Field(None, description="Round-trip check latency in milliseconds")
    details: str | None = None


class HealthResponse(BaseModel):
    """Aggregate health check response."""

    model_config = ConfigDict(frozen=True)

    status: str = Field(..., examples=["healthy", "degraded", "unhealthy"])
    version: str
    timestamp: datetime
    components: dict[str, HealthComponentStatus]


# ---------------------------------------------------------------------------
# Error
# ---------------------------------------------------------------------------

class ErrorResponse(BaseModel):
    """Standardised error envelope returned for all non-2xx responses."""

    model_config = ConfigDict(frozen=True)

    error: str = Field(..., description="Machine-readable error code")
    message: str = Field(..., description="Human-readable explanation")
    details: dict[str, Any] | None = Field(None, description="Additional context")
    correlation_id: str | None = Field(None, description="Request correlation ID for tracing")


# ---------------------------------------------------------------------------
# Document Upload
# ---------------------------------------------------------------------------

class DocumentUploadResponse(BaseModel):
    """Response returned after a successful document upload."""

    model_config = ConfigDict(frozen=True)

    document_id: UUID
    correlation_id: UUID
    filename: str
    file_size: int
    content_type: str
    processing_status: str = Field(..., examples=["UPLOADED"])
    created_at: datetime
    message: str = Field(default="Document accepted for processing")


# ---------------------------------------------------------------------------
# Document Detail
# ---------------------------------------------------------------------------

class ExtractedDataResponse(BaseModel):
    """Structured data extracted from the document by downstream workers."""

    model_config = ConfigDict(frozen=True)

    fields: dict[str, Any] = Field(default_factory=dict)
    confidence: float | None = Field(None, ge=0.0, le=1.0)
    model_version: str | None = None


class DocumentResponse(BaseModel):
    """Full document detail including processing results."""

    model_config = ConfigDict(frozen=True)

    document_id: UUID
    correlation_id: UUID
    filename: str
    file_size: int
    content_type: str
    processing_status: str
    document_type: str | None = None
    storage_path: str | None = None
    extracted_data: ExtractedDataResponse | None = None
    error_message: str | None = None
    retry_count: int = 0
    created_at: datetime
    updated_at: datetime
    processed_at: datetime | None = None


# ---------------------------------------------------------------------------
# Document List (paginated)
# ---------------------------------------------------------------------------

class DocumentSummary(BaseModel):
    """Lightweight document representation used in list responses."""

    model_config = ConfigDict(frozen=True)

    document_id: UUID
    filename: str
    processing_status: str
    document_type: str | None = None
    created_at: datetime
    updated_at: datetime


class PaginationMeta(BaseModel):
    """Pagination metadata included in list responses."""

    model_config = ConfigDict(frozen=True)

    total: int
    limit: int
    offset: int
    has_more: bool


class DocumentListResponse(BaseModel):
    """Paginated list of documents."""

    model_config = ConfigDict(frozen=True)

    documents: list[DocumentSummary]
    pagination: PaginationMeta


# ---------------------------------------------------------------------------
# Processing Events (audit trail)
# ---------------------------------------------------------------------------

class DocumentEventResponse(BaseModel):
    """Single processing event in a document's audit trail."""

    model_config = ConfigDict(frozen=True)

    event_id: UUID
    document_id: UUID
    event_type: str
    published: bool
    event_data: dict[str, Any] | None = None
    created_at: datetime


class DocumentEventListResponse(BaseModel):
    """Ordered list of processing events for a document."""

    model_config = ConfigDict(frozen=True)

    document_id: UUID
    events: list[DocumentEventResponse]
    total: int


# ---------------------------------------------------------------------------
# Processing Statistics
# ---------------------------------------------------------------------------

class StatusCount(BaseModel):
    """Count of documents in a given status."""

    model_config = ConfigDict(frozen=True)

    status: str
    count: int


class ProcessingStatsResponse(BaseModel):
    """Aggregate processing statistics across all documents."""

    model_config = ConfigDict(frozen=True)

    total_documents: int
    by_status: list[StatusCount]
    avg_processing_time_seconds: float | None = Field(
        None, description="Mean wall-clock processing duration"
    )
    documents_last_24h: int
    error_rate: float | None = Field(
        None, ge=0.0, le=1.0, description="Fraction of documents that ended in error"
    )


# ---------------------------------------------------------------------------
# Retry
# ---------------------------------------------------------------------------

class RetryResponse(BaseModel):
    """Response returned when a document retry is initiated."""

    model_config = ConfigDict(frozen=True)

    document_id: UUID
    correlation_id: UUID
    processing_status: str = Field(..., examples=["UPLOADED"])
    retry_count: int
    message: str = Field(default="Document resubmitted for processing")
