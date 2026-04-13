"""
Canonical event schemas for the document processing pipeline.

Every state transition in the pipeline is represented as an immutable event.
Events are serialized to JSON for Kafka transport and persisted in the
processing_events outbox table for guaranteed delivery.

All events share a common envelope (BaseEvent) and carry a typed payload
specific to the pipeline stage that produced them.
"""

from __future__ import annotations

import enum
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


# ── Enums ────────────────────────────────────────────────────────────────────


class DocumentType(str, enum.Enum):
    """Classification categories for incoming documents."""

    INVOICE = "INVOICE"
    CONTRACT = "CONTRACT"
    RECEIPT = "RECEIPT"
    REPORT = "REPORT"
    OTHER = "OTHER"


# ── Base Event ───────────────────────────────────────────────────────────────


class BaseEvent(BaseModel):
    """Common envelope shared by every pipeline event.

    Attributes:
        event_id: Globally unique identifier for this event instance.
        event_type: Machine-readable event name (e.g. ``document.uploaded``).
        timestamp: UTC time the event was created.
        correlation_id: Tracks a single document through the entire pipeline,
            enabling end-to-end tracing and log correlation.
    """

    event_id: UUID = Field(default_factory=uuid4, description="Unique event identifier.")
    event_type: str = Field(..., description="Dot-delimited event type string.")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of event creation.",
    )
    correlation_id: UUID = Field(
        ...,
        description="Correlation ID linking all events for a single document.",
    )
    document_id: Optional[UUID] = Field(
        default=None,
        description="Database primary key of the document being processed.",
    )

    model_config = {
        "json_encoders": {UUID: str, datetime: lambda v: v.isoformat()},
        "frozen": True,
    }


# ── Stage-Specific Events ───────────────────────────────────────────────────


class DocumentUploaded(BaseEvent):
    """Emitted by the API gateway when a new document is received.

    This is the entry-point event that triggers the classification worker.
    """

    event_type: str = Field(default="document.uploaded", frozen=True)

    # Payload
    filename: str = Field(..., description="Original filename as submitted by the user.")
    file_size: int = Field(..., ge=0, description="File size in bytes.")
    content_type: str = Field(..., description="MIME type (e.g. application/pdf).")
    storage_path: str = Field(..., description="Object store path or local FS path.")
    uploaded_by: str = Field(..., description="User or API key that initiated the upload.")


class DocumentClassified(BaseEvent):
    """Emitted by the classification worker after LLM-based document typing."""

    event_type: str = Field(default="document.classified", frozen=True)

    # Payload
    document_type: DocumentType = Field(..., description="Predicted document category.")
    confidence: float = Field(
        ..., ge=0.0, le=1.0, description="Model confidence score (0-1)."
    )
    model_used: str = Field(..., description="LLM model identifier used for classification.")
    reasoning: str = Field(default="", description="LLM reasoning for the classification.")
    storage_path: str = Field(default="", description="Object store path for the document.")


class DocumentExtracted(BaseEvent):
    """Emitted by the extraction worker after structured data extraction."""

    event_type: str = Field(default="document.extracted", frozen=True)

    # Payload
    extracted_fields: dict[str, Any] = Field(
        default_factory=dict,
        description="Key-value pairs of extracted structured data.",
    )
    raw_text: str = Field(default="", description="Full OCR / parsed text content.")
    model_used: str = Field(..., description="LLM model identifier used for extraction.")
    document_type: str = Field(default="", description="Document type passed from classification.")


class DocumentValidated(BaseEvent):
    """Emitted by the validation worker after business-rule checks."""

    event_type: str = Field(default="document.validated", frozen=True)

    # Payload
    is_valid: bool = Field(..., description="Whether the document passed all validations.")
    validation_errors: list[str] = Field(
        default_factory=list,
        description="Human-readable validation error messages.",
    )
    validated_fields: dict[str, Any] = Field(
        default_factory=dict,
        description="Fields after validation/normalization.",
    )
    document_type: str = Field(default="", description="Document type passed from prior stages.")


class DocumentFailed(BaseEvent):
    """Emitted when any stage encounters an unrecoverable error.

    Published to the dead-letter queue for manual inspection or automated retry.
    """

    event_type: str = Field(default="document.failed", frozen=True)

    # Payload
    stage: str = Field(..., description="Pipeline stage where the failure occurred.")
    error_message: str = Field(..., description="Human-readable error description.")
    retry_count: int = Field(default=0, ge=0, description="Number of retries attempted.")
    max_retries: int = Field(default=3, ge=0, description="Maximum retries allowed.")


class DocumentProcessed(BaseEvent):
    """Terminal event emitted after successful validation and storage.

    Carries the complete accumulated data from all prior stages.
    """

    event_type: str = Field(default="document.processed", frozen=True)

    # Payload — aggregated from upstream events
    filename: str = Field(..., description="Original filename.")
    document_type: DocumentType = Field(..., description="Classified document type.")
    extracted_fields: dict[str, Any] = Field(
        default_factory=dict, description="Final extracted data."
    )
    validation_errors: list[str] = Field(
        default_factory=list, description="Any non-fatal validation warnings."
    )
    storage_path: str = Field(..., description="Permanent storage location.")
    is_valid: bool = Field(default=True, description="Whether the document passed validation.")
    processed_at: Optional[datetime] = Field(
        default=None, description="Timestamp when processing completed."
    )
    processing_duration_ms: Optional[int] = Field(
        default=None, description="Total processing time in milliseconds."
    )


# ── Event Registry ──────────────────────────────────────────────────────────

#: Maps event_type strings to their Pydantic model classes for deserialization.
EVENT_REGISTRY: dict[str, type[BaseEvent]] = {
    "document.uploaded": DocumentUploaded,
    "document.classified": DocumentClassified,
    "document.extracted": DocumentExtracted,
    "document.validated": DocumentValidated,
    "document.failed": DocumentFailed,
    "document.processed": DocumentProcessed,
}


def deserialize_event(data: dict[str, Any]) -> BaseEvent:
    """Reconstruct a typed event from a raw dictionary (e.g. JSON payload).

    Args:
        data: Dictionary containing at minimum an ``event_type`` key.

    Returns:
        The appropriate BaseEvent subclass instance.

    Raises:
        ValueError: If ``event_type`` is missing or unrecognized.
    """
    event_type = data.get("event_type")
    if not event_type or event_type not in EVENT_REGISTRY:
        raise ValueError(
            f"Unknown or missing event_type: {event_type!r}. "
            f"Known types: {list(EVENT_REGISTRY.keys())}"
        )
    return EVENT_REGISTRY[event_type].model_validate(data)
