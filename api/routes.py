"""
API route handlers for the Document Processing service.

All endpoints live under ``/api/v1`` and follow REST conventions with proper
HTTP status codes, Pydantic response models, and structured error handling.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, UploadFile, status
from sqlalchemy import case, func, select

from shared.db import Document, ProcessingEvent
from shared.events import DocumentUploaded

from api.dependencies import DbSessionDep, KafkaProducerDep, SettingsDep
from api.schemas import (
    DocumentEventListResponse,
    DocumentEventResponse,
    DocumentListResponse,
    DocumentResponse,
    DocumentSummary,
    DocumentUploadResponse,
    ErrorResponse,
    ExtractedDataResponse,
    PaginationMeta,
    ProcessingStatsResponse,
    RetryResponse,
    StatusCount,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["documents"])

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_ALLOWED_CONTENT_TYPES: set[str] = {
    "application/pdf",
    "image/png",
    "image/jpeg",
    "image/tiff",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "text/plain",
    "text/csv",
}

_MAX_FILE_SIZE_BYTES: int = 50 * 1024 * 1024  # 50 MiB


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _upload_dir(settings: Any) -> Path:
    """Resolve the upload directory, creating it if necessary."""
    base = getattr(settings, "upload_dir", None) or "/tmp/uploads"
    path = Path(base)
    path.mkdir(parents=True, exist_ok=True)
    return path


def _compute_checksum(data: bytes) -> str:
    """Return a SHA-256 hex digest for the given bytes."""
    return hashlib.sha256(data).hexdigest()


def _utcnow() -> datetime:
    """Return the current UTC timestamp (timezone-aware)."""
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# POST /documents/upload
# ---------------------------------------------------------------------------

@router.post(
    "/documents/upload",
    response_model=DocumentUploadResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        400: {"model": ErrorResponse, "description": "Invalid upload payload"},
        413: {"model": ErrorResponse, "description": "File too large"},
        415: {"model": ErrorResponse, "description": "Unsupported media type"},
    },
    summary="Upload a document for processing",
    description=(
        "Accepts a multipart file upload, persists the file to local or "
        "remote storage, creates a metadata record in Postgres, and publishes "
        "a ``document.uploaded`` event to Kafka."
    ),
)
async def upload_document(
    file: UploadFile,
    db: DbSessionDep,
    producer: KafkaProducerDep,
    settings: SettingsDep,
) -> DocumentUploadResponse:
    """Ingest a new document into the processing pipeline."""

    # --- Validate content type ------------------------------------------------
    content_type = file.content_type or "application/octet-stream"
    if content_type not in _ALLOWED_CONTENT_TYPES:
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail=f"Content type '{content_type}' is not supported. "
                   f"Accepted types: {', '.join(sorted(_ALLOWED_CONTENT_TYPES))}",
        )

    # --- Read and validate size -----------------------------------------------
    file_bytes = await file.read()
    file_size = len(file_bytes)

    if file_size == 0:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Uploaded file is empty.",
        )

    if file_size > _MAX_FILE_SIZE_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"File exceeds maximum allowed size of {_MAX_FILE_SIZE_BYTES} bytes.",
        )

    # --- Persist file to disk -------------------------------------------------
    document_id = uuid.uuid4()
    correlation_id = uuid.uuid4()
    filename = file.filename or "unnamed"
    checksum = _compute_checksum(file_bytes)

    upload_path = _upload_dir(settings) / str(document_id)
    upload_path.write_bytes(file_bytes)

    storage_path = str(upload_path)
    now = _utcnow()

    # --- Create database record -----------------------------------------------
    doc = Document(
        id=str(document_id),
        correlation_id=str(correlation_id),
        filename=filename,
        file_size=file_size,
        content_type=content_type,
        storage_path=storage_path,
        processing_status="UPLOADED",
        created_at=now,
        updated_at=now,
    )
    db.add(doc)
    await db.flush()  # ensure ID is assigned before event publish

    # --- Publish Kafka event --------------------------------------------------
    event = DocumentUploaded(
        document_id=document_id,
        correlation_id=correlation_id,
        filename=filename,
        content_type=content_type,
        file_size=file_size,
        storage_path=storage_path,
        uploaded_by="api-upload",
    )
    await asyncio.to_thread(producer.publish, "document.uploaded", event)

    logger.info(
        "Document uploaded: document_id=%s correlation_id=%s filename=%s size=%d",
        document_id, correlation_id, filename, file_size,
    )

    return DocumentUploadResponse(
        document_id=document_id,
        correlation_id=correlation_id,
        filename=filename,
        file_size=file_size,
        content_type=content_type,
        processing_status="UPLOADED",
        created_at=now,
    )


# ---------------------------------------------------------------------------
# GET /documents/{document_id}
# ---------------------------------------------------------------------------

@router.get(
    "/documents/{document_id}",
    response_model=DocumentResponse,
    responses={404: {"model": ErrorResponse}},
    summary="Get document details",
    description="Returns full document metadata, processing status, and any extracted data.",
)
async def get_document(
    document_id: uuid.UUID,
    db: DbSessionDep,
) -> DocumentResponse:
    """Retrieve a single document by its unique identifier."""

    result = await db.execute(select(Document).where(Document.id == document_id))
    doc = result.scalar_one_or_none()

    if doc is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Document '{document_id}' not found.",
        )

    extracted = None
    if getattr(doc, "extracted_data", None):
        extracted = ExtractedDataResponse(
            fields=doc.extracted_data.get("fields", {}),
            confidence=doc.extracted_data.get("confidence"),
            model_version=doc.extracted_data.get("model_version"),
        )

    return DocumentResponse(
        document_id=doc.id,
        correlation_id=doc.correlation_id,
        filename=doc.filename,
        file_size=doc.file_size,
        content_type=doc.content_type,
        processing_status=doc.processing_status,
        document_type=getattr(doc, "document_type", None),
        storage_path=doc.storage_path,
        extracted_data=extracted,
        error_message=getattr(doc, "error_message", None),
        retry_count=getattr(doc, "retry_count", 0),
        created_at=doc.created_at,
        updated_at=doc.updated_at,
        processed_at=doc.processed_at,
    )


# ---------------------------------------------------------------------------
# GET /documents
# ---------------------------------------------------------------------------

@router.get(
    "/documents",
    response_model=DocumentListResponse,
    summary="List documents",
    description="Returns a paginated list of documents with optional status and type filters.",
)
async def list_documents(
    db: DbSessionDep,
    limit: int = Query(default=20, ge=1, le=100, description="Page size"),
    offset: int = Query(default=0, ge=0, description="Number of records to skip"),
    status_filter: str | None = Query(
        default=None, alias="status", description="Filter by processing status"
    ),
    document_type: str | None = Query(
        default=None, description="Filter by classified document type"
    ),
) -> DocumentListResponse:
    """List documents with pagination and optional filters."""

    query = select(Document)

    if status_filter:
        query = query.where(Document.processing_status == status_filter)
    if document_type:
        query = query.where(Document.document_type == document_type)

    # Total count (with filters applied)
    count_query = select(func.count()).select_from(query.subquery())
    total = (await db.execute(count_query)).scalar_one()

    # Fetch page
    query = query.order_by(Document.created_at.desc()).limit(limit).offset(offset)
    result = await db.execute(query)
    docs = result.scalars().all()

    return DocumentListResponse(
        documents=[
            DocumentSummary(
                document_id=d.id,
                filename=d.filename,
                processing_status=d.processing_status,
                document_type=getattr(d, "document_type", None),
                created_at=d.created_at,
                updated_at=d.updated_at,
            )
            for d in docs
        ],
        pagination=PaginationMeta(
            total=total,
            limit=limit,
            offset=offset,
            has_more=(offset + limit) < total,
        ),
    )


# ---------------------------------------------------------------------------
# GET /documents/{document_id}/events
# ---------------------------------------------------------------------------

@router.get(
    "/documents/{document_id}/events",
    response_model=DocumentEventListResponse,
    responses={404: {"model": ErrorResponse}},
    summary="Get document processing events",
    description="Returns the ordered audit trail of processing events for a document.",
)
async def get_document_events(
    document_id: uuid.UUID,
    db: DbSessionDep,
) -> DocumentEventListResponse:
    """Return the full processing event history (audit trail) for a document."""

    # Verify document exists
    doc_exists = await db.execute(
        select(func.count()).where(Document.id == document_id)
    )
    if doc_exists.scalar_one() == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Document '{document_id}' not found.",
        )

    result = await db.execute(
        select(ProcessingEvent)
        .where(ProcessingEvent.document_id == document_id)
        .order_by(ProcessingEvent.created_at.asc())
    )
    events = result.scalars().all()

    return DocumentEventListResponse(
        document_id=document_id,
        events=[
            DocumentEventResponse(
                event_id=e.id,
                document_id=e.document_id,
                event_type=e.event_type,
                published=e.published,
                event_data=e.event_data,
                created_at=e.created_at,
            )
            for e in events
        ],
        total=len(events),
    )


# ---------------------------------------------------------------------------
# POST /documents/{document_id}/retry
# ---------------------------------------------------------------------------

@router.post(
    "/documents/{document_id}/retry",
    response_model=RetryResponse,
    responses={
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse, "description": "Document is not in a retryable state"},
    },
    summary="Retry failed document processing",
    description="Re-publishes the upload event for a document that previously failed processing.",
)
async def retry_document(
    document_id: uuid.UUID,
    db: DbSessionDep,
    producer: KafkaProducerDep,
) -> RetryResponse:
    """Reset a failed document and re-publish it for processing."""

    result = await db.execute(select(Document).where(Document.id == document_id))
    doc = result.scalar_one_or_none()

    if doc is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Document '{document_id}' not found.",
        )

    retryable_statuses = {"FAILED"}
    if doc.processing_status not in retryable_statuses:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Document is in '{doc.processing_status}' state and cannot be retried. "
                   f"Only documents in {retryable_statuses} states are retryable.",
        )

    # Reset state
    now = _utcnow()
    doc.processing_status = "UPLOADED"
    doc.updated_at = now

    new_correlation_id = uuid.uuid4()
    doc.correlation_id = str(new_correlation_id)

    await db.flush()

    # Re-publish upload event
    event = DocumentUploaded(
        document_id=doc.id,
        correlation_id=new_correlation_id,
        filename=doc.filename,
        content_type=doc.content_type,
        file_size=doc.file_size,
        storage_path=doc.storage_path,
        uploaded_by="api-retry",
    )
    await asyncio.to_thread(producer.publish, "document.uploaded", event)

    logger.info(
        "Document retry initiated: document_id=%s correlation_id=%s",
        doc.id, new_correlation_id,
    )

    return RetryResponse(
        document_id=doc.id,
        correlation_id=new_correlation_id,
        processing_status="UPLOADED",
        retry_count=getattr(doc, "retry_count", 0) or 0,
    )


# ---------------------------------------------------------------------------
# GET /stats
# ---------------------------------------------------------------------------

@router.get(
    "/stats",
    response_model=ProcessingStatsResponse,
    summary="Get processing statistics",
    description="Returns aggregate statistics: document counts by status, average processing time, and error rate.",
)
async def get_processing_stats(
    db: DbSessionDep,
) -> ProcessingStatsResponse:
    """Compute and return aggregate processing statistics."""

    # Total count
    total = (await db.execute(select(func.count(Document.id)))).scalar_one()

    # Counts by status
    status_rows = (
        await db.execute(
            select(Document.processing_status, func.count(Document.id))
            .group_by(Document.processing_status)
        )
    ).all()

    by_status = [StatusCount(status=row[0], count=row[1]) for row in status_rows]

    # Average processing time (for completed documents)
    avg_time = None
    try:
        avg_result = await db.execute(
            select(
                func.avg(
                    func.extract("epoch", Document.processed_at)
                    - func.extract("epoch", Document.created_at)
                )
            ).where(
                Document.processed_at.isnot(None),
            )
        )
        raw_avg = avg_result.scalar_one_or_none()
        if raw_avg is not None:
            avg_time = round(float(raw_avg), 2)
    except Exception:
        # Column may not exist yet; degrade gracefully
        logger.debug("Could not compute avg processing time", exc_info=True)

    # Documents in last 24 hours
    cutoff = _utcnow() - timedelta(hours=24)
    recent_count = (
        await db.execute(
            select(func.count(Document.id)).where(Document.created_at >= cutoff)
        )
    ).scalar_one()

    # Error rate
    error_count = sum(s.count for s in by_status if s.status in {"FAILED"})
    error_rate = round(error_count / total, 4) if total > 0 else 0.0

    return ProcessingStatsResponse(
        total_documents=total,
        by_status=by_status,
        avg_processing_time_seconds=avg_time,
        documents_last_24h=recent_count,
        error_rate=error_rate,
    )
