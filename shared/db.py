"""
SQLAlchemy async database models and session management.

Defines two core tables:

- **documents**: Tracks each document's lifecycle from upload through
  classification, extraction, validation, and final storage.
- **processing_events**: Implements the transactional outbox pattern —
  events are written atomically alongside domain state changes, then
  published to Kafka by a separate relay process.

Usage::

    from shared.db import init_db, get_session, Document

    await init_db(settings)

    async with get_session() as session:
        doc = Document(filename="invoice.pdf", ...)
        session.add(doc)
        await session.commit()
"""

from __future__ import annotations

import enum
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from typing import Any, AsyncGenerator, Optional
from uuid import uuid4

from sqlalchemy import (
    Boolean,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    create_engine as create_sync_engine,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, relationship

from shared.config import Settings


# ── Enums ────────────────────────────────────────────────────────────────────


class ProcessingStatus(str, enum.Enum):
    """Tracks a document's position in the processing pipeline."""

    UPLOADED = "UPLOADED"
    CLASSIFYING = "CLASSIFYING"
    EXTRACTING = "EXTRACTING"
    VALIDATING = "VALIDATING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


# ── Base ─────────────────────────────────────────────────────────────────────


class Base(DeclarativeBase):
    """Declarative base with PostgreSQL-specific type mappings."""

    type_annotation_map = {
        dict[str, Any]: JSONB,
    }


# ── Document Model ───────────────────────────────────────────────────────────


class Document(Base):
    """Represents a document flowing through the processing pipeline.

    Each document progresses through a series of states tracked by
    ``processing_status``. Extracted data and validation results are
    stored as JSONB for schema-flexible querying.
    """

    __tablename__ = "documents"

    id: Mapped[str] = mapped_column(
        UUID(as_uuid=False),
        primary_key=True,
        default=lambda: str(uuid4()),
        doc="Primary key (UUID v4).",
    )
    filename: Mapped[str] = mapped_column(
        String(512), nullable=False, doc="Original uploaded filename."
    )
    content_type: Mapped[str] = mapped_column(
        String(128), nullable=False, doc="MIME type (e.g. application/pdf)."
    )
    file_size: Mapped[int] = mapped_column(
        Integer, nullable=False, doc="File size in bytes."
    )
    storage_path: Mapped[str] = mapped_column(
        String(1024), nullable=False, doc="Object store or filesystem path."
    )

    # Classification
    document_type: Mapped[Optional[str]] = mapped_column(
        String(64), nullable=True, doc="Classified document type."
    )

    # Extraction
    extracted_data: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True, doc="Structured fields extracted by the LLM."
    )

    # Validation
    validation_status: Mapped[Optional[str]] = mapped_column(
        String(32), nullable=True, doc="VALID or INVALID."
    )
    validation_errors: Mapped[Optional[dict[str, Any]]] = mapped_column(
        JSONB, nullable=True, doc="List of validation error messages."
    )

    # Pipeline state
    processing_status: Mapped[str] = mapped_column(
        Enum(ProcessingStatus, name="processing_status_enum", create_constraint=True),
        nullable=False,
        default=ProcessingStatus.UPLOADED,
        doc="Current pipeline stage.",
    )

    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        doc="Row creation time.",
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        doc="Last modification time.",
    )
    processed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        doc="Timestamp when processing completed (success or failure).",
    )

    # Retry / error tracking
    retry_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, doc="Number of processing retries attempted."
    )
    error_message: Mapped[Optional[str]] = mapped_column(
        String(2048), nullable=True, doc="Last error message if processing failed."
    )

    # Extraction extras
    raw_text: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True, doc="Full OCR / parsed text content."
    )
    confidence_score: Mapped[Optional[float]] = mapped_column(
        nullable=True, doc="Classification confidence score (0-1)."
    )

    # Tracing
    correlation_id: Mapped[str] = mapped_column(
        UUID(as_uuid=False),
        nullable=False,
        index=True,
        doc="Correlation ID for end-to-end tracing.",
    )

    # Relationships
    events: Mapped[list["ProcessingEvent"]] = relationship(
        "ProcessingEvent",
        back_populates="document",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    def __repr__(self) -> str:
        return (
            f"<Document id={self.id!r} filename={self.filename!r} "
            f"status={self.processing_status!r}>"
        )


# ── Processing Event (Outbox) ───────────────────────────────────────────────


class ProcessingEvent(Base):
    """Transactional outbox entry for reliable event publishing.

    Events are inserted in the same transaction as domain state changes.
    A separate outbox relay polls for ``published=False`` rows, publishes
    them to Kafka, and marks them as published.
    """

    __tablename__ = "processing_events"

    id: Mapped[str] = mapped_column(
        UUID(as_uuid=False),
        primary_key=True,
        default=lambda: str(uuid4()),
        doc="Primary key (UUID v4).",
    )
    document_id: Mapped[str] = mapped_column(
        UUID(as_uuid=False),
        ForeignKey("documents.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
        doc="FK to the parent document.",
    )
    event_type: Mapped[str] = mapped_column(
        String(128), nullable=False, index=True, doc="Event type identifier."
    )
    event_data: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, doc="Full serialized event payload."
    )
    published: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, index=True, doc="Whether published to Kafka."
    )
    correlation_id: Mapped[Optional[str]] = mapped_column(
        UUID(as_uuid=False), nullable=True, doc="Correlation ID for tracing."
    )
    worker_name: Mapped[Optional[str]] = mapped_column(
        String(128), nullable=True, doc="Name of the worker that produced this event."
    )
    status: Mapped[Optional[str]] = mapped_column(
        String(64), nullable=True, doc="Processing status at time of event."
    )
    error_message: Mapped[Optional[str]] = mapped_column(
        String(2048), nullable=True, doc="Error message if the event represents a failure."
    )
    duration_ms: Mapped[Optional[int]] = mapped_column(
        Integer, nullable=True, doc="Processing duration in milliseconds."
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        doc="Row creation time.",
    )

    # Relationships
    document: Mapped["Document"] = relationship(
        "Document", back_populates="events"
    )

    def __repr__(self) -> str:
        return (
            f"<ProcessingEvent id={self.id!r} type={self.event_type!r} "
            f"published={self.published!r}>"
        )


# ── Engine & Session Management ──────────────────────────────────────────────

_engine: Optional[AsyncEngine] = None
_session_factory: Optional[async_sessionmaker[AsyncSession]] = None


def get_engine(settings: Optional[Settings] = None) -> AsyncEngine:
    """Return (and lazily create) the global async engine.

    Args:
        settings: Application settings. Required on first call.

    Returns:
        The shared :class:`AsyncEngine` instance.
    """
    global _engine

    if _engine is None:
        if settings is None:
            settings = Settings()

        _engine = create_async_engine(
            settings.async_postgres_url,
            echo=False,
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
            pool_recycle=300,
        )

    return _engine


def _get_session_factory(settings: Optional[Settings] = None) -> async_sessionmaker[AsyncSession]:
    """Return (and lazily create) the session factory."""
    global _session_factory

    if _session_factory is None:
        engine = get_engine(settings)
        _session_factory = async_sessionmaker(
            engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )

    return _session_factory


@asynccontextmanager
async def get_session(
    settings: Optional[Settings] = None,
) -> AsyncGenerator[AsyncSession, None]:
    """Provide a transactional async session scope.

    Commits on clean exit, rolls back on exception.

    Usage::

        async with get_session() as session:
            session.add(doc)
            await session.commit()
    """
    factory = _get_session_factory(settings)
    async with factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


async def init_db(settings: Optional[Settings] = None) -> None:
    """Create all tables if they do not exist.

    Safe to call multiple times — uses ``CREATE TABLE IF NOT EXISTS``.

    Args:
        settings: Application settings. Uses defaults if not provided.
    """
    engine = get_engine(settings)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


# ── Synchronous Engine & Session Management ─────────────────────────────────

_sync_engine = None
_sync_session_factory = None


def get_sync_engine(settings: Optional[Settings] = None):
    """Return (and lazily create) the global synchronous engine.

    Uses the plain ``postgresql://`` URL (no asyncpg driver).
    """
    global _sync_engine
    if _sync_engine is None:
        s = settings or Settings()
        _sync_engine = create_sync_engine(s.POSTGRES_URL, pool_pre_ping=True, pool_size=5)
    return _sync_engine


@contextmanager
def get_sync_session(settings: Optional[Settings] = None):
    """Provide a transactional synchronous session scope.

    Commits on clean exit, rolls back on exception.
    """
    engine = get_sync_engine(settings)
    session = Session(engine)
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def init_sync_db(settings: Optional[Settings] = None) -> None:
    """Create all tables synchronously if they do not exist."""
    engine = get_sync_engine(settings)
    Base.metadata.create_all(engine)
