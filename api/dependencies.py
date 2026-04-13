"""
FastAPI dependency injection providers.

Centralises access to shared infrastructure — database sessions, Kafka
producers, and application settings — so route handlers stay thin and testable.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from shared.config import Settings
from shared.kafka_utils import EventProducer


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

def get_settings(request: Request) -> Settings:
    """Return the application-wide ``Settings`` instance stored on ``app.state``."""
    return request.app.state.settings  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Database session
# ---------------------------------------------------------------------------

async def get_db_session(
    request: Request,
) -> AsyncGenerator[AsyncSession, None]:
    """Yield a scoped SQLAlchemy async session, rolling back on unhandled errors."""
    session_factory = request.app.state.db_session_factory
    async with session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


# ---------------------------------------------------------------------------
# Kafka producer
# ---------------------------------------------------------------------------

def get_kafka_producer(request: Request) -> EventProducer:
    """Return the shared Kafka ``EventProducer`` stored on ``app.state``."""
    return request.app.state.kafka_producer  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Annotated shortcuts for cleaner route signatures
# ---------------------------------------------------------------------------

SettingsDep = Annotated[Settings, Depends(get_settings)]
DbSessionDep = Annotated[AsyncSession, Depends(get_db_session)]
KafkaProducerDep = Annotated[EventProducer, Depends(get_kafka_producer)]
