"""
Shared package for the Intelligent Document Processing Pipeline.

Provides common configuration, event schemas, Kafka utilities, LLM adapters,
database models, and observability infrastructure used across all services.
"""

from shared.config import Settings
from shared.events import (
    DocumentClassified,
    DocumentExtracted,
    DocumentFailed,
    DocumentProcessed,
    DocumentType,
    DocumentUploaded,
    DocumentValidated,
)
from shared.kafka_utils import EventConsumer, EventProducer, create_topics
from shared.llm_adapter import LLMAdapter, create_llm_adapter
from shared.db import Document, ProcessingEvent, get_engine, get_session, init_db
from shared.observability import setup_logging, setup_metrics, setup_tracing

__all__ = [
    # Config
    "Settings",
    # Events
    "DocumentType",
    "DocumentUploaded",
    "DocumentClassified",
    "DocumentExtracted",
    "DocumentValidated",
    "DocumentFailed",
    "DocumentProcessed",
    # Kafka
    "EventProducer",
    "EventConsumer",
    "create_topics",
    # LLM
    "LLMAdapter",
    "create_llm_adapter",
    # Database
    "Document",
    "ProcessingEvent",
    "get_engine",
    "get_session",
    "init_db",
    # Observability
    "setup_tracing",
    "setup_metrics",
    "setup_logging",
]
