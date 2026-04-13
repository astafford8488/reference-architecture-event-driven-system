"""
Centralized configuration management via Pydantic Settings.

All service configuration is driven by environment variables with sensible
defaults for local development. Production deployments override these through
container environment, .env files, or secret managers.
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    """Application-wide settings loaded from environment variables.

    Supports `.env` files via Pydantic Settings' built-in dotenv integration.
    Prefix-free variable names keep the configuration ergonomic across
    docker-compose, Kubernetes ConfigMaps, and local development.
    """

    # ── Kafka ────────────────────────────────────────────────────────────
    KAFKA_BOOTSTRAP_SERVERS: str = Field(
        default="localhost:9092",
        description="Comma-separated list of Kafka broker addresses.",
    )

    # ── PostgreSQL ───────────────────────────────────────────────────────
    POSTGRES_URL: str = Field(
        default="postgresql://postgres:postgres@localhost:5432/docprocess",
        description="Async-compatible PostgreSQL connection string.",
    )

    # ── LLM Provider ─────────────────────────────────────────────────────
    OPENAI_API_KEY: Optional[str] = Field(
        default=None,
        description="OpenAI API key. Required when LLM_PROVIDER is 'openai'.",
    )
    OLLAMA_BASE_URL: str = Field(
        default="http://localhost:11434",
        description="Base URL for the Ollama inference server.",
    )
    LLM_PROVIDER: Literal["openai", "ollama"] = Field(
        default="openai",
        description="Which LLM backend to use for classification and extraction.",
    )
    LLM_MODEL: str = Field(
        default="gpt-4o-mini",
        description="Model identifier passed to the chosen LLM provider.",
    )

    # ── Integrations ─────────────────────────────────────────────────────
    WEBHOOK_URL: Optional[str] = Field(
        default=None,
        description="Optional webhook endpoint for completion notifications.",
    )
    S3_BUCKET: Optional[str] = Field(
        default=None,
        description="S3 bucket name for document storage. Falls back to local FS if unset.",
    )

    # ── Observability ────────────────────────────────────────────────────
    OTEL_EXPORTER_ENDPOINT: str = Field(
        default="http://localhost:4317",
        description="OpenTelemetry Collector gRPC endpoint.",
    )
    LOG_LEVEL: str = Field(
        default="INFO",
        description="Root log level (DEBUG, INFO, WARNING, ERROR, CRITICAL).",
    )

    # ── API Server ───────────────────────────────────────────────────────
    API_PORT: int = Field(
        default=8000,
        description="Port the FastAPI gateway listens on.",
    )

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "case_sensitive": True,
    }

    @property
    def async_postgres_url(self) -> str:
        """Return the connection string with the asyncpg driver."""
        url = self.POSTGRES_URL
        if url.startswith("postgresql://"):
            return url.replace("postgresql://", "postgresql+asyncpg://", 1)
        return url
