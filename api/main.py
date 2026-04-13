"""
FastAPI application entrypoint for the Document Processing API.

Manages the full application lifecycle — database initialisation, Kafka
producer bootstrap, OpenTelemetry tracing, and Prometheus metrics — via
an async lifespan context manager.
"""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from shared.config import Settings
from shared.db import get_engine, get_session, init_db
from shared.kafka_utils import EventProducer
from shared.observability import setup_logging, setup_metrics, setup_tracing

from api.routes import router
from api.schemas import ErrorResponse, HealthComponentStatus, HealthResponse

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Application metadata
# ---------------------------------------------------------------------------

_API_TITLE = "Document Processing API"
_API_DESCRIPTION = (
    "Event-driven Intelligent Document Processing pipeline gateway. "
    "Upload documents, track processing status, and retrieve extracted data "
    "through a unified RESTful interface."
)
_API_VERSION = "1.0.0"


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Initialise shared infrastructure on startup and tear it down on shutdown."""

    settings = Settings()
    app.state.settings = settings

    # Observability -----------------------------------------------------------
    setup_logging("api-service", settings)
    setup_tracing("api-service", settings)
    setup_metrics("api-service", settings)
    logger.info("Observability stack initialised")

    # Database ----------------------------------------------------------------
    await init_db(settings)
    logger.info("Database connection pool ready")

    # Kafka producer ----------------------------------------------------------
    producer = EventProducer(settings)
    app.state.kafka_producer = producer
    logger.info("Kafka producer connected")

    yield

    # Shutdown ----------------------------------------------------------------
    logger.info("Shutting down API service...")
    producer.close()
    engine = get_engine()
    await engine.dispose()
    logger.info("Cleanup complete")


# ---------------------------------------------------------------------------
# Application factory
# ---------------------------------------------------------------------------

def create_app() -> FastAPI:
    """Build and return the configured FastAPI application instance."""

    app = FastAPI(
        title=_API_TITLE,
        description=_API_DESCRIPTION,
        version=_API_VERSION,
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    # -- CORS -----------------------------------------------------------------
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],  # tighten in production via settings
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # -- Routers --------------------------------------------------------------
    app.include_router(router)

    # -- Global exception handler ---------------------------------------------
    @app.exception_handler(Exception)
    async def _unhandled_exception_handler(
        request: Request, exc: Exception
    ) -> JSONResponse:
        logger.exception("Unhandled exception on %s %s", request.method, request.url.path)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=ErrorResponse(
                error="internal_server_error",
                message="An unexpected error occurred. Please try again later.",
            ).model_dump(),
        )

    # -- Request timing middleware --------------------------------------------
    @app.middleware("http")
    async def _timing_middleware(request: Request, call_next):  # noqa: ANN001
        start = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000
        response.headers["X-Process-Time-Ms"] = f"{elapsed_ms:.2f}"
        return response

    # -- Health check ---------------------------------------------------------
    @app.get(
        "/health",
        response_model=HealthResponse,
        tags=["ops"],
        summary="Service health check",
        description="Verifies connectivity to Kafka and Postgres.",
    )
    async def health_check(request: Request) -> HealthResponse:
        """Probe Kafka and Postgres, returning per-component status."""

        from datetime import datetime, timezone

        components: dict[str, HealthComponentStatus] = {}
        overall = "healthy"

        # -- Postgres check ---------------------------------------------------
        try:
            t0 = time.perf_counter()
            async with get_session() as session:
                await session.execute("SELECT 1")  # type: ignore[arg-type]
            pg_latency = (time.perf_counter() - t0) * 1000
            components["postgres"] = HealthComponentStatus(
                status="healthy", latency_ms=round(pg_latency, 2)
            )
        except Exception as exc:
            overall = "unhealthy"
            components["postgres"] = HealthComponentStatus(
                status="unavailable", details=str(exc)
            )

        # -- Kafka check ------------------------------------------------------
        try:
            t0 = time.perf_counter()
            producer: EventProducer = request.app.state.kafka_producer
            # Lightweight liveness probe — implementation-dependent
            if hasattr(producer, "ping"):
                await producer.ping()
            kafka_latency = (time.perf_counter() - t0) * 1000
            components["kafka"] = HealthComponentStatus(
                status="healthy", latency_ms=round(kafka_latency, 2)
            )
        except Exception as exc:
            overall = "degraded" if overall == "healthy" else overall
            components["kafka"] = HealthComponentStatus(
                status="unavailable", details=str(exc)
            )

        return HealthResponse(
            status=overall,
            version=_API_VERSION,
            timestamp=datetime.now(timezone.utc),
            components=components,
        )

    return app


# Module-level app instance for ``uvicorn api.main:app``
app = create_app()
