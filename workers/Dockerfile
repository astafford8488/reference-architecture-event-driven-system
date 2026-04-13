# ---------------------------------------------------------------------------
# Multi-stage Dockerfile for pipeline workers
#
# A single image serves all four worker types — the WORKER_TYPE env var
# selects which module to run at container start.
#
# Build:
#   docker build -t docprocess-worker -f workers/Dockerfile .
#
# Run:
#   docker run -e WORKER_TYPE=classifier docprocess-worker
# ---------------------------------------------------------------------------

# ── Stage 1: dependency install ─────────────────────────────────────────────

FROM python:3.12-slim AS builder

WORKDIR /build

# Install build-time OS deps (for psycopg2, confluent-kafka)
RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc libpq-dev librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*

COPY workers/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── Stage 2: runtime image ──────────────────────────────────────────────────

FROM python:3.12-slim AS runtime

# Runtime-only OS deps
RUN apt-get update && \
    apt-get install -y --no-install-recommends libpq5 librdkafka1 tini && \
    rm -rf /var/lib/apt/lists/*

# Copy installed Python packages from builder
COPY --from=builder /install /usr/local

# Create non-root user
RUN groupadd --gid 1000 appuser && \
    useradd --uid 1000 --gid appuser --create-home appuser

WORKDIR /app

# Copy application code
COPY shared/ ./shared/
COPY workers/ ./workers/

# Make entrypoint executable
RUN chmod +x ./workers/entrypoint.sh

# Health probe directory
RUN mkdir -p /tmp && chown appuser:appuser /tmp

USER appuser

# Configurable via WORKER_TYPE: classifier | extractor | validator | storage
ENV WORKER_TYPE=classifier \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

ENTRYPOINT ["tini", "--"]
CMD ["./workers/entrypoint.sh"]
