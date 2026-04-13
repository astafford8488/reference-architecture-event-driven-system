# ---------------------------------------------------------------------------
# Dockerfile for the Notification Service
#
# Build:
#   docker build -t docprocess-notifier -f notifier/Dockerfile .
#
# Run:
#   docker run -e WEBHOOK_URL=https://example.com/hook docprocess-notifier
# ---------------------------------------------------------------------------

# ── Stage 1: dependency install ─────────────────────────────────────────────

FROM python:3.12-slim AS builder

WORKDIR /build

RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc libpq-dev librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*

COPY notifier/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ── Stage 2: runtime image ──────────────────────────────────────────────────

FROM python:3.12-slim AS runtime

RUN apt-get update && \
    apt-get install -y --no-install-recommends libpq5 librdkafka1 tini && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /install /usr/local

RUN groupadd --gid 1000 appuser && \
    useradd --uid 1000 --gid appuser --create-home appuser

WORKDIR /app

COPY shared/ ./shared/
COPY workers/ ./workers/
COPY notifier/ ./notifier/

RUN mkdir -p /tmp && chown appuser:appuser /tmp

USER appuser

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

ENTRYPOINT ["tini", "--"]
CMD ["python", "-m", "notifier.main"]
