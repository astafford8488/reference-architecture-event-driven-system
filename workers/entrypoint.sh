#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Worker entrypoint — dispatches to the correct worker module based on the
# WORKER_TYPE environment variable.
#
# Usage:
#   WORKER_TYPE=classifier  ./entrypoint.sh
#   WORKER_TYPE=extractor   ./entrypoint.sh
#   WORKER_TYPE=validator   ./entrypoint.sh
#   WORKER_TYPE=storage     ./entrypoint.sh
# ---------------------------------------------------------------------------
set -euo pipefail

WORKER_TYPE="${WORKER_TYPE:?WORKER_TYPE environment variable is required}"

case "${WORKER_TYPE}" in
    classifier)
        echo "Starting Classification Worker…"
        exec python -m workers.classifier
        ;;
    extractor)
        echo "Starting Extraction Worker…"
        exec python -m workers.extractor
        ;;
    validator)
        echo "Starting Validation Worker…"
        exec python -m workers.validator
        ;;
    storage)
        echo "Starting Storage Worker…"
        exec python -m workers.storage
        ;;
    *)
        echo "ERROR: Unknown WORKER_TYPE '${WORKER_TYPE}'"
        echo "Valid options: classifier, extractor, validator, storage"
        exit 1
        ;;
esac
