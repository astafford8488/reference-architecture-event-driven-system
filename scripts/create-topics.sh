#!/bin/bash
# =============================================================================
# Create Kafka topics for the Document Processing Pipeline
# =============================================================================
# This script is executed by the kafka-init container after Kafka is healthy.
# =============================================================================

set -e

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"

echo "============================================="
echo "  Creating Kafka topics"
echo "  Bootstrap servers: ${BOOTSTRAP_SERVERS}"
echo "============================================="

# Wait for Kafka to be fully ready
echo "Waiting for Kafka to accept connections..."
cub kafka-ready -b "${BOOTSTRAP_SERVERS}" 1 60 2>/dev/null || sleep 10

create_topic() {
    local topic=$1
    local partitions=$2
    local retention_ms=$3
    local description=$4

    echo ""
    echo "Creating topic: ${topic} (${description})"
    echo "  Partitions: ${partitions}, Retention: $((retention_ms / 86400000)) days"

    kafka-topics --bootstrap-server "${BOOTSTRAP_SERVERS}" \
        --create \
        --if-not-exists \
        --topic "${topic}" \
        --partitions "${partitions}" \
        --replication-factor 1 \
        --config retention.ms="${retention_ms}" \
        --config cleanup.policy=delete \
        && echo "  -> Created successfully" \
        || echo "  -> Already exists or error (continuing)"
}

# Processing pipeline topics (7 days retention = 604800000 ms)
RETENTION_7D=604800000

create_topic "document.uploaded"    3 ${RETENTION_7D} "Raw document upload events"
create_topic "document.classified"  3 ${RETENTION_7D} "Classification results"
create_topic "document.extracted"   3 ${RETENTION_7D} "Extraction results"
create_topic "document.validated"   3 ${RETENTION_7D} "Validation results"
create_topic "document.processed"   3 ${RETENTION_7D} "Final processing completion events"

create_topic "document.failed"      3 ${RETENTION_7D} "Business failure events"

# Dead Letter Queue (30 days retention = 2592000000 ms)
RETENTION_30D=2592000000

create_topic "document.dlq"         1 ${RETENTION_30D} "Dead Letter Queue for processing errors"

echo ""
echo "============================================="
echo "  Topic creation complete"
echo "============================================="

# List all topics for verification
echo ""
echo "Current topics:"
kafka-topics --bootstrap-server "${BOOTSTRAP_SERVERS}" --list
