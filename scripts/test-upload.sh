#!/bin/bash
# =============================================================================
# Test Upload Script
# =============================================================================
# Creates a sample document and uploads it to the API, then polls for
# processing completion.
# =============================================================================

set -e

API_BASE="${API_BASE:-http://localhost:8000}"
POLL_INTERVAL=2
MAX_POLLS=30

echo "============================================="
echo "  Document Processing Pipeline - Test Upload"
echo "  API: ${API_BASE}"
echo "============================================="

# ---- Step 1: Health check ----
echo ""
echo "[1/4] Checking API health..."
HEALTH=$(curl -s -o /dev/null -w "%{http_code}" "${API_BASE}/api/v1/health" 2>/dev/null)
if [ "${HEALTH}" != "200" ]; then
    echo "  ERROR: API is not healthy (HTTP ${HEALTH}). Is docker-compose running?"
    echo "  Run: docker-compose up -d"
    exit 1
fi
echo "  API is healthy."

# ---- Step 2: Create a sample document ----
echo ""
echo "[2/4] Creating sample document..."

SAMPLE_FILE=$(mktemp /tmp/sample-invoice-XXXXXX.txt)
cat > "${SAMPLE_FILE}" <<'INVOICE'
INVOICE

Invoice Number: INV-2026-00142
Date: April 10, 2026
Due Date: May 10, 2026

Bill From:
  Acme Technology Solutions, Inc.
  1234 Innovation Drive, Suite 500
  San Francisco, CA 94105

Bill To:
  GlobalTech Enterprises
  5678 Enterprise Blvd
  Austin, TX 78701

Description                          Qty    Unit Price    Amount
-----------------------------------------------------------------
Cloud Infrastructure Consulting       40    $250.00       $10,000.00
Data Pipeline Architecture Review      8    $300.00        $2,400.00
ML Model Optimization                 16    $275.00        $4,400.00
Documentation & Knowledge Transfer     8    $200.00        $1,600.00

                                            Subtotal:    $18,400.00
                                            Tax (8.25%):  $1,518.00
                                            TOTAL:       $19,918.00

Payment Terms: Net 30
Payment Method: Wire Transfer
Reference: PO-2026-GT-0042
INVOICE

echo "  Created: ${SAMPLE_FILE}"

# ---- Step 3: Upload ----
echo ""
echo "[3/4] Uploading document..."
RESPONSE=$(curl -s -X POST "${API_BASE}/api/v1/documents/upload" \
    -F "file=@${SAMPLE_FILE}")

echo "  Response: ${RESPONSE}"

DOCUMENT_ID=$(echo "${RESPONSE}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('id',''))" 2>/dev/null || \
              echo "${RESPONSE}" | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4)

if [ -z "${DOCUMENT_ID}" ]; then
    echo "  ERROR: Could not extract document ID from response."
    rm -f "${SAMPLE_FILE}"
    exit 1
fi

echo "  Document ID: ${DOCUMENT_ID}"

# ---- Step 4: Poll for completion ----
echo ""
echo "[4/4] Polling for processing completion..."

POLL_COUNT=0
while [ ${POLL_COUNT} -lt ${MAX_POLLS} ]; do
    POLL_COUNT=$((POLL_COUNT + 1))

    STATUS_RESPONSE=$(curl -s "${API_BASE}/api/v1/documents/${DOCUMENT_ID}")
    STATUS=$(echo "${STATUS_RESPONSE}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('status','unknown'))" 2>/dev/null || echo "unknown")

    echo "  [${POLL_COUNT}/${MAX_POLLS}] Status: ${STATUS}"

    case "${STATUS}" in
        processed)
            echo ""
            echo "============================================="
            echo "  Document processed successfully!"
            echo "============================================="
            echo ""
            echo "Full result:"
            curl -s "${API_BASE}/api/v1/documents/${DOCUMENT_ID}/result" | python3 -m json.tool 2>/dev/null || \
                curl -s "${API_BASE}/api/v1/documents/${DOCUMENT_ID}/result"
            echo ""
            echo "Processing events:"
            curl -s "${API_BASE}/api/v1/documents/${DOCUMENT_ID}/events" | python3 -m json.tool 2>/dev/null || \
                curl -s "${API_BASE}/api/v1/documents/${DOCUMENT_ID}/events"
            rm -f "${SAMPLE_FILE}"
            exit 0
            ;;
        failed)
            echo ""
            echo "============================================="
            echo "  Document processing FAILED"
            echo "============================================="
            echo ""
            echo "Details:"
            echo "${STATUS_RESPONSE}" | python3 -m json.tool 2>/dev/null || echo "${STATUS_RESPONSE}"
            rm -f "${SAMPLE_FILE}"
            exit 1
            ;;
        *)
            sleep ${POLL_INTERVAL}
            ;;
    esac
done

echo ""
echo "  TIMEOUT: Document did not finish processing within $((MAX_POLLS * POLL_INTERVAL)) seconds."
echo "  Last status: ${STATUS}"
echo "  Check logs: docker-compose logs -f"
rm -f "${SAMPLE_FILE}"
exit 1
