# Architecture

This document provides a detailed view of the Intelligent Document Processing Pipeline architecture, including diagrams, data flow, event schemas, and scaling considerations.

---

## System Context

```mermaid
C4Context
    title System Context - Document Processing Pipeline

    Person(user, "User / Client System", "Uploads documents and retrieves results")
    System(pipeline, "Document Processing Pipeline", "Classifies, extracts, and validates documents using LLMs")
    System_Ext(llm, "LLM Provider", "OpenAI / Ollama")
    System_Ext(webhook, "External Systems", "Receives webhook notifications")

    Rel(user, pipeline, "Uploads documents, queries status", "REST API")
    Rel(pipeline, llm, "Classification & extraction", "HTTPS / HTTP")
    Rel(pipeline, webhook, "Completion/failure events", "HTTP POST")
```

---

## Component Diagram

```mermaid
flowchart TB
    subgraph External
        CLIENT([Client])
        LLM{{LLM Provider}}
        WEBHOOK([Webhook Receiver])
    end

    subgraph API Layer
        API[FastAPI<br/>:8000]
    end

    subgraph Message Broker
        K1[(document.uploaded)]
        K2[(document.classified)]
        K3[(document.extracted)]
        K4[(document.validated)]
        K5[(document.processed)]
        DLQ[(document.failed)]
    end

    subgraph Workers
        W1[Classifier]
        W2[Extractor]
        W3[Validator]
        W4[Storage]
    end

    subgraph Notification
        NF[Notifier]
    end

    subgraph Data Store
        PG[(PostgreSQL)]
    end

    subgraph Observability
        PROM[Prometheus :9090]
        GRAF[Grafana :3000]
        JAEG[Jaeger :16686]
    end

    CLIENT -->|POST /upload| API
    CLIENT -->|GET /documents| API
    API --> K1
    API <--> PG

    K1 --> W1
    W1 -->|LLM call| LLM
    W1 --> K2
    W1 -.-> DLQ

    K2 --> W2
    W2 -->|LLM call| LLM
    W2 --> K3
    W2 -.-> DLQ

    K3 --> W3
    W3 --> K4
    W3 -.-> DLQ

    K4 --> W4
    W4 <--> PG
    W4 --> K5
    W4 -.-> DLQ

    K5 --> NF
    DLQ --> NF
    NF -->|webhook| WEBHOOK

    API -.-> PROM
    W1 -.-> PROM
    W2 -.-> PROM
    W3 -.-> PROM
    W4 -.-> PROM
    NF -.-> PROM
    PROM --> GRAF
```

---

## Sequence Diagram: Happy Path

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant PG as PostgreSQL
    participant K as Kafka
    participant CL as Classifier
    participant LLM as LLM Provider
    participant EX as Extractor
    participant VA as Validator
    participant ST as Storage
    participant NF as Notifier
    participant WH as Webhook

    C->>A: POST /api/v1/documents/upload
    A->>PG: INSERT document (status=uploaded)
    A->>K: Publish → document.uploaded
    A-->>C: 202 Accepted {id, correlation_id}

    K->>CL: Consume document.uploaded
    CL->>LLM: Classify document text
    LLM-->>CL: "invoice" (confidence: 0.95)
    CL->>PG: UPDATE status=classified, type=invoice
    CL->>K: Publish → document.classified

    K->>EX: Consume document.classified
    EX->>LLM: Extract fields for invoice
    LLM-->>EX: {invoice_number, date, amount, ...}
    EX->>PG: UPDATE status=extracted, extracted_data=...
    EX->>K: Publish → document.extracted

    K->>VA: Consume document.extracted
    VA->>VA: Validate against business rules
    VA->>PG: UPDATE status=validated
    VA->>K: Publish → document.validated

    K->>ST: Consume document.validated
    ST->>PG: UPDATE status=processed, processed_at=now()
    ST->>K: Publish → document.processed

    K->>NF: Consume document.processed
    NF->>WH: POST webhook (success)

    C->>A: GET /api/v1/documents/{id}
    A->>PG: SELECT document
    A-->>C: 200 {status: processed, extracted_data: {...}}
```

---

## Sequence Diagram: Error / Retry Path

```mermaid
sequenceDiagram
    participant K as Kafka
    participant EX as Extractor
    participant LLM as LLM Provider
    participant PG as PostgreSQL
    participant DLQ as document.failed
    participant NF as Notifier
    participant WH as Webhook

    K->>EX: Consume document.classified
    EX->>LLM: Extract fields
    LLM--xEX: 500 Internal Server Error

    Note over EX: Retry 1/3
    EX->>LLM: Extract fields (retry)
    LLM--xEX: 429 Rate Limited

    Note over EX: Retry 2/3
    EX->>LLM: Extract fields (retry)
    LLM--xEX: 500 Internal Server Error

    Note over EX: Retry 3/3 - exhausted
    EX->>PG: UPDATE status=failed, error_message=...
    EX->>DLQ: Publish → document.failed

    Note over EX: Circuit breaker opens after threshold

    DLQ->>NF: Consume document.failed
    NF->>WH: POST webhook (failure)
```

---

## Data Flow

### Event Flow Summary

| Stage | Input Topic | Output Topic | Worker | Description |
|-------|------------|--------------|--------|-------------|
| 1. Upload | -- | `document.uploaded` | API | Client uploads file, API publishes event |
| 2. Classify | `document.uploaded` | `document.classified` | Classifier | LLM determines document type |
| 3. Extract | `document.classified` | `document.extracted` | Extractor | LLM extracts structured fields |
| 4. Validate | `document.extracted` | `document.validated` | Validator | Business rule validation |
| 5. Store | `document.validated` | `document.processed` | Storage | Persist final result |
| 6. Notify | `document.processed` | -- | Notifier | Send webhook notification |

### Failure Flow

Any worker that exhausts retries publishes to `document.failed` (DLQ). The Notifier also consumes from the DLQ to send failure webhooks.

---

## Event Schemas

All events use a common envelope with a type-specific payload:

```json
{
    "event_id": "uuid",
    "correlation_id": "uuid",
    "document_id": "uuid",
    "event_type": "document.classified",
    "timestamp": "2026-04-13T10:30:00Z",
    "version": "1.0",
    "source": "worker-classifier",
    "payload": {
        "document_type": "invoice",
        "confidence_score": 0.95,
        "raw_text_length": 2048
    }
}
```

### Event Types

| Event Type | Payload Fields |
|------------|---------------|
| `document.uploaded` | `filename`, `content_type`, `file_size_bytes`, `raw_text` |
| `document.classified` | `document_type`, `confidence_score` |
| `document.extracted` | `extracted_data` (JSON object, schema depends on document type) |
| `document.validated` | `is_valid`, `validation_errors` (array) |
| `document.processed` | `final_status`, `processed_at`, `total_duration_ms` |
| `document.failed` | `failed_stage`, `error_message`, `retry_count`, `original_event` |

---

## Scaling Considerations

### Horizontal Scaling

| Component | Strategy |
|-----------|----------|
| **API** | Scale horizontally behind a load balancer. Stateless by design. |
| **Workers** | Add more consumer instances per group. Kafka partitions (3 per topic) allow up to 3 parallel consumers per worker type. Increase partitions for higher parallelism. |
| **Kafka** | Production: 3+ brokers with replication factor 3. Use rack-awareness for fault tolerance. |
| **PostgreSQL** | Read replicas for API queries. Connection pooling (PgBouncer) for workers. |

### Bottleneck Analysis

| Bottleneck | Mitigation |
|------------|-----------|
| LLM rate limits | Circuit breaker + exponential backoff. Consider multiple API keys or provider failover. |
| LLM latency | Batch processing where possible. Cache responses for duplicate documents. Use smaller models for classification. |
| Kafka consumer lag | Increase partitions and consumer instances. Monitor lag via Prometheus. |
| Database write contention | Use async writes, batch updates, and connection pooling. |

### Resource Estimates (Per 1,000 Documents/Hour)

| Resource | Estimate |
|----------|----------|
| API instances | 2 (handles upload + status queries) |
| Classifier workers | 2 (LLM-bound, ~2s per classification) |
| Extractor workers | 3 (LLM-bound, ~5s per extraction) |
| Validator workers | 1 (CPU-bound, sub-100ms per validation) |
| Storage workers | 1 (I/O-bound, sub-50ms per write) |
| Kafka partitions | 3 per topic (supports up to 3 parallel consumers) |
| PostgreSQL connections | ~20 pooled connections |
| LLM tokens | ~500K tokens/hour (classification + extraction) |
