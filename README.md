<p align="center">
  <h1 align="center">Intelligent Document Processing Pipeline</h1>
  <p align="center">
    An enterprise-grade, event-driven document processing system powered by LLMs, Kafka, and FastAPI.
  </p>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.12-blue?logo=python&logoColor=white" alt="Python 3.12">
  <img src="https://img.shields.io/badge/license-MIT-green" alt="License MIT">
  <img src="https://img.shields.io/badge/docker-ready-blue?logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/PRs-welcome-brightgreen" alt="PRs Welcome">
  <img src="https://img.shields.io/badge/kafka-event--driven-orange?logo=apachekafka&logoColor=white" alt="Kafka">
  <img src="https://img.shields.io/badge/OpenTelemetry-observability-blueviolet" alt="OpenTelemetry">
</p>

---

## Architecture

```mermaid
flowchart LR
    Client([Client]) -->|POST /upload| API[FastAPI API]

    API -->|publish| KU[(Kafka<br/>document.uploaded)]
    API ---|read/write| PG[(PostgreSQL)]

    KU --> CW[Classification<br/>Worker]
    CW -->|LLM classify| LLM{{LLM Provider<br/>OpenAI / Ollama}}
    CW -->|publish| KC[(Kafka<br/>document.classified)]

    KC --> EW[Extraction<br/>Worker]
    EW -->|LLM extract| LLM
    EW -->|publish| KE[(Kafka<br/>document.extracted)]

    KE --> VW[Validation<br/>Worker]
    VW -->|publish| KV[(Kafka<br/>document.validated)]

    KV --> SW[Storage<br/>Worker]
    SW ---|write| PG
    SW -->|publish| KP[(Kafka<br/>document.processed)]

    KP --> NF[Notifier]
    NF -->|webhook| EXT([External Systems])

    CW -.->|on failure| DLQ[(Kafka<br/>document.failed<br/>DLQ)]
    EW -.->|on failure| DLQ
    VW -.->|on failure| DLQ
    SW -.->|on failure| DLQ

    DLQ --> ALERT[Alert /<br/>Manual Review]

    subgraph Observability
        PROM[Prometheus]
        GRAF[Grafana]
        JAEG[Jaeger]
    end

    API -.->|metrics + traces| Observability
    CW -.->|metrics + traces| Observability
    EW -.->|metrics + traces| Observability
    VW -.->|metrics + traces| Observability
    SW -.->|metrics + traces| Observability
    NF -.->|metrics + traces| Observability
```

---

## Key Patterns

| Pattern | Why |
|---------|-----|
| **Event-Driven Architecture** | Decouples processing stages so each worker scales independently. Enables replay, audit trails, and asynchronous processing without tight coupling between services. |
| **CQRS** | The API handles reads (document status queries) while workers handle writes (processing updates). This separation allows each path to be optimized independently and prevents processing bottlenecks from affecting user-facing queries. |
| **Outbox Pattern** | Ensures reliable event publishing by writing events to a database table before publishing to Kafka, guaranteeing at-least-once delivery even if Kafka is temporarily unavailable. |
| **Saga (Choreography-Based)** | Each worker listens for events and publishes results, forming a distributed transaction without a central orchestrator. This reduces single points of failure and allows stages to evolve independently. |
| **Dead Letter Queue** | Failed messages are routed to `document.failed` after retry exhaustion, preventing poison pills from blocking the pipeline while preserving failed messages for investigation. |
| **Adapter Pattern (LLM Providers)** | Abstracts LLM calls behind a common interface so switching between OpenAI, Ollama, Anthropic, or any provider requires zero changes to business logic. |
| **Circuit Breaker** | Protects the system from cascading failures when an LLM provider is degraded. After a threshold of failures, the circuit opens and fast-fails requests, allowing the provider time to recover. |

---

## Tech Stack

| Component | Technology | Why |
|-----------|-----------|-----|
| API Gateway | FastAPI | Async-first, auto-generated OpenAPI docs, Pydantic validation |
| Message Broker | Apache Kafka (Confluent) | Durable, ordered, replayable event log with partitioned parallelism |
| Database | PostgreSQL 15 | ACID compliance, JSON support, mature ecosystem |
| ORM | SQLAlchemy 2.0 (async) | Type-safe async queries, migration support via Alembic |
| Validation | Pydantic v2 | Fast, declarative data validation with JSON Schema generation |
| LLM Integration | OpenAI / Ollama | Cloud or local LLM inference with adapter abstraction |
| Observability | OpenTelemetry + Prometheus + Grafana + Jaeger | Vendor-neutral instrumentation, metrics dashboards, distributed tracing |
| Containerization | Docker + Docker Compose | Reproducible environments, single-command local development |
| Orchestration | Kubernetes | Production-grade scaling, self-healing, rolling deployments |
| Infrastructure | Terraform (AWS) | Declarative, version-controlled infrastructure |
| Linting | Ruff + mypy | Fast linting and static type checking |

---

## Quick Start

### Prerequisites

- Docker and Docker Compose v2
- An OpenAI API key (or Ollama running locally)

### Run

```bash
# Clone the repository
git clone https://github.com/your-org/reference-architecture-event-driven-system.git
cd reference-architecture-event-driven-system

# Configure environment
cp .env.example .env
# Edit .env and add your OPENAI_API_KEY (or set LLM_PROVIDER=ollama)

# Start all services
docker-compose up -d

# Wait for services to be healthy (~30 seconds)
docker-compose ps

# Upload a test document
curl -X POST http://localhost:8000/api/v1/documents/upload \
  -F "file=@sample.pdf"

# Check processing status
curl http://localhost:8000/api/v1/documents

# View the Kafka UI
open http://localhost:8080

# View Grafana dashboards
open http://localhost:3000
```

---

## Project Structure

```
reference-architecture-event-driven-system/
├── api/                          # FastAPI application
│   ├── Dockerfile
│   ├── main.py                   # Application entrypoint
│   ├── routes/                   # API route handlers
│   ├── models/                   # SQLAlchemy models
│   ├── schemas/                  # Pydantic request/response schemas
│   ├── services/                 # Business logic layer
│   └── middleware/               # Auth, CORS, tracing middleware
├── workers/                      # Kafka consumer workers
│   ├── Dockerfile
│   ├── base.py                   # Base worker with retry & DLQ logic
│   ├── classifier.py             # Document classification worker
│   ├── extractor.py              # Data extraction worker
│   ├── validator.py              # Business rule validation worker
│   └── storage.py                # Persistence worker
├── notifier/                     # Webhook notification service
│   ├── Dockerfile
│   └── main.py
├── shared/                       # Shared libraries
│   ├── events/                   # Event schemas & serialization
│   ├── llm/                      # LLM adapter (OpenAI, Ollama)
│   ├── db/                       # Database connection & models
│   ├── observability/            # OpenTelemetry setup
│   └── config.py                 # Centralized configuration
├── infra/                        # Infrastructure as Code
│   ├── terraform/                # AWS Terraform modules
│   │   ├── modules/
│   │   │   ├── vpc/
│   │   │   ├── eks/
│   │   │   ├── rds/
│   │   │   ├── msk/
│   │   │   └── ecr/
│   │   ├── environments/
│   │   │   ├── dev/
│   │   │   ├── staging/
│   │   │   └── prod/
│   │   └── main.tf
│   └── k8s/                      # Kubernetes manifests
│       ├── base/
│       ├── overlays/
│       └── kustomization.yaml
├── scripts/                      # Utility scripts
│   ├── init-db.sql               # Database initialization
│   ├── create-topics.sh          # Kafka topic creation
│   ├── test-upload.sh            # End-to-end upload test
│   └── prometheus.yml            # Prometheus scrape config
├── docs/                         # Documentation
│   ├── ARCHITECTURE.md           # Detailed architecture document
│   ├── ADR-001-kafka-over-sqs.md
│   ├── ADR-002-choreography-over-orchestration.md
│   └── ADR-003-llm-adapter-pattern.md
├── tests/                        # Test suites
│   ├── unit/
│   ├── integration/
│   └── e2e/
├── docker-compose.yml            # Local development environment
├── Makefile                      # Development workflow commands
├── .env.example                  # Environment variable template
├── .gitignore
├── .dockerignore
└── LICENSE
```

---

## API Reference

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/v1/documents/upload` | Upload a document for processing |
| `GET` | `/api/v1/documents` | List all documents with status |
| `GET` | `/api/v1/documents/{id}` | Get document details and processing status |
| `GET` | `/api/v1/documents/{id}/result` | Get extracted data for a processed document |
| `GET` | `/api/v1/documents/{id}/events` | Get processing event history for a document |
| `DELETE` | `/api/v1/documents/{id}` | Delete a document and its processing data |
| `POST` | `/api/v1/documents/{id}/reprocess` | Re-trigger processing for a failed document |
| `GET` | `/api/v1/health` | Health check endpoint |
| `GET` | `/api/v1/health/ready` | Readiness probe (checks Kafka + Postgres) |
| `GET` | `/metrics` | Prometheus metrics endpoint |

---

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgresql+asyncpg://docprocess:docprocess@postgres:5432/docprocess` | PostgreSQL connection string |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka broker addresses |
| `KAFKA_CONSUMER_GROUP` | `docprocess-workers` | Kafka consumer group ID |
| `LLM_PROVIDER` | `openai` | LLM provider (`openai` or `ollama`) |
| `OPENAI_API_KEY` | _(required if provider=openai)_ | OpenAI API key |
| `OPENAI_MODEL` | `gpt-4o` | OpenAI model to use |
| `OLLAMA_BASE_URL` | `http://ollama:11434` | Ollama server URL |
| `OLLAMA_MODEL` | `llama3` | Ollama model to use |
| `WEBHOOK_URL` | _(optional)_ | URL for completion/failure notifications |
| `LOG_LEVEL` | `INFO` | Application log level |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://jaeger:4317` | OpenTelemetry collector endpoint |
| `API_PORT` | `8000` | API server port |
| `MAX_RETRIES` | `3` | Maximum retry attempts per processing stage |
| `CIRCUIT_BREAKER_THRESHOLD` | `5` | Failures before circuit opens |
| `CIRCUIT_BREAKER_TIMEOUT` | `60` | Seconds before circuit half-opens |

---

## Observability

### Grafana Dashboards

Access Grafana at [http://localhost:3000](http://localhost:3000) (default credentials: `admin` / `admin`).

Pre-configured dashboards include:
- **Pipeline Overview** -- end-to-end document processing metrics, throughput, and latency
- **Worker Health** -- per-worker CPU, memory, message lag, and error rates
- **LLM Performance** -- token usage, latency percentiles, and cost tracking
- **Kafka Cluster** -- broker health, partition lag, and throughput

### Jaeger Tracing

Access Jaeger at [http://localhost:16686](http://localhost:16686).

Every document processing request generates a distributed trace spanning:
`API -> Classifier -> Extractor -> Validator -> Storage -> Notifier`

### Prometheus Metrics

Access Prometheus at [http://localhost:9090](http://localhost:9090).

Key metrics:
- `documents_uploaded_total` -- counter of uploaded documents
- `documents_processed_total` -- counter of successfully processed documents
- `document_processing_duration_seconds` -- histogram of end-to-end processing time
- `worker_messages_consumed_total` -- per-worker message consumption rate
- `llm_request_duration_seconds` -- LLM call latency histogram
- `llm_errors_total` -- LLM call failure counter
- `circuit_breaker_state` -- current circuit breaker state gauge

---

## Infrastructure

### Terraform (AWS)

The `infra/terraform/` directory contains modular Terraform configurations for deploying to AWS:

| Module | Resources |
|--------|-----------|
| `vpc` | VPC, subnets, NAT gateway, security groups |
| `eks` | EKS cluster, managed node groups, IAM roles |
| `rds` | RDS PostgreSQL instance, parameter groups, subnet groups |
| `msk` | Amazon MSK (Managed Kafka), security configuration |
| `ecr` | ECR repositories for each service image |

### Kubernetes

The `infra/k8s/` directory uses Kustomize with base + overlay structure:
- **base/** -- deployments, services, configmaps, HPAs for all components
- **overlays/dev** -- development-specific overrides (single replicas, debug logging)
- **overlays/staging** -- staging configuration (moderate scaling, test webhooks)
- **overlays/prod** -- production configuration (HA replicas, resource limits, PDBs)

---

## Production Considerations

Before deploying to production, address the following:

- **TLS Everywhere** -- enable TLS for Kafka (SSL listeners), PostgreSQL (sslmode=require), and API (terminate at ingress)
- **Secrets Management** -- use AWS Secrets Manager or HashiCorp Vault instead of environment variables for API keys and database credentials
- **Auto-Scaling Policies** -- configure Kubernetes HPA based on Kafka consumer lag (via KEDA) rather than CPU alone
- **Schema Registry** -- deploy Confluent Schema Registry to enforce event schema evolution with backward compatibility
- **Backup Strategy** -- automated PostgreSQL backups (RDS snapshots), Kafka topic mirroring for disaster recovery
- **Network Policies** -- restrict inter-service communication with Kubernetes NetworkPolicies
- **Rate Limiting** -- add API rate limiting to prevent abuse and protect downstream LLM quotas
- **Authentication** -- implement OAuth2/JWT authentication on the API layer
- **Idempotency** -- ensure all workers are idempotent to handle at-least-once delivery safely
- **Monitoring Alerts** -- configure PagerDuty/Opsgenie alerts for DLQ depth, processing latency, and error rate thresholds
- **Cost Controls** -- set OpenAI spend limits, monitor token usage, consider caching LLM responses for duplicate documents
- **Compliance** -- implement data retention policies, PII detection/redaction, and audit logging

---

## Contributing

Contributions are welcome. Please follow these guidelines:

1. **Fork** the repository and create a feature branch from `main`
2. **Write tests** for any new functionality
3. **Run the linter** before submitting: `make lint`
4. **Run the test suite**: `make test`
5. **Open a Pull Request** with a clear description of the change and motivation
6. Ensure your PR passes all CI checks

Please open an issue first for major architectural changes.

---

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
