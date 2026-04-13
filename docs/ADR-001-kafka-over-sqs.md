# ADR-001: Kafka Over SQS for Message Broker

**Status:** Accepted
**Date:** 2026-04-13
**Deciders:** Architecture Team

---

## Context

The document processing pipeline requires a message broker to decouple processing stages and enable asynchronous, event-driven communication between workers. The two primary candidates evaluated were:

1. **Apache Kafka** (self-managed via Confluent or AWS MSK)
2. **Amazon SQS** (fully managed queue service)

The system processes documents through a multi-stage pipeline where ordering, replayability, and observability are critical requirements. We anticipated needing to debug processing failures by replaying events, audit the complete history of any document, and potentially add new consumers (e.g., analytics) without modifying existing producers.

---

## Decision

We chose **Apache Kafka** as the message broker for the document processing pipeline.

---

## Consequences

### Positive

- **Event replay and reprocessing.** Kafka retains messages for a configurable period (7-30 days). When a worker has a bug, we can fix the code and replay all affected events without asking users to re-upload documents. SQS deletes messages after consumption.

- **Ordered processing.** Kafka guarantees ordering within a partition. By keying messages on `document_id`, all events for a single document flow through the same partition in order. SQS standard queues offer no ordering guarantees; SQS FIFO queues have throughput limitations (300 msg/s per group).

- **Multiple consumers from the same topic.** Adding a new analytics consumer or audit logger requires zero changes to existing producers or other consumers. Each consumer group maintains its own offset. SQS would require fan-out via SNS, adding complexity.

- **Backpressure and consumer lag visibility.** Kafka consumer lag is a first-class metric, making it straightforward to detect when a worker falls behind and trigger auto-scaling. This visibility is built into the Kafka protocol and exposed via JMX/Prometheus.

- **Event sourcing compatibility.** The append-only log model aligns with event sourcing patterns. The complete event history for any document is preserved in topic order, supporting audit and compliance requirements.

- **Consistent local and production environments.** The same Confluent Docker image runs locally and maps directly to AWS MSK in production. SQS has no true local equivalent (LocalStack approximates it but has behavioral differences).

### Negative

- **Operational complexity.** Kafka requires managing brokers, ZooKeeper (or KRaft), topic configuration, and partition rebalancing. AWS MSK reduces but does not eliminate this burden.

- **Higher infrastructure cost.** A 3-broker MSK cluster costs more than equivalent SQS usage at low throughput. This trade-off becomes favorable as throughput increases.

- **Team learning curve.** Engineers unfamiliar with Kafka need to understand partitions, consumer groups, offsets, and rebalancing. We mitigate this with shared libraries that abstract Kafka details.

### Neutral

- **Schema evolution** requires a Schema Registry (Confluent or AWS Glue). This is additional infrastructure but enforces contract-first event design, which improves long-term maintainability.

---

## Alternatives Considered

| Option | Reason for Rejection |
|--------|---------------------|
| Amazon SQS + SNS | No replay, no ordering guarantees (standard), throughput limits (FIFO), fan-out adds complexity |
| RabbitMQ | No built-in replay, less mature partitioning model, weaker ecosystem for event streaming |
| AWS EventBridge | 256KB payload limit, limited replay window, less control over partitioning |
| Redis Streams | Durability concerns at scale, less mature consumer group management |
