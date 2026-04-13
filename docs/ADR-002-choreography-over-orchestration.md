# ADR-002: Choreography-Based Saga Over Orchestration

**Status:** Accepted
**Date:** 2026-04-13
**Deciders:** Architecture Team

---

## Context

The document processing pipeline implements a distributed transaction spanning multiple stages: classification, extraction, validation, storage, and notification. Each stage is an independent service. We needed to decide how to coordinate this multi-step workflow.

The two established patterns for distributed workflow coordination are:

1. **Orchestration** -- a central coordinator (orchestrator) tells each service what to do and when, managing the overall workflow state machine.
2. **Choreography** -- each service listens for events, performs its work, and publishes the result. The workflow emerges from the chain of events without a central controller.

---

## Decision

We chose **choreography-based saga** for coordinating the document processing pipeline.

---

## Consequences

### Positive

- **No single point of failure.** There is no orchestrator service that, if it crashes, halts the entire pipeline. Each worker operates independently. If the extractor goes down, classified documents queue in Kafka until the extractor recovers.

- **Independent deployability.** Each worker can be deployed, scaled, and updated independently. Adding a new processing stage (e.g., a summarization step between extraction and validation) requires only deploying a new consumer and updating the upstream producer's output topic -- no orchestrator changes.

- **Natural fit for Kafka.** Choreography maps directly to Kafka's publish-subscribe model. Each worker consumes from one topic and produces to another. The event log serves as both the communication channel and the audit trail.

- **Simpler individual services.** Each worker has a single responsibility: consume an event, process it, publish the result. There is no coupling to a workflow definition or orchestrator API.

- **Better scalability characteristics.** Workers scale independently based on their specific bottleneck (LLM-bound for classifier/extractor, CPU-bound for validator, I/O-bound for storage). An orchestrator would need to scale with the aggregate throughput.

### Negative

- **Harder to visualize the overall workflow.** There is no single place that defines the complete pipeline flow. Understanding the full sequence requires examining each worker's input and output topics. We mitigate this with the architecture documentation and Jaeger distributed tracing.

- **Distributed monitoring complexity.** Tracking a document through the pipeline requires correlating events across multiple topics using `correlation_id`. Jaeger tracing and the `processing_events` database table provide this visibility.

- **Compensation logic is distributed.** If a step needs to trigger rollback of a previous step, the compensation event must propagate back through the chain. For our pipeline this is minimal -- failures route to the DLQ rather than requiring compensating transactions.

- **Potential for event ordering issues.** If a worker publishes to the wrong topic or an event is malformed, debugging requires examining multiple services. Strict event schema validation (Pydantic v2) and schema registry mitigate this.

### Neutral

- **Workflow changes require deploying services** rather than updating a workflow definition. For our pipeline, where the processing stages are stable and well-defined, this is acceptable. For highly dynamic workflows with frequent changes, orchestration would be preferable.

---

## Alternatives Considered

| Option | Reason for Rejection |
|--------|---------------------|
| Orchestrator (e.g., Temporal, Step Functions) | Adds a critical dependency and single point of failure. Our pipeline stages are stable and linear, making orchestration overhead unnecessary. |
| Hybrid (orchestrator for happy path, choreography for events) | Increases architectural complexity without proportional benefit for a linear pipeline. |
| Direct service-to-service calls (request/reply) | Tight coupling, no replay capability, cascading failure risk, poor scalability. |

---

## When to Reconsider

This decision should be revisited if:

- The pipeline evolves to include conditional branching (e.g., different processing paths based on document type) complex enough that the implicit workflow becomes hard to reason about.
- Compensation/rollback requirements become significant (e.g., if processing has billable side effects that must be reversed on failure).
- The team finds that debugging distributed workflows consumes disproportionate engineering time despite tracing and monitoring tools.
