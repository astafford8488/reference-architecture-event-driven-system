# ADR-003: Adapter Pattern for LLM Providers

**Status:** Accepted
**Date:** 2026-04-13
**Deciders:** Architecture Team

---

## Context

The document processing pipeline relies on Large Language Models for two critical stages: document classification and structured data extraction. The LLM landscape is evolving rapidly, with frequent changes in pricing, capabilities, rate limits, and availability across providers.

At launch, the system needs to support:
1. **OpenAI** (GPT-4o) for cloud-based, high-accuracy processing
2. **Ollama** for local development and air-gapped deployments

We anticipated needing to add providers (Anthropic, Azure OpenAI, AWS Bedrock, Google Vertex AI) and switch between them based on cost, latency, or availability.

---

## Decision

We implement the **Adapter Pattern** to abstract LLM provider interactions behind a common interface (`LLMProvider`). Each provider has a concrete adapter class that translates the common interface to provider-specific API calls.

```
LLMProvider (Protocol)
├── OpenAIAdapter
├── OllamaAdapter
├── AnthropicAdapter (future)
└── BedrockAdapter (future)
```

The interface defines two methods:
- `classify(text: str) -> ClassificationResult`
- `extract(text: str, document_type: str) -> ExtractionResult`

Provider selection is driven by configuration (`LLM_PROVIDER` environment variable), and the adapter is injected into workers at startup via a factory function.

---

## Consequences

### Positive

- **Provider switching without code changes.** Changing from OpenAI to Ollama (or any future provider) requires only updating an environment variable. No worker code is modified. This supports both operational flexibility (switching during an outage) and developer experience (local development without API keys).

- **Testability.** Workers depend on the abstract `LLMProvider` protocol, not concrete implementations. Unit tests inject a mock adapter that returns deterministic results, enabling fast and reliable testing without LLM API calls.

- **Multi-provider strategies.** The adapter abstraction enables advanced patterns: failover (try OpenAI, fall back to Ollama), cost-based routing (use cheaper models for classification, premium models for extraction), and A/B testing of different providers.

- **Prompt management isolation.** Each adapter can optimize prompts for its specific provider. OpenAI and Anthropic have different system prompt conventions, token limits, and response formats. The adapter handles these differences internally.

- **Circuit breaker integration.** The circuit breaker wraps the adapter interface, not the provider-specific client. This means circuit breaker logic is written once and works identically across all providers.

### Negative

- **Lowest common denominator risk.** The common interface may not expose provider-specific features (e.g., OpenAI function calling, Anthropic tool use). We mitigate this by allowing adapters to use provider-specific features internally while exposing results through the common return types.

- **Additional abstraction layer.** Adds a level of indirection that engineers must understand. For a two-provider system, this could be seen as over-engineering. We accept this cost because the LLM market is volatile and provider flexibility is a strategic requirement.

- **Response normalization complexity.** Different providers return responses in different formats, with different error types, and different token counting methods. Each adapter must normalize these differences, which requires maintenance as provider APIs evolve.

### Neutral

- **Each new provider requires a new adapter class.** This is a bounded cost -- typically 50-100 lines of code per adapter -- and is much less than the cost of modifying all workers to support a new provider directly.

---

## Interface Definition

```python
from typing import Protocol

class LLMProvider(Protocol):
    async def classify(
        self, text: str, prompt: str | None = None
    ) -> ClassificationResult:
        """Classify document text into a document type."""
        ...

    async def extract(
        self, text: str, document_type: str, prompt: str | None = None
    ) -> ExtractionResult:
        """Extract structured data from document text."""
        ...

    async def health_check(self) -> bool:
        """Verify the provider is reachable and operational."""
        ...
```

```python
from pydantic import BaseModel

class ClassificationResult(BaseModel):
    document_type: str
    confidence_score: float
    raw_response: str

class ExtractionResult(BaseModel):
    extracted_data: dict
    confidence_score: float
    tokens_used: int
    raw_response: str
```

---

## Alternatives Considered

| Option | Reason for Rejection |
|--------|---------------------|
| Direct provider SDK calls in workers | Tight coupling to a single provider. Changing providers requires modifying every worker. No local development without API keys. |
| LiteLLM / unified SDK | Adds an external dependency that may lag behind provider API changes. Less control over prompt optimization and error handling per provider. |
| API Gateway translation layer | Adds network hop and operational complexity. The translation logic still needs to exist somewhere; the adapter pattern keeps it in-process and testable. |

---

## When to Reconsider

This decision should be revisited if:

- A mature, well-maintained unified LLM SDK (like LiteLLM) achieves broad adoption and covers all our required providers with acceptable prompt control.
- The system consolidates on a single LLM provider with a long-term contract, making multi-provider support unnecessary.
- Provider-specific features (e.g., structured output modes) become so critical that the common interface creates significant friction.
