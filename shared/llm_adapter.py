"""
Adapter pattern for pluggable LLM providers.

Supports OpenAI-compatible APIs and local Ollama instances behind a unified
interface. The factory function ``create_llm_adapter`` inspects the application
settings and returns the appropriate implementation.

All adapters include:
- Exponential backoff with jitter (3 retries)
- Token usage logging for cost attribution
- Structured error handling
"""

from __future__ import annotations

import abc
import logging
import random
import time
from typing import Optional

import httpx
import openai

from shared.config import Settings

logger = logging.getLogger(__name__)

# ── Constants ────────────────────────────────────────────────────────────────

MAX_RETRIES = 3
BASE_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 30.0


# ── Abstract Base ────────────────────────────────────────────────────────────


class LLMAdapter(abc.ABC):
    """Unified interface for LLM completion providers.

    Subclasses must implement :meth:`complete`, which accepts a user prompt
    and an optional system prompt and returns the model's text response.
    """

    @abc.abstractmethod
    def complete(self, prompt: str, *, system_prompt: Optional[str] = None) -> str:
        """Generate a completion for the given prompt.

        Args:
            prompt: The user-facing prompt or instruction.
            system_prompt: Optional system-level instruction that sets the
                model's persona or constraints.

        Returns:
            The model's text response.

        Raises:
            LLMError: If the request fails after all retries.
        """
        ...


class LLMError(Exception):
    """Raised when an LLM request fails after exhausting retries."""


# ── Retry Helper ─────────────────────────────────────────────────────────────


def _retry_with_backoff(fn, *, max_retries: int = MAX_RETRIES) -> str:
    """Execute *fn* with exponential backoff and jitter.

    Args:
        fn: Zero-argument callable that returns a string.
        max_retries: Number of retry attempts.

    Returns:
        The string result of *fn*.

    Raises:
        LLMError: If all attempts fail.
    """
    last_exception: Optional[Exception] = None

    for attempt in range(1, max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            last_exception = exc
            if attempt == max_retries:
                break

            backoff = min(BASE_BACKOFF_SECONDS * (2 ** (attempt - 1)), MAX_BACKOFF_SECONDS)
            jitter = random.uniform(0, backoff * 0.5)
            wait = backoff + jitter

            logger.warning(
                "LLM request failed (attempt %d/%d): %s — retrying in %.1fs",
                attempt,
                max_retries,
                exc,
                wait,
            )
            time.sleep(wait)

    raise LLMError(
        f"LLM request failed after {max_retries} attempts: {last_exception}"
    ) from last_exception


# ── OpenAI Adapter ───────────────────────────────────────────────────────────


class OpenAIAdapter(LLMAdapter):
    """LLM adapter for OpenAI-compatible APIs (GPT-4o, GPT-4o-mini, etc.).

    Args:
        api_key: OpenAI API key.
        model: Model identifier (e.g. ``gpt-4o-mini``).
    """

    def __init__(self, api_key: str, model: str) -> None:
        self._client = openai.OpenAI(api_key=api_key)
        self._model = model

    def complete(self, prompt: str, *, system_prompt: Optional[str] = None) -> str:
        """Send a chat completion request to the OpenAI API.

        Logs token usage for cost tracking and observability.
        """

        def _call() -> str:
            messages: list[dict[str, str]] = []
            if system_prompt:
                messages.append({"role": "system", "content": system_prompt})
            messages.append({"role": "user", "content": prompt})

            response = self._client.chat.completions.create(
                model=self._model,
                messages=messages,
                temperature=0.1,
            )

            # Log token usage
            usage = response.usage
            if usage:
                logger.info(
                    "OpenAI token usage: model=%s prompt_tokens=%d completion_tokens=%d total_tokens=%d",
                    self._model,
                    usage.prompt_tokens,
                    usage.completion_tokens,
                    usage.total_tokens,
                )

            return response.choices[0].message.content or ""

        return _retry_with_backoff(_call)


# ── Ollama Adapter ───────────────────────────────────────────────────────────


class OllamaAdapter(LLMAdapter):
    """LLM adapter for locally-hosted Ollama models.

    Communicates with the Ollama HTTP API at ``/api/generate`` for simple
    completions. No API key required.

    Args:
        base_url: Ollama server base URL (e.g. ``http://localhost:11434``).
        model: Model identifier (e.g. ``llama3``, ``mistral``).
    """

    def __init__(self, base_url: str, model: str) -> None:
        self._base_url = base_url.rstrip("/")
        self._model = model
        self._client = httpx.Client(timeout=120.0)

    def complete(self, prompt: str, *, system_prompt: Optional[str] = None) -> str:
        """Send a generation request to the Ollama API.

        Uses the ``/api/generate`` endpoint with streaming disabled.
        Logs approximate token usage from the response metadata.
        """

        def _call() -> str:
            payload: dict = {
                "model": self._model,
                "prompt": prompt,
                "stream": False,
                "options": {"temperature": 0.1},
            }
            if system_prompt:
                payload["system"] = system_prompt

            response = self._client.post(
                f"{self._base_url}/api/generate",
                json=payload,
            )
            response.raise_for_status()
            data = response.json()

            # Log token usage from Ollama response metadata
            prompt_tokens = data.get("prompt_eval_count", 0)
            completion_tokens = data.get("eval_count", 0)
            logger.info(
                "Ollama token usage: model=%s prompt_tokens=%d completion_tokens=%d total_tokens=%d",
                self._model,
                prompt_tokens,
                completion_tokens,
                prompt_tokens + completion_tokens,
            )

            return data.get("response", "")

        return _retry_with_backoff(_call)


# ── Factory ──────────────────────────────────────────────────────────────────


def create_llm_adapter(config: Settings) -> LLMAdapter:
    """Instantiate the correct LLM adapter based on application configuration.

    Args:
        config: Application settings specifying the provider and model.

    Returns:
        A ready-to-use :class:`LLMAdapter` instance.

    Raises:
        ValueError: If the configured provider is unsupported or missing
            required credentials.
    """
    if config.LLM_PROVIDER == "openai":
        if not config.OPENAI_API_KEY:
            raise ValueError(
                "OPENAI_API_KEY must be set when LLM_PROVIDER is 'openai'. "
                "Set it in your environment or .env file."
            )
        logger.info("Initializing OpenAI adapter: model=%s", config.LLM_MODEL)
        return OpenAIAdapter(api_key=config.OPENAI_API_KEY, model=config.LLM_MODEL)

    if config.LLM_PROVIDER == "ollama":
        logger.info(
            "Initializing Ollama adapter: model=%s base_url=%s",
            config.LLM_MODEL,
            config.OLLAMA_BASE_URL,
        )
        return OllamaAdapter(base_url=config.OLLAMA_BASE_URL, model=config.LLM_MODEL)

    raise ValueError(
        f"Unsupported LLM_PROVIDER: {config.LLM_PROVIDER!r}. "
        "Supported values: 'openai', 'ollama'."
    )
