"""
Tests for shared/llm_adapter.py — pluggable LLM provider adapters.

Verifies the factory, OpenAI/Ollama adapters with mocked clients,
retry logic with exponential backoff, and error handling when all
retries are exhausted.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch, PropertyMock

import pytest

from shared.config import Settings
from shared.llm_adapter import (
    LLMError,
    OllamaAdapter,
    OpenAIAdapter,
    _retry_with_backoff,
    create_llm_adapter,
)


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------

class TestCreateLlmAdapter:
    """Verify the factory dispatches to the correct adapter."""

    def test_factory_creates_openai_adapter(self, settings):
        adapter = create_llm_adapter(settings)
        assert isinstance(adapter, OpenAIAdapter)

    def test_factory_creates_ollama_adapter(self):
        s = Settings(
            LLM_PROVIDER="ollama",
            LLM_MODEL="llama3",
            OLLAMA_BASE_URL="http://localhost:11434",
            OPENAI_API_KEY=None,
        )
        adapter = create_llm_adapter(s)
        assert isinstance(adapter, OllamaAdapter)

    def test_factory_raises_when_openai_key_missing(self):
        s = Settings(
            LLM_PROVIDER="openai",
            LLM_MODEL="gpt-4o-mini",
            OPENAI_API_KEY=None,
        )
        with pytest.raises(ValueError, match="OPENAI_API_KEY must be set"):
            create_llm_adapter(s)


# ---------------------------------------------------------------------------
# OpenAI Adapter
# ---------------------------------------------------------------------------

class TestOpenAIAdapter:
    """Verify the OpenAI adapter calls the client and returns the response."""

    @patch("shared.llm_adapter.openai.OpenAI")
    def test_complete_returns_model_response(self, mock_openai_cls):
        # Set up the mock chain: client.chat.completions.create(...)
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        mock_message = MagicMock()
        mock_message.content = '{"document_type": "INVOICE", "confidence": 0.9}'

        mock_choice = MagicMock()
        mock_choice.message = mock_message

        mock_usage = MagicMock()
        mock_usage.prompt_tokens = 50
        mock_usage.completion_tokens = 20
        mock_usage.total_tokens = 70

        mock_response = MagicMock()
        mock_response.choices = [mock_choice]
        mock_response.usage = mock_usage

        mock_client.chat.completions.create.return_value = mock_response

        adapter = OpenAIAdapter(api_key="sk-test", model="gpt-4o-mini")
        result = adapter.complete("Classify this document", system_prompt="You are a classifier")

        assert "INVOICE" in result
        mock_client.chat.completions.create.assert_called_once()
        call_kwargs = mock_client.chat.completions.create.call_args
        assert call_kwargs.kwargs["model"] == "gpt-4o-mini"

    @patch("shared.llm_adapter.openai.OpenAI")
    def test_complete_sends_system_prompt_when_provided(self, mock_openai_cls):
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        mock_message = MagicMock()
        mock_message.content = "response"
        mock_choice = MagicMock()
        mock_choice.message = mock_message
        mock_response = MagicMock()
        mock_response.choices = [mock_choice]
        mock_response.usage = None
        mock_client.chat.completions.create.return_value = mock_response

        adapter = OpenAIAdapter(api_key="sk-test", model="gpt-4o-mini")
        adapter.complete("user prompt", system_prompt="system prompt")

        call_kwargs = mock_client.chat.completions.create.call_args
        messages = call_kwargs.kwargs["messages"]
        assert messages[0]["role"] == "system"
        assert messages[0]["content"] == "system prompt"
        assert messages[1]["role"] == "user"

    @patch("shared.llm_adapter.openai.OpenAI")
    def test_complete_without_system_prompt(self, mock_openai_cls):
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        mock_message = MagicMock()
        mock_message.content = "response"
        mock_choice = MagicMock()
        mock_choice.message = mock_message
        mock_response = MagicMock()
        mock_response.choices = [mock_choice]
        mock_response.usage = None
        mock_client.chat.completions.create.return_value = mock_response

        adapter = OpenAIAdapter(api_key="sk-test", model="gpt-4o-mini")
        adapter.complete("user prompt")

        call_kwargs = mock_client.chat.completions.create.call_args
        messages = call_kwargs.kwargs["messages"]
        # Only user message, no system message
        assert len(messages) == 1
        assert messages[0]["role"] == "user"


# ---------------------------------------------------------------------------
# Ollama Adapter
# ---------------------------------------------------------------------------

class TestOllamaAdapter:
    """Verify the Ollama adapter sends HTTP requests and parses responses."""

    @patch("shared.llm_adapter.httpx.Client")
    def test_complete_returns_model_response(self, mock_httpx_cls):
        mock_client = MagicMock()
        mock_httpx_cls.return_value = mock_client

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "response": '{"document_type": "CONTRACT"}',
            "prompt_eval_count": 100,
            "eval_count": 30,
        }
        mock_response.raise_for_status = MagicMock()
        mock_client.post.return_value = mock_response

        adapter = OllamaAdapter(base_url="http://localhost:11434", model="llama3")
        result = adapter.complete("Classify this")

        assert "CONTRACT" in result
        mock_client.post.assert_called_once()
        call_args = mock_client.post.call_args
        assert "/api/generate" in call_args.args[0]

    @patch("shared.llm_adapter.httpx.Client")
    def test_complete_includes_system_prompt(self, mock_httpx_cls):
        mock_client = MagicMock()
        mock_httpx_cls.return_value = mock_client

        mock_response = MagicMock()
        mock_response.json.return_value = {"response": "ok"}
        mock_response.raise_for_status = MagicMock()
        mock_client.post.return_value = mock_response

        adapter = OllamaAdapter(base_url="http://localhost:11434", model="llama3")
        adapter.complete("user prompt", system_prompt="system prompt")

        call_kwargs = mock_client.post.call_args
        payload = call_kwargs.kwargs["json"]
        assert payload["system"] == "system prompt"
        assert payload["prompt"] == "user prompt"
        assert payload["stream"] is False

    @patch("shared.llm_adapter.httpx.Client")
    def test_complete_strips_trailing_slash_from_base_url(self, mock_httpx_cls):
        mock_client = MagicMock()
        mock_httpx_cls.return_value = mock_client

        mock_response = MagicMock()
        mock_response.json.return_value = {"response": "ok"}
        mock_response.raise_for_status = MagicMock()
        mock_client.post.return_value = mock_response

        adapter = OllamaAdapter(base_url="http://localhost:11434/", model="llama3")
        adapter.complete("test")

        url = mock_client.post.call_args.args[0]
        assert url == "http://localhost:11434/api/generate"


# ---------------------------------------------------------------------------
# Retry Logic
# ---------------------------------------------------------------------------

class TestRetryWithBackoff:
    """Verify exponential backoff retry behavior."""

    @patch("shared.llm_adapter.time.sleep")
    def test_returns_on_first_success(self, mock_sleep):
        fn = MagicMock(return_value="success")
        result = _retry_with_backoff(fn, max_retries=3)
        assert result == "success"
        assert fn.call_count == 1
        mock_sleep.assert_not_called()

    @patch("shared.llm_adapter.time.sleep")
    def test_retries_on_failure_then_succeeds(self, mock_sleep):
        # Fail twice, succeed on third attempt
        fn = MagicMock(side_effect=[RuntimeError("fail"), RuntimeError("fail"), "success"])
        result = _retry_with_backoff(fn, max_retries=3)
        assert result == "success"
        assert fn.call_count == 3
        assert mock_sleep.call_count == 2  # Slept before retry 2 and 3

    @patch("shared.llm_adapter.time.sleep")
    def test_raises_llm_error_after_all_retries_exhausted(self, mock_sleep):
        fn = MagicMock(side_effect=RuntimeError("persistent failure"))
        with pytest.raises(LLMError, match="failed after 3 attempts"):
            _retry_with_backoff(fn, max_retries=3)
        assert fn.call_count == 3

    @patch("shared.llm_adapter.time.sleep")
    def test_original_exception_is_chained(self, mock_sleep):
        original = ValueError("original error")
        fn = MagicMock(side_effect=original)
        with pytest.raises(LLMError) as exc_info:
            _retry_with_backoff(fn, max_retries=1)
        assert exc_info.value.__cause__ is original

    @patch("shared.llm_adapter.time.sleep")
    def test_single_retry_fails_immediately(self, mock_sleep):
        fn = MagicMock(side_effect=RuntimeError("fail"))
        with pytest.raises(LLMError):
            _retry_with_backoff(fn, max_retries=1)
        assert fn.call_count == 1
        # No sleep when max_retries=1 (fails on first and only attempt)
        mock_sleep.assert_not_called()
