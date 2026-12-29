"""Tests for seeknal.ask.agents.providers — provider factory."""

from __future__ import annotations

import importlib.util

import pytest

from seeknal.ask.agents.providers import (
    SUPPORTED_PROVIDERS,
    get_model_string,
    resolve_provider_config,
)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    """Strip provider-related env vars so each test starts from a known state."""
    for key in (
        "SEEKNAL_ASK_LLM_PROVIDER", "SEEKNAL_ASK_MODEL",
        "GOOGLE_API_KEY",
        "OPENAI_API_KEY", "OPENAI_BASE_URL", "SEEKNAL_ASK_OPENAI_BASE_URL",
        "ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "SEEKNAL_ASK_ANTHROPIC_BASE_URL",
        "SEEKNAL_ASK_OLLAMA_URL", "OLLAMA_BASE_URL",
    ):
        # Set first, so that a value the code under test sets is removed again.
        monkeypatch.setenv(key, "")
        monkeypatch.delenv(key)


# ---------------------------------------------------------------------------
# SUPPORTED_PROVIDERS is stable
# ---------------------------------------------------------------------------


def test_supported_providers_includes_all_four():
    assert set(SUPPORTED_PROVIDERS) == {"google", "ollama", "openai", "anthropic"}


# ---------------------------------------------------------------------------
# resolve_provider_config — defaults and env resolution
# ---------------------------------------------------------------------------


def test_google_default_model_and_api_key_from_env(monkeypatch):
    monkeypatch.setenv("GOOGLE_API_KEY", "sk-google-test")
    cfg = resolve_provider_config(provider="google")
    assert cfg["provider"] == "google"
    assert cfg["model"] == "gemini-2.5-flash"
    assert cfg["api_key"] == "sk-google-test"
    assert cfg["base_url"] is None


def test_ollama_default_model_and_optional_base_url(monkeypatch):
    monkeypatch.setenv("SEEKNAL_ASK_OLLAMA_URL", "http://ollama.local:11434")
    cfg = resolve_provider_config(provider="ollama")
    assert cfg["provider"] == "ollama"
    assert cfg["model"] == "llama3.1"
    assert cfg["api_key"] is None
    assert cfg["base_url"] == "http://ollama.local:11434"


def test_openai_default_model_and_env_key(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-openai-test")
    cfg = resolve_provider_config(provider="openai")
    assert cfg["provider"] == "openai"
    assert cfg["model"] == "gpt-4o"
    assert cfg["api_key"] == "sk-openai-test"
    assert cfg["base_url"] is None


def test_openai_honors_base_url_env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    monkeypatch.setenv("SEEKNAL_ASK_OPENAI_BASE_URL", "https://proxy.example/v1")
    cfg = resolve_provider_config(provider="openai")
    assert cfg["base_url"] == "https://proxy.example/v1"


def test_anthropic_default_model_and_env_key(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test")
    cfg = resolve_provider_config(provider="anthropic")
    assert cfg["provider"] == "anthropic"
    assert cfg["model"] == "claude-sonnet-4-6"
    assert cfg["api_key"] == "sk-ant-test"
    assert cfg["base_url"] is None


def test_anthropic_honors_base_url_env(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk")
    monkeypatch.setenv("SEEKNAL_ASK_ANTHROPIC_BASE_URL", "https://api.minimax.io/anthropic")
    cfg = resolve_provider_config(provider="anthropic")
    assert cfg["base_url"] == "https://api.minimax.io/anthropic"


def test_explicit_argument_beats_env(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "from-env")
    cfg = resolve_provider_config(
        provider="openai", model="gpt-5", api_key="from-arg",
        base_url="https://custom/v1",
    )
    assert cfg["model"] == "gpt-5"
    assert cfg["api_key"] == "from-arg"
    assert cfg["base_url"] == "https://custom/v1"


def test_provider_from_env_var(monkeypatch):
    monkeypatch.setenv("SEEKNAL_ASK_LLM_PROVIDER", "anthropic")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk")
    cfg = resolve_provider_config()  # no explicit provider arg
    assert cfg["provider"] == "anthropic"


def test_unsupported_provider_raises(monkeypatch):
    with pytest.raises(ValueError, match="Unsupported LLM provider"):
        resolve_provider_config(provider="bedrock")


# ---------------------------------------------------------------------------
# get_model_string — pydantic-ai model strings
# ---------------------------------------------------------------------------


def test_google_model_string(monkeypatch):
    monkeypatch.setenv("GOOGLE_API_KEY", "sk")
    assert get_model_string(provider="google") == "google:gemini-2.5-flash"


@pytest.mark.parametrize("model", ["google-gla:gemini-2.5-pro", "google:gemini-2.5-pro"])
def test_google_model_name_may_carry_a_prefix(monkeypatch, model):
    monkeypatch.setenv("GOOGLE_API_KEY", "sk")
    assert get_model_string(provider="google", model=model) == "google:gemini-2.5-pro"
    monkeypatch.setenv("SEEKNAL_ASK_MODEL", model)
    assert get_model_string(provider="google") == "google:gemini-2.5-pro"


def test_google_model_string_bridges_an_explicit_api_key(monkeypatch):
    get_model_string(provider="google", api_key="from-arg")
    assert os.environ.get("GOOGLE_API_KEY") == "from-arg"


@pytest.mark.parametrize("provider", SUPPORTED_PROVIDERS)
def test_pydantic_ai_builds_the_model_of_each_provider(monkeypatch, provider):
    """Builds the client only; nothing is sent."""
    from pydantic_ai.models import infer_model

    expected = {
        "google": "GoogleModel",
        "ollama": "OllamaModel",
        "openai": "OpenAIResponsesModel",
        "anthropic": "AnthropicModel",
    }
    kwargs = {"base_url": "http://127.0.0.1:9/v1"} if provider == "ollama" else {"api_key": "sk"}
    model_string = get_model_string(provider=provider, **kwargs)
    if provider == "anthropic" and importlib.util.find_spec("anthropic") is None:
        # The package is optional: pydantic-ai knows the prefix and names the package.
        with pytest.raises(ImportError, match="anthropic"):
            infer_model(model_string)
        return
    model = infer_model(model_string)
    assert type(model).__name__ == expected[provider]
    assert model.model_name == model_string.partition(":")[2]


@pytest.mark.parametrize(
    "configured, expected",
    [
        ("google-gla:gemini-2.5-flash", "google:gemini-2.5-flash"),
        ("google:gemini-2.5-flash", "google:gemini-2.5-flash"),
        ("openai:gpt-4o-mini", "openai:gpt-4o-mini"),
        ("openai-chat:gpt-4o-mini", "openai-chat:gpt-4o-mini"),
        ("ollama:llama3.1", "ollama:llama3.1"),
        ("bedrock:model", None),
        ("gemini-2.5-flash", None),
        (None, None),
    ],
)
def test_project_summarization_model(configured, expected):
    from seeknal.ask.agents.agent import _project_summarization_model

    assert _project_summarization_model(configured, "openai:gpt-4o") == expected


def test_ollama_model_string():
    assert get_model_string(provider="ollama") == "ollama:llama3.1"


def test_ollama_model_string_bridges_base_url(monkeypatch):
    get_model_string(provider="ollama", base_url="http://x:1/")
    assert os.environ.get("OLLAMA_BASE_URL") == "http://x:1/"


def test_openai_model_string_requires_api_key():
    with pytest.raises(ValueError, match="OpenAI API key required"):
        get_model_string(provider="openai")


def test_openai_model_string_happy_path(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-openai")
    assert get_model_string(provider="openai") == "openai:gpt-4o"


def test_openai_model_string_honors_custom_model(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    assert get_model_string(provider="openai", model="gpt-4o-mini") == "openai:gpt-4o-mini"


def test_openai_bridges_base_url(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    get_model_string(
        provider="openai",
        base_url="https://azure-openai.example/openai/deployments/x",
    )
    assert os.environ.get("OPENAI_BASE_URL") == (
        "https://azure-openai.example/openai/deployments/x"
    )


@pytest.mark.parametrize("source", ["argument", "SEEKNAL_ASK_OPENAI_BASE_URL", "OPENAI_BASE_URL"])
def test_openai_with_a_custom_base_url_uses_chat_completions(monkeypatch, source):
    """OpenAI-compatible servers may offer only Chat Completions. Nothing is sent."""
    from pydantic_ai.models import infer_model

    url = "http://127.0.0.1:9/v1"
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    if source != "argument":
        monkeypatch.setenv(source, url)
    model_string = get_model_string(
        provider="openai", model="some-model", base_url=url if source == "argument" else None
    )
    assert model_string == "openai-chat:some-model"
    model = infer_model(model_string)
    assert type(model).__name__ == "OpenAIChatModel"
    assert model.base_url.rstrip("/") == url


OPENAI_ADDRESSES = [
    "https://api.openai.com/v1", "https://eu.api.openai.com/v1", " https://API.openai.com:443/v1/ "
]


@pytest.mark.parametrize("url", OPENAI_ADDRESSES)
@pytest.mark.parametrize("source", ["argument", "SEEKNAL_ASK_OPENAI_BASE_URL", "OPENAI_BASE_URL"])
def test_openai_at_its_own_address_keeps_the_responses_api(monkeypatch, source, url):
    """OpenAI offers some models only through Responses. Nothing is sent."""
    from pydantic_ai.models import infer_model

    from seeknal.ask.agents.agent import _project_summarization_model

    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    if source != "argument":
        monkeypatch.setenv(source, url)
    model_string = get_model_string(
        provider="openai", model="some-model", base_url=url if source == "argument" else None
    )
    assert model_string == "openai:some-model"
    assert type(infer_model(model_string)).__name__ == "OpenAIResponsesModel"
    assert _project_summarization_model("openai:small", model_string) == "openai:small"


@pytest.mark.parametrize(
    "url", ["https://api.openai.com.example.test/v1", "https://notapi.openai.com/v1",
            "https://proxy.example.test/api.openai.com/v1"]
)
def test_an_address_that_only_looks_like_openai_uses_chat_completions(monkeypatch, url):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    assert get_model_string(provider="openai", base_url=url) == "openai-chat:gpt-4o"


@pytest.mark.parametrize(("used", "other", "expected"), [
    ("https://api.openai.com/v1", "http://127.0.0.1:9/v1", "openai:gpt-4o"),
    ("http://127.0.0.1:9/v1", "https://api.openai.com/v1", "openai-chat:gpt-4o"),
])
def test_the_api_follows_the_address_that_is_used(monkeypatch, used, other, expected):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    monkeypatch.setenv("OPENAI_BASE_URL", used)
    monkeypatch.setenv("SEEKNAL_ASK_OPENAI_BASE_URL", other)
    assert get_model_string(provider="openai") == expected
    assert os.environ.get("OPENAI_BASE_URL") == used


def test_a_blank_openai_base_url_counts_as_unset(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    monkeypatch.setenv("OPENAI_BASE_URL", " ")
    assert get_model_string(provider="openai") == "openai:gpt-4o"


def test_a_blank_seeknal_openai_base_url_is_not_passed_on(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk")
    monkeypatch.setenv("SEEKNAL_ASK_OPENAI_BASE_URL", " ")
    assert get_model_string(provider="openai") == "openai:gpt-4o"
    assert os.environ.get("OPENAI_BASE_URL") is None


@pytest.mark.parametrize("name", ["SEEKNAL_ASK_OPENAI_BASE_URL", "OPENAI_BASE_URL"])
@pytest.mark.parametrize("main", ["openai-chat:some-model", "google:gemini-2.5-flash"])
@pytest.mark.parametrize("configured", ["openai:small-model", "openai-chat:small-model"])
def test_summarization_model_follows_the_custom_base_url(monkeypatch, name, main, configured):
    from seeknal.ask.agents.agent import _project_summarization_model

    monkeypatch.setenv(name, "http://127.0.0.1:9/v1")
    assert _project_summarization_model(configured, main) == "openai-chat:small-model"


def test_anthropic_model_string_requires_api_key():
    with pytest.raises(ValueError, match="Anthropic API key required"):
        get_model_string(provider="anthropic")


def test_anthropic_model_string_happy_path(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant")
    assert get_model_string(provider="anthropic") == "anthropic:claude-sonnet-4-6"


def test_anthropic_bridges_base_url(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk")
    get_model_string(
        provider="anthropic",
        base_url="https://api.minimax.io/anthropic",
    )
    assert os.environ.get("ANTHROPIC_BASE_URL") == "https://api.minimax.io/anthropic"


def test_unsupported_provider_on_get_model_string():
    with pytest.raises(ValueError, match="Unsupported LLM provider"):
        get_model_string(provider="bedrock")


# ``os`` import needed by env-bridging tests.
import os  # noqa: E402
