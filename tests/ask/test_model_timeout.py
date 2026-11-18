"""Tests for per-request LLM model timeout and bounded retry wrapper."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic_ai import Agent
from pydantic_ai.exceptions import UsageLimitExceeded
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    ModelResponseStreamEvent,
    PartDeltaEvent,
    TextPart,
    TextPartDelta,
    UserPromptPart,
)
from pydantic_ai.models import Model, ModelRequestParameters, StreamedResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.wrapper import WrapperModel
from pydantic_ai.profiles import ModelProfile
from pydantic_ai.settings import ModelSettings

from seeknal.ask.agents.model_timeout import (
    ModelRequestTimeoutError,
    TimeoutModel,
)
from seeknal.ask.config import (
    get_model_timeout_retries,
    get_model_timeout_seconds,
)


def _sample_messages(prompt: str = "secret prompt text") -> list[ModelMessage]:
    return [ModelRequest(parts=[UserPromptPart(content=prompt)])]


class _ProviderServerTimeoutError(TimeoutError):
    """Fake provider/transport TimeoutError subclass (e.g. aiohttp ServerTimeoutError)."""


class _FakeStreamedResponse(StreamedResponse):
    """Minimal StreamedResponse for testing custom event streams."""

    def __init__(
        self,
        model_request_parameters: ModelRequestParameters,
        events_fn,
        model_name: str = "gemini-2.5-pro",
    ) -> None:
        super().__init__(model_request_parameters=model_request_parameters)
        self._events_fn = events_fn
        self._model_name = model_name

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        async for event in self._events_fn():
            yield event

    async def close_stream(self) -> None:
        pass

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def provider_name(self) -> str | None:
        return "google-gla"

    @property
    def provider_url(self) -> str | None:
        return None

    @property
    def timestamp(self):
        from datetime import datetime, timezone

        return datetime.now(timezone.utc)


class _FakeModel(Model):
    """Deterministic offline Model for testing request and request_stream behavior."""

    def __init__(
        self,
        *,
        request_fn=None,
        stream_open_fn=None,
        stream_events_fn=None,
        model_name: str = "gemini-2.5-pro",
        system: str = "google-gla",
        settings: ModelSettings | None = None,
        profile: ModelProfile | None = None,
    ) -> None:
        super().__init__(
            settings=settings,
            profile=profile
            or ModelProfile(
                supports_json_schema_output=True,
                supports_json_object_output=True,
            ),
        )
        self._request_fn = request_fn
        self._stream_open_fn = stream_open_fn
        self._stream_events_fn = stream_events_fn
        self._model_name = model_name
        self._system = system
        self.request_calls = 0
        self.stream_open_calls = 0
        self.stream_exit_calls = 0

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def system(self) -> str:
        return self._system

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        self.request_calls += 1
        if self._request_fn is not None:
            return await self._request_fn(self.request_calls, messages)
        await asyncio.Event().wait()
        return ModelResponse(parts=[TextPart(content="unreachable")])

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context=None,
    ) -> AsyncGenerator[StreamedResponse]:
        self.stream_open_calls += 1
        call_num = self.stream_open_calls
        try:
            if self._stream_open_fn is not None:
                await self._stream_open_fn(call_num)

            async def _events():
                if self._stream_events_fn is not None:
                    async for ev in self._stream_events_fn(call_num):
                        yield ev

            yield _FakeStreamedResponse(
                model_request_parameters=model_request_parameters,
                events_fn=_events,
                model_name=self._model_name,
            )
        finally:
            self.stream_exit_calls += 1


def test_stalled_request_raises_model_request_timeout_error():
    """A stalled request() raises ModelRequestTimeoutError within roughly the timeout."""

    async def _run():
        inner = _FakeModel(model_name="gemini-2.5-pro", system="google-gla")
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=0)

        assert isinstance(wrapper, WrapperModel)
        assert issubclass(ModelRequestTimeoutError, TimeoutError)

        started = time.monotonic()
        with pytest.raises(ModelRequestTimeoutError) as exc_info:
            await wrapper.request(
                _sample_messages("SUPER_SECRET_PROMPT"),
                None,
                ModelRequestParameters(),
            )
        elapsed = time.monotonic() - started

        assert 0.15 <= elapsed < 5.0
        assert inner.request_calls == 1
        msg = str(exc_info.value)
        assert "google-gla:gemini-2.5-pro" in msg
        assert "0.2" in msg
        assert "1 attempt" in msg
        assert "SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS" in msg
        assert "model_timeout_seconds" in msg
        assert "SUPER_SECRET_PROMPT" not in msg

    asyncio.run(_run())


def test_request_retry_succeeds_on_second_attempt_and_logs_warning(caplog):
    """First attempt stalls, second succeeds, one WARNING logged without prompt/secrets."""

    async def _flaky_request(call_num: int, _messages):
        if call_num == 1:
            await asyncio.Event().wait()
        return ModelResponse(parts=[TextPart(content="recovered answer")])

    async def _run():
        inner = _FakeModel(
            request_fn=_flaky_request,
            model_name="gemini-2.5-pro",
            system="google-gla",
        )
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=1)

        with caplog.at_level("WARNING"):
            response = await wrapper.request(
                _sample_messages("CONFIDENTIAL_QUERY_TEXT"),
                None,
                ModelRequestParameters(),
            )

        assert inner.request_calls == 2
        assert response.parts[0].content == "recovered answer"
        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1
        assert "google-gla:gemini-2.5-pro" in warnings[0].getMessage()
        assert "CONFIDENTIAL_QUERY_TEXT" not in warnings[0].getMessage()

    asyncio.run(_run())


def test_request_with_zero_retries_does_not_retry(caplog):
    """With retries=0 there is no second attempt and no retry warning."""

    async def _run():
        inner = _FakeModel(model_name="gemini-2.5-pro", system="google-gla")
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=0)

        with caplog.at_level("WARNING"):
            with pytest.raises(ModelRequestTimeoutError) as exc_info:
                await wrapper.request(
                    _sample_messages(), None, ModelRequestParameters()
                )

        assert inner.request_calls == 1
        assert exc_info.value.attempts == 1
        assert "1 attempt" in str(exc_info.value)
        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 0

    asyncio.run(_run())


def test_stalled_stream_open_retries_and_raises_with_cleanup(caplog):
    """A stalled stream open retries up to max_retries, closes inner CM, and raises."""

    async def _stall_open(_call_num: int):
        await asyncio.Event().wait()

    async def _run():
        inner = _FakeModel(stream_open_fn=_stall_open)
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=1)

        with caplog.at_level("WARNING"):
            with pytest.raises(ModelRequestTimeoutError) as exc_info:
                async with wrapper.request_stream(
                    _sample_messages(), None, ModelRequestParameters()
                ) as stream:
                    async for _ in stream:
                        pass

        assert inner.stream_open_calls == 2
        assert inner.stream_exit_calls == 2
        assert exc_info.value.attempts == 2
        assert "2 attempts" in str(exc_info.value)
        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 1

    asyncio.run(_run())


def test_stream_yields_one_event_then_stalls_is_not_retried(caplog):
    """A stream that yields one event and then stalls raises without retrying."""

    async def _one_then_stall(_call_num: int):
        yield PartDeltaEvent(index=0, delta=TextPartDelta(content_delta="first"))
        await asyncio.Event().wait()

    async def _run():
        inner = _FakeModel(stream_events_fn=_one_then_stall)
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=2)

        received = []
        with caplog.at_level("WARNING"):
            with pytest.raises(ModelRequestTimeoutError) as exc_info:
                async with wrapper.request_stream(
                    _sample_messages(), None, ModelRequestParameters()
                ) as stream:
                    async for event in stream:
                        received.append(event)

        assert len(received) == 1
        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        assert exc_info.value.attempts == 1
        warnings = [r for r in caplog.records if r.levelname == "WARNING"]
        assert len(warnings) == 0

    asyncio.run(_run())


def test_slow_progressing_stream_completes_when_gaps_below_timeout():
    """A stream whose per-event gaps are shorter than timeout completes even if total time > timeout."""

    async def _steady_stream(_messages, _info: AgentInfo) -> AsyncIterator[str]:
        for i in range(12):
            await asyncio.sleep(0.05)
            yield f"chunk-{i} "

    async def _run():
        fn_model = FunctionModel(
            stream_function=_steady_stream, model_name="steady-model"
        )
        wrapper = TimeoutModel(fn_model, timeout_seconds=0.5, max_retries=0)
        agent = Agent(wrapper)

        started = time.monotonic()
        async with agent.run_stream("hello") as result:
            output = await result.get_output()
        elapsed = time.monotonic() - started

        assert elapsed > 0.5
        assert elapsed < 5.0
        assert output == "".join(f"chunk-{i} " for i in range(12))

    asyncio.run(_run())


def test_end_to_end_agent_surfaces_model_request_timeout_error():
    """End-to-end through pydantic-ai Agent: stalled request and stream raise ModelRequestTimeoutError."""

    async def _stall_fn(_messages, _info: AgentInfo) -> ModelResponse:
        await asyncio.Event().wait()
        return ModelResponse(parts=[TextPart(content="never")])

    async def _stall_stream(_messages, _info: AgentInfo) -> AsyncIterator[str]:
        await asyncio.Event().wait()
        yield "never"

    async def _run():
        fn_model = FunctionModel(
            _stall_fn, stream_function=_stall_stream, model_name="gemini-2.5-pro"
        )
        wrapper = TimeoutModel(fn_model, timeout_seconds=0.2, max_retries=0)
        agent = Agent(wrapper)

        with pytest.raises(ModelRequestTimeoutError) as exc_run:
            await agent.run("question")
        assert "gemini-2.5-pro" in str(exc_run.value)

        with pytest.raises(ModelRequestTimeoutError) as exc_stream:
            async with agent.run_stream("question") as stream_res:
                await stream_res.get_output()
        assert "gemini-2.5-pro" in str(exc_stream.value)

    asyncio.run(_run())


@pytest.mark.parametrize(
    "exc_to_raise",
    [
        RuntimeError("429 Too Many Requests"),
        ValueError("invalid parameter"),
        UsageLimitExceeded("request_limit=100 reached"),
    ],
)
def test_non_timeout_exceptions_propagate_unchanged_without_retry(
    exc_to_raise, caplog
):
    """Non-timeout exceptions propagate immediately on the first attempt without retry."""

    async def _raise_err(_call_num: int, _messages):
        raise exc_to_raise

    async def _run():
        inner = _FakeModel(request_fn=_raise_err)
        wrapper = TimeoutModel(inner, timeout_seconds=0.3, max_retries=2)

        with caplog.at_level("WARNING"):
            with pytest.raises(type(exc_to_raise)) as exc_info:
                await wrapper.request(
                    _sample_messages(), None, ModelRequestParameters()
                )

        assert exc_info.value is exc_to_raise
        assert inner.request_calls == 1
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    asyncio.run(_run())


def test_provider_timeout_error_subclass_in_request_propagates_unchanged(caplog):
    """An inner request() raising a TimeoutError subclass before deadline is not retried or wrapped."""
    provider_err = _ProviderServerTimeoutError("aiohttp server timeout")

    async def _raise_provider_timeout(_call_num: int, _messages):
        raise provider_err

    async def _run():
        inner = _FakeModel(request_fn=_raise_provider_timeout)
        wrapper = TimeoutModel(inner, timeout_seconds=0.3, max_retries=2)

        with caplog.at_level("WARNING"):
            with pytest.raises(_ProviderServerTimeoutError) as exc_info:
                await wrapper.request(
                    _sample_messages(), None, ModelRequestParameters()
                )

        assert exc_info.value is provider_err
        assert not isinstance(exc_info.value, ModelRequestTimeoutError)
        assert inner.request_calls == 1
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    asyncio.run(_run())


def test_provider_timeout_error_subclass_in_stream_open_propagates_unchanged(caplog):
    """An inner request_stream() open raising a TimeoutError subclass is not retried or wrapped."""
    provider_err = _ProviderServerTimeoutError("provider connect timeout on open")

    async def _raise_on_open(_call_num: int):
        raise provider_err

    async def _run():
        inner = _FakeModel(stream_open_fn=_raise_on_open)
        wrapper = TimeoutModel(inner, timeout_seconds=0.3, max_retries=2)

        with caplog.at_level("WARNING"):
            with pytest.raises(_ProviderServerTimeoutError) as exc_info:
                async with wrapper.request_stream(
                    _sample_messages(), None, ModelRequestParameters()
                ) as stream:
                    async for _ in stream:
                        pass

        assert exc_info.value is provider_err
        assert not isinstance(exc_info.value, ModelRequestTimeoutError)
        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    asyncio.run(_run())


def test_provider_timeout_error_subclass_in_stream_event_propagates_unchanged(caplog):
    """A stream event raising a TimeoutError subclass before deadline is not retried or wrapped."""
    provider_err = _ProviderServerTimeoutError("provider read timeout mid-stream")

    async def _raise_on_event(_call_num: int):
        raise provider_err
        yield  # pragma: no cover

    async def _run():
        inner = _FakeModel(stream_events_fn=_raise_on_event)
        wrapper = TimeoutModel(inner, timeout_seconds=0.3, max_retries=2)

        with caplog.at_level("WARNING"):
            with pytest.raises(_ProviderServerTimeoutError) as exc_info:
                async with wrapper.request_stream(
                    _sample_messages(), None, ModelRequestParameters()
                ) as stream:
                    async for _ in stream:
                        pass

        assert exc_info.value is provider_err
        assert not isinstance(exc_info.value, ModelRequestTimeoutError)
        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    asyncio.run(_run())


def test_lazy_model_resolution_and_delegation():
    """TimeoutModel does not call infer_model on construction and delegates metadata."""

    async def _run():
        # "test:model" would fail if infer_model were called eagerly
        lazy_wrapper = TimeoutModel("test:model", timeout_seconds=30, max_retries=1)
        assert lazy_wrapper._wrapped is None
        assert "test:model" in repr(lazy_wrapper)
        assert lazy_wrapper._wrapped is None

        # On first model request, a misconfigured provider raises the original error (not timeout)
        with pytest.raises(ValueError, match="Unknown provider: test"):
            await lazy_wrapper.request(
                _sample_messages(), None, ModelRequestParameters()
            )

        # Delegation of model_name, system, profile, settings, and model_id
        custom_settings = ModelSettings(temperature=0.2)
        custom_profile = ModelProfile(supports_json_object_output=True)
        inner = _FakeModel(
            model_name="gemini-2.5-pro",
            system="google",
            settings=custom_settings,
            profile=custom_profile,
        )
        wrapper = TimeoutModel(inner, timeout_seconds=60, max_retries=1)
        assert wrapper.model_name == "gemini-2.5-pro"
        assert wrapper.system == "google"
        assert wrapper.model_id == "google:gemini-2.5-pro"
        assert wrapper.settings == custom_settings
        assert wrapper.profile == inner.profile
        assert wrapper.profile.supports_json_object_output is True

        # CostTracking pricing resolution via wrapper.model_id
        from pydantic_ai_shields import CostTracking

        cost_tracker = CostTracking()
        cost = cost_tracker._calculate_cost(wrapper.model_id, 1000, 1000)
        assert cost is not None and cost > 0

    asyncio.run(_run())


def test_config_resolvers_for_timeout_and_retries(monkeypatch):
    """Verify precedence, 0, invalid values, and retry clamping."""
    monkeypatch.delenv("SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("SEEKNAL_ASK_MODEL_TIMEOUT_RETRIES", raising=False)

    assert get_model_timeout_seconds({}) == 120
    assert get_model_timeout_retries({}) == 1

    assert get_model_timeout_seconds({"model_timeout_seconds": 45}) == 45
    assert get_model_timeout_seconds({"model_timeout_seconds": 0.25}) == 0.25
    assert get_model_timeout_seconds({"model_timeout_seconds": "15.5"}) == 15.5
    assert get_model_timeout_seconds({"model_timeout_seconds": 0}) == 0

    monkeypatch.setenv("SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS", "30")
    assert get_model_timeout_seconds({"model_timeout_seconds": 45}) == 30
    monkeypatch.setenv("SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS", "0")
    assert get_model_timeout_seconds({"model_timeout_seconds": 45}) == 0
    monkeypatch.delenv("SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS")

    for bad in (-1, -0.5, True, False, "abc", "", float("inf"), float("nan"), "inf", "nan"):
        assert get_model_timeout_seconds({"model_timeout_seconds": bad}) == 120

    assert get_model_timeout_retries({"model_timeout_retries": 0}) == 0
    assert get_model_timeout_retries({"model_timeout_retries": 2}) == 2
    assert get_model_timeout_retries({"model_timeout_retries": 9}) == 3
    monkeypatch.setenv("SEEKNAL_ASK_MODEL_TIMEOUT_RETRIES", "5")
    assert get_model_timeout_retries({"model_timeout_retries": 0}) == 3
    monkeypatch.delenv("SEEKNAL_ASK_MODEL_TIMEOUT_RETRIES")

    for bad_retry in (-1, "-2", True, False, "abc", 1.5, float("inf"), float("nan")):
        assert get_model_timeout_retries({"model_timeout_retries": bad_retry}) == 1


def test_create_agent_wires_timeout_wrapper_when_positive_and_string_when_zero(
    tmp_path: Path, monkeypatch
):
    """create_agent passes TimeoutModel when timeout > 0 and plain model string when 0."""
    from seeknal.ask.agents.agent import create_agent

    monkeypatch.delenv("SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("SEEKNAL_ASK_MODEL_TIMEOUT_RETRIES", raising=False)

    def _run_create_agent(project_dir: Path):
        with (
            patch("seeknal.cli.repl.REPL") as repl_cls,
            patch("seeknal.ask.security.configure_safe_connection"),
            patch("seeknal.ask.modules.artifact_discovery.service.ArtifactDiscovery"),
            patch(
                "seeknal.ask.agents.providers.get_model_string",
                return_value="test:model",
            ),
            patch("seeknal.ask.agents.context_toolset.SeeknaContextToolset"),
            patch("seeknal.ask.agents.tools.toolset.create_ask_toolset"),
            patch("pydantic_deep.create_deep_agent") as create_deep_agent,
            patch("pydantic_deep.DeepAgentDeps") as deps_cls,
        ):
            repl_cls.return_value = MagicMock(conn=MagicMock())
            create_deep_agent.return_value = MagicMock()
            deps_cls.return_value = MagicMock()
            create_agent(project_path=project_dir)
            return create_deep_agent.call_args.kwargs["model"]

    # Default (120s) -> wrapped with TimeoutModel
    passed_default = _run_create_agent(tmp_path)
    assert isinstance(passed_default, TimeoutModel)
    assert passed_default.timeout_seconds == 120
    assert passed_default.max_retries == 1
    assert passed_default._wrapped is None

    # Configured 0 -> plain string
    (tmp_path / "seeknal_agent.yml").write_text("model_timeout_seconds: 0\n")
    passed_zero = _run_create_agent(tmp_path)
    assert passed_zero == "test:model"
