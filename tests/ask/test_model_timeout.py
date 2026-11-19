"""Tests for per-request LLM model timeout and bounded retry wrapper."""

from __future__ import annotations

import asyncio
import time
import warnings
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any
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
    PartStartEvent,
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
    ModelStreamCloseTimeoutError,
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


class _ContextVarStreamModel(Model):
    """Fake Model that sets/resets a ContextVar in request_stream enter/exit and records tasks."""

    def __init__(
        self,
        *,
        stall_attempts: set[int],
        chunks: Sequence[str] = ("second ", "attempt ", "answer"),
        model_name: str = "gemini-2.5-pro",
        system: str = "google-gla",
    ) -> None:
        super().__init__(
            profile=ModelProfile(
                supports_json_schema_output=True,
                supports_json_object_output=True,
            ),
        )
        self._stall_attempts = set(stall_attempts)
        self._chunks = tuple(chunks)
        self._model_name = model_name
        self._system = system
        self._ctx_var: ContextVar[str] = ContextVar(
            "stream_attempt_ctx", default="unset"
        )
        self.stream_open_calls = 0
        self.stream_exit_calls = 0
        self.enter_tasks: list[asyncio.Task[Any] | None] = []
        self.exit_tasks: list[asyncio.Task[Any] | None] = []

        async def _stream_fn(_messages, _info: AgentInfo) -> AsyncIterator[str]:
            for chunk in self._chunks:
                yield chunk

        self._delegate = FunctionModel(
            stream_function=_stream_fn, model_name=model_name
        )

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
        return ModelResponse(parts=[TextPart(content="".join(self._chunks))])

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
        self.enter_tasks.append(asyncio.current_task())
        token = self._ctx_var.set(f"attempt-{call_num}")
        try:
            if call_num in self._stall_attempts:
                async def _stall_before_first_event():
                    await asyncio.Event().wait()
                    if False:
                        yield  # pragma: no cover

                yield _FakeStreamedResponse(
                    model_request_parameters=model_request_parameters,
                    events_fn=_stall_before_first_event,
                    model_name=self._model_name,
                )
            else:
                async with self._delegate.request_stream(
                    messages,
                    model_settings,
                    model_request_parameters,
                    run_context,
                ) as inner_resp:
                    yield inner_resp
        finally:
            self._ctx_var.reset(token)
            self.exit_tasks.append(asyncio.current_task())
            self.stream_exit_calls += 1


def test_cancel_during_stalled_request_propagates_without_retry(caplog):
    """Cancelling a stalled non-streaming request() with retries > 0 raises CancelledError after one call."""

    async def _run():
        inner = _FakeModel(model_name="gemini-2.5-pro", system="google-gla")
        wrapper = TimeoutModel(inner, timeout_seconds=0.5, max_retries=2)

        task = asyncio.create_task(
            wrapper.request(_sample_messages(), None, ModelRequestParameters())
        )
        await asyncio.sleep(0.05)
        task.cancel()

        with caplog.at_level("WARNING"):
            with pytest.raises(asyncio.CancelledError):
                await task

        assert inner.request_calls == 1
        warnings_logged = [r for r in caplog.records if r.levelname == "WARNING"]
        assert warnings_logged == []

    asyncio.run(_run())


def test_cancel_task_consuming_stalled_stream_propagates_and_exits_once(caplog):
    """Cancelling the task consuming a stalled stream raises CancelledError with 1 open, 1 exit, and no retry."""

    async def _stall_events(_call_num: int):
        await asyncio.Event().wait()
        if False:
            yield  # pragma: no cover

    async def _run():
        inner = _FakeModel(stream_events_fn=_stall_events)
        wrapper = TimeoutModel(inner, timeout_seconds=0.5, max_retries=2)

        async def _consume():
            async with wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        with caplog.at_level("WARNING"):
            task = asyncio.create_task(_consume())
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        warnings_logged = [r for r in caplog.records if r.levelname == "WARNING"]
        assert warnings_logged == []

    asyncio.run(_run())


def test_cancel_task_consuming_mid_stream_stall_propagates_and_exits_once(caplog):
    """Cancelling a task consuming a stream that stalls after the first event raises CancelledError cleanly."""

    async def _one_then_stall(_call_num: int):
        yield PartDeltaEvent(index=0, delta=TextPartDelta(content_delta="first"))
        await asyncio.Event().wait()

    async def _run():
        inner = _FakeModel(stream_events_fn=_one_then_stall)
        wrapper = TimeoutModel(inner, timeout_seconds=0.5, max_retries=2)
        received: list[ModelResponseStreamEvent] = []

        async def _consume():
            async with wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for ev in stream:
                    received.append(ev)

        with caplog.at_level("WARNING"):
            task = asyncio.create_task(_consume())
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert len(received) == 1
        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        warnings_logged = [r for r in caplog.records if r.levelname == "WARNING"]
        assert warnings_logged == []

    asyncio.run(_run())


def test_streamed_agent_call_emits_no_deprecation_warning_and_preserves_usage():
    """Full streamed agent calls through TimeoutModel emit no deprecation warnings and report identical usage."""

    async def _stream_chunks(_messages, _info: AgentInfo) -> AsyncIterator[str]:
        for chunk in ("alpha ", "beta ", "gamma"):
            yield chunk

    async def _run():
        raw_model = FunctionModel(
            stream_function=_stream_chunks, model_name="usage-test-model"
        )
        raw_agent = Agent(raw_model)
        async with raw_agent.run_stream("count my tokens") as raw_res:
            raw_output = await raw_res.get_output()
            raw_usage = raw_res.usage

        wrapped_model = TimeoutModel(
            FunctionModel(
                stream_function=_stream_chunks, model_name="usage-test-model"
            ),
            timeout_seconds=0.5,
            max_retries=1,
        )
        wrapped_agent = Agent(wrapped_model)

        with warnings.catch_warnings():
            warnings.simplefilter("error")
            async with wrapped_agent.run_stream("count my tokens") as wrapped_res:
                wrapped_output = await wrapped_res.get_output()
                wrapped_usage = wrapped_res.usage

        assert wrapped_output == raw_output == "alpha beta gamma"
        assert wrapped_usage == raw_usage
        assert wrapped_usage.total_tokens == raw_usage.total_tokens
        assert wrapped_usage.input_tokens == raw_usage.input_tokens
        assert wrapped_usage.output_tokens == raw_usage.output_tokens

    asyncio.run(_run())


def test_same_task_stream_lifecycle_on_first_event_retry_with_agent_iter_and_run_stream(
    caplog,
):
    """Retrying a stream stalled before its first event enters and exits each inner CM in the same task."""

    async def _run():
        # 1. Drive through agent.iter + node.stream (the path seeknal/ask/streaming.py uses)
        iter_model = _ContextVarStreamModel(
            stall_attempts={1},
            chunks=("recovered ", "via ", "iter"),
        )
        iter_wrapper = TimeoutModel(iter_model, timeout_seconds=0.2, max_retries=1)
        iter_agent = Agent(iter_wrapper)
        collected_chunks: list[str] = []

        with caplog.at_level("WARNING"):
            async with iter_agent.iter("hello") as run:
                async for node in run:
                    if Agent.is_model_request_node(node):
                        async with node.stream(run.ctx) as request_stream:
                            async for event in request_stream:
                                if isinstance(event, PartStartEvent) and isinstance(
                                    event.part, TextPart
                                ):
                                    if event.part.content:
                                        collected_chunks.append(event.part.content)
                                elif isinstance(
                                    event, PartDeltaEvent
                                ) and isinstance(event.delta, TextPartDelta):
                                    collected_chunks.append(
                                        event.delta.content_delta
                                    )

        assert "".join(collected_chunks) == "recovered via iter"
        assert run.result is not None
        assert run.result.output == "recovered via iter"
        assert iter_model.stream_open_calls == 2
        assert iter_model.stream_exit_calls == 2
        assert len(iter_model.enter_tasks) == 2
        assert len(iter_model.exit_tasks) == 2
        for enter_t, exit_t in zip(iter_model.enter_tasks, iter_model.exit_tasks):
            assert enter_t is not None
            assert enter_t is exit_t

        # 2. Drive through agent.run_stream
        run_stream_model = _ContextVarStreamModel(
            stall_attempts={1},
            chunks=("recovered ", "via ", "run_stream"),
        )
        run_stream_wrapper = TimeoutModel(
            run_stream_model, timeout_seconds=0.2, max_retries=1
        )
        run_stream_agent = Agent(run_stream_wrapper)

        async with run_stream_agent.run_stream("hello") as result:
            output = await result.get_output()

        assert output == "recovered via run_stream"
        assert run_stream_model.stream_open_calls == 2
        assert run_stream_model.stream_exit_calls == 2
        assert len(run_stream_model.enter_tasks) == 2
        assert len(run_stream_model.exit_tasks) == 2
        for enter_t, exit_t in zip(
            run_stream_model.enter_tasks, run_stream_model.exit_tasks
        ):
            assert enter_t is not None
            assert enter_t is exit_t

    asyncio.run(_run())


def test_same_task_stream_lifecycle_when_all_first_event_attempts_exhausted():
    """When all attempts stall before the first event, ModelRequestTimeoutError is raised and every CM exits in its enter task."""

    async def _run():
        model = _ContextVarStreamModel(stall_attempts={1, 2})
        wrapper = TimeoutModel(model, timeout_seconds=0.2, max_retries=1)
        agent = Agent(wrapper)

        with pytest.raises(ModelRequestTimeoutError) as exc_info:
            async with agent.run_stream("hello") as result:
                await result.get_output()

        assert exc_info.value.attempts == 2
        assert model.stream_open_calls == 2
        assert model.stream_exit_calls == 2
        assert len(model.enter_tasks) == 2
        assert len(model.exit_tasks) == 2
        for enter_t, exit_t in zip(model.enter_tasks, model.exit_tasks):
            assert enter_t is not None
            assert enter_t is exit_t

    asyncio.run(_run())


def test_empty_stream_yields_no_events_and_exits_cleanly():
    """An empty stream (StopAsyncIteration before any event) works and yields no events."""

    async def _empty_events(_call_num: int):
        if False:
            yield  # pragma: no cover

    async def _run():
        inner = _FakeModel(stream_events_fn=_empty_events)
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=1)

        events: list[ModelResponseStreamEvent] = []
        async with wrapper.request_stream(
            _sample_messages(), None, ModelRequestParameters()
        ) as stream:
            async for ev in stream:
                events.append(ev)

        assert events == []
        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1

    asyncio.run(_run())


def test_no_iterate_node_stream_does_not_leak_unread_first_event():
    """Exiting node.stream without iterating keeps get().parts == [] before and after exit, matching unwrapped model."""

    async def _stream_chunks(_messages, _info: AgentInfo) -> AsyncIterator[str]:
        yield "Hello"
        yield " world"

    async def _run():
        # Unwrapped baseline
        raw_agent = Agent(
            FunctionModel(stream_function=_stream_chunks, model_name="no-iter")
        )
        async with raw_agent.iter("hi") as raw_run:
            node = raw_run.next_node
            while not Agent.is_model_request_node(node):
                node = await raw_run.next(node)
            async with node.stream(raw_run.ctx) as raw_stream:
                assert raw_stream.response.parts == []
        raw_responses = [
            m
            for m in raw_run.ctx.state.message_history
            if isinstance(m, ModelResponse)
        ]
        assert len(raw_responses) == 1
        assert raw_responses[0].parts == []

        # Wrapped with TimeoutModel
        wrapped_agent = Agent(
            TimeoutModel(
                FunctionModel(
                    stream_function=_stream_chunks, model_name="no-iter"
                ),
                timeout_seconds=0.5,
                max_retries=1,
            )
        )
        async with wrapped_agent.iter("hi") as wrapped_run:
            node = wrapped_run.next_node
            while not Agent.is_model_request_node(node):
                node = await wrapped_run.next(node)
            async with node.stream(wrapped_run.ctx) as wrapped_stream:
                assert wrapped_stream.response.parts == []
        wrapped_responses = [
            m
            for m in wrapped_run.ctx.state.message_history
            if isinstance(m, ModelResponse)
        ]
        assert len(wrapped_responses) == 1
        assert wrapped_responses[0].parts == []

    asyncio.run(_run())


def test_pending_first_event_hidden_from_get_and_not_duplicated_in_stream_text():
    """get().parts is [] before iteration, non-empty after first event, and stream_text(delta=True) does not duplicate first chunk."""

    async def _stream_chunks(_messages, _info: AgentInfo) -> AsyncIterator[str]:
        yield "Hello"
        yield " world"

    async def _run():
        # 1. Direct request_stream: get().parts is [] before iteration, non-empty after first event
        fn_model = FunctionModel(
            stream_function=_stream_chunks, model_name="delta-model"
        )
        wrapper = TimeoutModel(fn_model, timeout_seconds=0.5, max_retries=0)
        async with wrapper.request_stream(
            _sample_messages("hi"), None, ModelRequestParameters()
        ) as proxy:
            assert proxy.get().parts == []
            it = aiter(proxy)
            first_ev = await anext(it)
            assert isinstance(first_ev, PartStartEvent)
            assert proxy.get().parts == [TextPart(content="Hello")]
            async for _ in it:
                pass
            assert proxy.get().parts == [TextPart(content="Hello world")]

        # 2. Through agent.iter + node.stream + stream_text(delta=True, debounce_by=None)
        agent = Agent(
            TimeoutModel(
                FunctionModel(
                    stream_function=_stream_chunks, model_name="delta-model"
                ),
                timeout_seconds=0.5,
                max_retries=0,
            )
        )
        deltas: list[str] = []
        async with agent.iter("hi") as run:
            async for node in run:
                if Agent.is_model_request_node(node):
                    async with node.stream(run.ctx) as stream:
                        assert stream.response.parts == []
                        async for chunk in stream.stream_text(
                            delta=True, debounce_by=None
                        ):
                            deltas.append(chunk)

        assert deltas == ["Hello", " world"]

    asyncio.run(_run())


def test_cancel_during_awaiting_cleanup_after_timeout_propagates_without_retry(
    caplog,
):
    """Cancelling a task while __aexit__ awaits during post-timeout cleanup raises CancelledError without retry."""

    async def _run():
        cleanup_started = asyncio.Event()
        open_calls = 0

        class _SlowCleanupCM:
            async def __aenter__(self) -> StreamedResponse:
                nonlocal open_calls
                open_calls += 1

                async def _stall_events():
                    await asyncio.Event().wait()
                    if False:
                        yield  # pragma: no cover

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_stall_events,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                cleanup_started.set()
                await asyncio.Event().wait()
                return False

        class _SlowCleanupModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _SlowCleanupCM()

        inner = _SlowCleanupModel()
        wrapper = TimeoutModel(inner, timeout_seconds=0.2, max_retries=2)

        async def _consume():
            async with wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        with caplog.at_level("WARNING"):
            task = asyncio.create_task(_consume())
            await asyncio.wait_for(cleanup_started.wait(), timeout=3.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert open_calls == 1
        warnings_logged = [r for r in caplog.records if r.levelname == "WARNING"]
        assert warnings_logged == []

    asyncio.run(_run())


def test_provider_timeout_error_after_first_event_propagates_unchanged(caplog):
    """A provider TimeoutError raised on the second event (mid-stream) propagates unchanged without wrapping or retry."""
    provider_err = _ProviderServerTimeoutError(
        "provider read timeout after first event"
    )

    async def _first_ok_second_provider_timeout(_call_num: int):
        yield PartDeltaEvent(index=0, delta=TextPartDelta(content_delta="first"))
        raise provider_err

    async def _run():
        inner = _FakeModel(stream_events_fn=_first_ok_second_provider_timeout)
        wrapper = TimeoutModel(inner, timeout_seconds=0.5, max_retries=2)
        received: list[ModelResponseStreamEvent] = []

        with caplog.at_level("WARNING"):
            with pytest.raises(_ProviderServerTimeoutError) as exc_info:
                async with wrapper.request_stream(
                    _sample_messages(), None, ModelRequestParameters()
                ) as stream:
                    async for ev in stream:
                        received.append(ev)

        assert exc_info.value is provider_err
        assert not isinstance(exc_info.value, ModelRequestTimeoutError)
        assert len(received) == 1
        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    asyncio.run(_run())


def test_cancel_through_agent_while_waiting_for_first_event_exits_cm_once(caplog):
    """Cancelling agent.run_stream while waiting for the first event inside request_stream exits the inner CM once."""

    async def _run():
        first_event_wait_started = asyncio.Event()

        async def _signal_then_stall(_call_num: int):
            first_event_wait_started.set()
            await asyncio.Event().wait()
            if False:
                yield  # pragma: no cover

        inner = _FakeModel(stream_events_fn=_signal_then_stall)
        wrapper = TimeoutModel(inner, timeout_seconds=0.5, max_retries=2)
        agent = Agent(wrapper)

        async def _drive_agent():
            async with agent.run_stream("hi") as res:
                await res.get_output()

        with caplog.at_level("WARNING"):
            task = asyncio.create_task(_drive_agent())
            await asyncio.wait_for(first_event_wait_started.wait(), timeout=3.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert inner.stream_open_calls == 1
        assert inner.stream_exit_calls == 1
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    asyncio.run(_run())


def test_inner_cm_receives_exception_on_timeout_and_cancellation():
    """Inner stream context manager sees the TimeoutError or CancelledError on __aexit__, not None."""

    async def _run():
        seen_exit_exceptions: list[type[BaseException] | None] = []
        wait_started = asyncio.Event()

        class _RecordingCM:
            async def __aenter__(self) -> StreamedResponse:
                async def _stall():
                    wait_started.set()
                    await asyncio.Event().wait()
                    if False:
                        yield  # pragma: no cover

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_stall,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                seen_exit_exceptions.append(exc_type)
                return False

        class _RecordingModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _RecordingCM()

        # 1. Timeout path
        timeout_wrapper = TimeoutModel(
            _RecordingModel(), timeout_seconds=0.2, max_retries=1
        )
        with pytest.raises(ModelRequestTimeoutError):
            async with timeout_wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        assert len(seen_exit_exceptions) == 2
        assert all(
            exc_t is not None and issubclass(exc_t, TimeoutError)
            for exc_t in seen_exit_exceptions
        )

        # 2. Cancellation path
        seen_exit_exceptions.clear()
        wait_started.clear()
        cancel_wrapper = TimeoutModel(
            _RecordingModel(), timeout_seconds=0.5, max_retries=1
        )

        async def _consume():
            async with cancel_wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        task = asyncio.create_task(_consume())
        await asyncio.wait_for(wait_started.wait(), timeout=3.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert len(seen_exit_exceptions) == 1
        assert seen_exit_exceptions[0] is not None
        assert issubclass(seen_exit_exceptions[0], asyncio.CancelledError)

    asyncio.run(_run())


def test_close_error_during_timeout_or_cancel_cleanup_preserves_original_error():
    """An Exception raised by __aexit__ during timeout or cancellation cleanup is suppressed in favor of the original error."""

    async def _run():
        wait_started = asyncio.Event()

        class _BrokenCloseCM:
            async def __aenter__(self) -> StreamedResponse:
                async def _stall():
                    wait_started.set()
                    await asyncio.Event().wait()
                    if False:
                        yield  # pragma: no cover

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_stall,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                raise RuntimeError("close failed")

        class _BrokenCloseModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _BrokenCloseCM()

        # 1. Timeout path still retries and raises ModelRequestTimeoutError
        timeout_wrapper = TimeoutModel(
            _BrokenCloseModel(), timeout_seconds=0.2, max_retries=1
        )
        with pytest.raises(ModelRequestTimeoutError) as exc_info:
            async with timeout_wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass
        assert exc_info.value.attempts == 2

        # 2. Cancellation path still raises CancelledError
        wait_started.clear()
        cancel_wrapper = TimeoutModel(
            _BrokenCloseModel(), timeout_seconds=0.5, max_retries=1
        )

        async def _consume():
            async with cancel_wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        task = asyncio.create_task(_consume())
        await asyncio.wait_for(wait_started.wait(), timeout=3.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())


def test_cancel_on_stream_skips_pending_first_event_replay():
    """Calling stream.cancel() before iterating prevents the buffered first event from being replayed."""

    async def _two_events(_call_num: int):
        yield PartDeltaEvent(index=0, delta=TextPartDelta(content_delta="first"))
        yield PartDeltaEvent(index=0, delta=TextPartDelta(content_delta="second"))

    async def _run():
        inner = _FakeModel(stream_events_fn=_two_events)
        wrapper = TimeoutModel(inner, timeout_seconds=0.5, max_retries=0)

        async with wrapper.request_stream(
            _sample_messages(), None, ModelRequestParameters()
        ) as stream:
            await stream.cancel()
            assert stream.cancelled is True
            replayed = [ev async for ev in stream]
            assert replayed == []
            assert stream.get().parts == []

    asyncio.run(_run())


def test_blocked_close_on_timeout_retries_and_raises_within_bound(caplog):
    """When stream stalls before first event and CM __aexit__ blocks forever, retries and raises ModelRequestTimeoutError in bounded time."""

    async def _run():
        open_calls = 0
        exit_calls = 0

        class _BlockedExitCM:
            async def __aenter__(self) -> StreamedResponse:
                nonlocal open_calls
                open_calls += 1

                async def _stall_events():
                    await asyncio.Event().wait()
                    if False:
                        yield  # pragma: no cover

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_stall_events,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                nonlocal exit_calls
                exit_calls += 1
                await asyncio.sleep(5.0)
                return False

        class _BlockedExitModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _BlockedExitCM()

        inner = _BlockedExitModel(
            model_name="gemini-2.5-pro", system="google-gla"
        )
        wrapper = TimeoutModel(inner, timeout_seconds=0.25, max_retries=1)

        async def _consume():
            async with wrapper.request_stream(
                _sample_messages("SECRET_BLOCKED_CLOSE_PROMPT"),
                None,
                ModelRequestParameters(),
            ) as stream:
                async for _ in stream:
                    pass

        started = time.monotonic()
        with caplog.at_level("WARNING"):
            with pytest.raises(ModelRequestTimeoutError) as exc_info:
                await asyncio.wait_for(_consume(), timeout=3.0)
        elapsed = time.monotonic() - started

        assert elapsed < 3.0
        assert open_calls == 2
        assert exit_calls == 2
        assert exc_info.value.attempts == 2

        warning_msgs = [
            r.getMessage() for r in caplog.records if r.levelname == "WARNING"
        ]
        # Two close-timeout warnings (one per attempt) plus one retry warning
        cleanup_warnings = [
            m for m in warning_msgs if "cleanup" in m.lower()
        ]
        assert len(cleanup_warnings) == 2
        for msg in warning_msgs:
            assert "SECRET_BLOCKED_CLOSE_PROMPT" not in msg

    asyncio.run(_run())


def test_blocked_iterator_aclose_and_unentered_cm_on_timeout_bounded(caplog):
    """Blocked iterator aclose() (mid-stream timeout) and blocked unentered CM cleanup are both time-bounded."""

    async def _run():
        # 1. Mid-stream stall with blocked iterator aclose()
        aclose_called = 0

        class _BlockedAcloseIterator:
            def __init__(self) -> None:
                self._yielded = False

            def __aiter__(self):
                return self

            async def __anext__(self) -> ModelResponseStreamEvent:
                if not self._yielded:
                    self._yielded = True
                    return PartDeltaEvent(
                        index=0, delta=TextPartDelta(content_delta="chunk")
                    )
                await asyncio.Event().wait()
                raise StopAsyncIteration

            async def aclose(self) -> None:
                nonlocal aclose_called
                aclose_called += 1
                await asyncio.sleep(5.0)

        class _BlockedAcloseStream(_FakeStreamedResponse):
            def __aiter__(self) -> AsyncIterator[ModelResponseStreamEvent]:
                return _BlockedAcloseIterator()

        class _MidStreamBlockedAcloseModel(_FakeModel):
            @asynccontextmanager
            async def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ) -> AsyncGenerator[StreamedResponse]:
                yield _BlockedAcloseStream(
                    model_request_parameters=model_request_parameters,
                    events_fn=lambda: None,
                )

        wrapper = TimeoutModel(
            _MidStreamBlockedAcloseModel(), timeout_seconds=0.2, max_retries=0
        )

        async def _consume_mid():
            async with wrapper.request_stream(
                _sample_messages("SECRET_MID_STREAM"),
                None,
                ModelRequestParameters(),
            ) as stream:
                async for _ in stream:
                    pass

        started_mid = time.monotonic()
        with caplog.at_level("WARNING"):
            with pytest.raises(ModelRequestTimeoutError):
                await asyncio.wait_for(_consume_mid(), timeout=2.0)
        assert time.monotonic() - started_mid < 2.0

        assert aclose_called >= 1
        cleanup_warnings = [
            r.getMessage()
            for r in caplog.records
            if r.levelname == "WARNING" and "cleanup" in r.getMessage().lower()
        ]
        assert len(cleanup_warnings) >= 1
        assert all("SECRET_MID_STREAM" not in m for m in cleanup_warnings)

        # 2. Unentered CM (stalls in __aenter__ and blocks in cleanup)
        unentered_exit_called = 0

        class _BlockedUnenteredCM:
            async def __aenter__(self) -> StreamedResponse:
                await asyncio.Event().wait()
                raise AssertionError("unreachable")

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                nonlocal unentered_exit_called
                unentered_exit_called += 1
                await asyncio.sleep(5.0)
                return False

        class _BlockedUnenteredModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _BlockedUnenteredCM()

        unentered_wrapper = TimeoutModel(
            _BlockedUnenteredModel(), timeout_seconds=0.2, max_retries=0
        )

        async def _consume_unentered():
            async with unentered_wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        started_unentered = time.monotonic()
        with pytest.raises(ModelRequestTimeoutError):
            await asyncio.wait_for(_consume_unentered(), timeout=2.0)
        assert time.monotonic() - started_unentered < 2.0
        assert unentered_exit_called == 1

    asyncio.run(_run())


def test_blocked_close_on_normal_completion_returns_within_bound(caplog):
    """A stream that completes normally but whose exit blocks still returns within the cleanup bound and logs a warning."""

    async def _run():
        exit_called = 0

        class _NormalThenBlockedExitCM:
            async def __aenter__(self) -> StreamedResponse:
                async def _events():
                    yield PartDeltaEvent(
                        index=0, delta=TextPartDelta(content_delta="hello")
                    )

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_events,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                nonlocal exit_called
                exit_called += 1
                await asyncio.sleep(5.0)
                return False

        class _NormalThenBlockedExitModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _NormalThenBlockedExitCM()

        wrapper = TimeoutModel(
            _NormalThenBlockedExitModel(), timeout_seconds=0.25, max_retries=1
        )
        received: list[ModelResponseStreamEvent] = []

        async def _consume():
            async with wrapper.request_stream(
                _sample_messages("SECRET_NORMAL_CLOSE_PROMPT"),
                None,
                ModelRequestParameters(),
            ) as stream:
                async for ev in stream:
                    received.append(ev)

        started = time.monotonic()
        with caplog.at_level("WARNING"):
            await asyncio.wait_for(_consume(), timeout=2.0)
        elapsed = time.monotonic() - started

        assert elapsed < 2.0
        assert len(received) == 1
        assert exit_called == 1
        warning_msgs = [
            r.getMessage() for r in caplog.records if r.levelname == "WARNING"
        ]
        assert len(warning_msgs) == 1
        assert "cleanup" in warning_msgs[0].lower()
        assert "SECRET_NORMAL_CLOSE_PROMPT" not in warning_msgs[0]

    asyncio.run(_run())


def test_cancellation_during_bounded_close_propagates_without_retry(caplog):
    """Cancelling the task while waiting on a bounded close raises CancelledError with no retry and no further open."""

    async def _run():
        cleanup_started = asyncio.Event()
        open_calls = 0

        class _BlockedExitCM:
            async def __aenter__(self) -> StreamedResponse:
                nonlocal open_calls
                open_calls += 1

                async def _stall_events():
                    await asyncio.Event().wait()
                    if False:
                        yield  # pragma: no cover

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_stall_events,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                cleanup_started.set()
                await asyncio.Event().wait()
                return False

        class _BlockedExitModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _BlockedExitCM()

        # Use timeout_seconds=0.2 so first-event wait times out quickly and enters bounded cleanup,
        # then cancel before the 0.2s cleanup deadline expires.
        wrapper = TimeoutModel(
            _BlockedExitModel(), timeout_seconds=0.25, max_retries=2
        )

        async def _consume():
            async with wrapper.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass

        with caplog.at_level("WARNING"):
            task = asyncio.create_task(_consume())
            await asyncio.wait_for(cleanup_started.wait(), timeout=3.0)
            await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=3.0)

        assert open_calls == 1
        warnings_logged = [r for r in caplog.records if r.levelname == "WARNING"]
        assert warnings_logged == []

    asyncio.run(_run())


def test_close_error_kept_on_error_paths_and_propagates_on_normal_exit(caplog):
    """A fast close error is suppressed on error/timeout paths so the original error wins, and propagates on normal exit."""

    async def _run():
        class _FailingCloseCM:
            def __init__(self, *, stall: bool, fail_open: Exception | None = None):
                self._stall = stall
                self._fail_open = fail_open

            async def __aenter__(self) -> StreamedResponse:
                if self._fail_open is not None:
                    raise self._fail_open

                async def _events():
                    if self._stall:
                        await asyncio.Event().wait()
                    yield PartDeltaEvent(
                        index=0, delta=TextPartDelta(content_delta="ok")
                    )

                return _FakeStreamedResponse(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_events,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                raise RuntimeError("fast close failure")

        # 1. Non-timeout error during body / open keeps original error
        domain_err = ValueError("original body failure")

        class _NormalOpenFailingCloseModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _FailingCloseCM(stall=False)

        wrapper_err = TimeoutModel(
            _NormalOpenFailingCloseModel(), timeout_seconds=0.3, max_retries=1
        )
        with pytest.raises(ValueError) as exc_body:
            async with wrapper_err.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as _stream:
                raise domain_err
        assert exc_body.value is domain_err

        # 2. Timeout path keeps ModelRequestTimeoutError
        class _StallOpenFailingCloseModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _FailingCloseCM(stall=True)

        wrapper_timeout = TimeoutModel(
            _StallOpenFailingCloseModel(), timeout_seconds=0.2, max_retries=1
        )
        with pytest.raises(ModelRequestTimeoutError) as exc_timeout:
            async with wrapper_timeout.request_stream(
                _sample_messages(), None, ModelRequestParameters()
            ) as stream:
                async for _ in stream:
                    pass
        assert exc_timeout.value.attempts == 2

        # 3. Normal exit path propagates the close RuntimeError
        with caplog.at_level("WARNING"):
            with pytest.raises(RuntimeError, match="fast close failure"):
                async with wrapper_err.request_stream(
                    _sample_messages(), None, ModelRequestParameters()
                ) as stream:
                    async for _ in stream:
                        pass

        # 4. Cleanup timeout is capped at _CLEANUP_TIMEOUT_CAP_SECONDS (10s)
        from seeknal.ask.agents.model_timeout import (
            _CLEANUP_TIMEOUT_CAP_SECONDS,
        )

        assert _CLEANUP_TIMEOUT_CAP_SECONDS == 10
        assert (
            TimeoutModel(
                _FakeModel(), timeout_seconds=120
            )._cleanup_timeout_seconds()
            == 10
        )
        assert (
            TimeoutModel(
                _FakeModel(), timeout_seconds=0.3
            )._cleanup_timeout_seconds()
            == 0.3
        )

    asyncio.run(_run())


def test_cancel_and_close_stream_timeout_and_fast_and_outer_cancel():
    """Blocked cancel() / close_stream() raise ModelStreamCloseTimeoutError; fast close returns None; outer cancel raises CancelledError."""

    async def _run():
        assert issubclass(ModelStreamCloseTimeoutError, ModelRequestTimeoutError)
        close_started = asyncio.Event()
        fast_close_called = 0

        class _BlockingCancelStream(_FakeStreamedResponse):
            async def close_stream(self) -> None:
                close_started.set()
                await asyncio.sleep(5.0)

        class _FastCloseStream(_FakeStreamedResponse):
            async def close_stream(self) -> None:
                nonlocal fast_close_called
                fast_close_called += 1

        async def _one_event():
            yield PartDeltaEvent(
                index=0, delta=TextPartDelta(content_delta="chunk")
            )

        class _CustomStreamModel(_FakeModel):
            def __init__(self, stream_cls):
                super().__init__(
                    model_name="gemini-2.5-pro", system="google-gla"
                )
                self._stream_cls = stream_cls

            @asynccontextmanager
            async def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ) -> AsyncGenerator[StreamedResponse]:
                yield self._stream_cls(
                    model_request_parameters=model_request_parameters,
                    events_fn=_one_event,
                    model_name=self.model_name,
                )

        # 1. Blocked cancel() raises ModelStreamCloseTimeoutError and marks cancelled=True
        wrapper_blocking = TimeoutModel(
            _CustomStreamModel(_BlockingCancelStream),
            timeout_seconds=0.2,
            max_retries=0,
        )
        async with wrapper_blocking.request_stream(
            _sample_messages("SECRET_CANCEL_PROMPT"),
            None,
            ModelRequestParameters(),
        ) as stream:
            started = time.monotonic()
            with pytest.raises(ModelStreamCloseTimeoutError) as exc_cancel:
                await asyncio.wait_for(stream.cancel(), timeout=2.0)
            elapsed = time.monotonic() - started
            assert elapsed < 2.0
            assert stream.cancelled is True
            msg = str(exc_cancel.value)
            assert "google-gla:gemini-2.5-pro" in msg
            assert "cancel" in msg
            assert "0.2" in msg
            assert "SECRET_CANCEL_PROMPT" not in msg

            # 2. Blocked close_stream() raises ModelStreamCloseTimeoutError naming close_stream
            with pytest.raises(ModelStreamCloseTimeoutError) as exc_close:
                await asyncio.wait_for(stream.close_stream(), timeout=2.0)
            msg_close = str(exc_close.value)
            assert "google-gla:gemini-2.5-pro" in msg_close
            assert "close_stream" in msg_close
            assert "0.2" in msg_close
            assert "SECRET_CANCEL_PROMPT" not in msg_close

        # 3. Fast close_stream() returns None
        wrapper_fast = TimeoutModel(
            _CustomStreamModel(_FastCloseStream),
            timeout_seconds=0.3,
            max_retries=0,
        )
        async with wrapper_fast.request_stream(
            _sample_messages(), None, ModelRequestParameters()
        ) as fast_stream:
            result = await fast_stream.close_stream()
            assert result is None
            assert fast_close_called == 1

        # 4. Cancelling the task while bounded close_stream/cancel is waiting raises CancelledError
        close_started.clear()
        wrapper_outer_cancel = TimeoutModel(
            _CustomStreamModel(_BlockingCancelStream),
            timeout_seconds=0.5,
            max_retries=0,
        )
        async with wrapper_outer_cancel.request_stream(
            _sample_messages(), None, ModelRequestParameters()
        ) as cancel_stream:
            task = asyncio.create_task(cancel_stream.cancel())
            await asyncio.wait_for(close_started.wait(), timeout=2.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=2.0)
            assert cancel_stream.cancelled is True

    asyncio.run(_run())


def test_cleanup_converting_cancellation_to_exception_is_classified_as_close_timeout(
    caplog,
):
    """Cleanup that catches CancelledError on deadline expiry and raises RuntimeError is treated as a close-timeout."""

    async def _run():
        async def _one_event():
            yield PartDeltaEvent(
                index=0, delta=TextPartDelta(content_delta="chunk")
            )

        class _ConvertCancelStream(_FakeStreamedResponse):
            async def close_stream(self) -> None:
                try:
                    await asyncio.sleep(5.0)
                except asyncio.CancelledError as exc:
                    raise RuntimeError(
                        "cleanup converted CancelledError to RuntimeError"
                    ) from exc

        class _ConvertCancelCM:
            async def __aenter__(self) -> StreamedResponse:
                return _ConvertCancelStream(
                    model_request_parameters=ModelRequestParameters(),
                    events_fn=_one_event,
                )

            async def __aexit__(self, exc_type, exc_val, exc_tb) -> bool:
                try:
                    await asyncio.sleep(5.0)
                except asyncio.CancelledError as exc:
                    raise RuntimeError(
                        "__aexit__ converted CancelledError to RuntimeError"
                    ) from exc
                return False

        class _ConvertCancelModel(_FakeModel):
            def request_stream(
                self,
                messages: list[ModelMessage],
                model_settings: ModelSettings | None,
                model_request_parameters: ModelRequestParameters,
                run_context=None,
            ):
                return _ConvertCancelCM()

        wrapper = TimeoutModel(
            _ConvertCancelModel(
                model_name="gemini-2.5-pro", system="google-gla"
            ),
            timeout_seconds=0.2,
            max_retries=0,
        )

        # 1. Public cancel() raises ModelStreamCloseTimeoutError (not RuntimeError)
        # 2. Normal exit of request_stream logs a close-timeout WARNING and returns cleanly (not RuntimeError)
        received: list[ModelResponseStreamEvent] = []
        with caplog.at_level("WARNING"):
            async with wrapper.request_stream(
                _sample_messages("SECRET_CONVERTED_CANCEL"),
                None,
                ModelRequestParameters(),
            ) as stream:
                async for ev in stream:
                    received.append(ev)
                with pytest.raises(ModelStreamCloseTimeoutError) as exc_info:
                    await asyncio.wait_for(stream.cancel(), timeout=2.0)
                assert isinstance(exc_info.value.__cause__, RuntimeError)
                assert stream.cancelled is True

        assert len(received) == 1
        cleanup_warnings = [
            r.getMessage()
            for r in caplog.records
            if r.levelname == "WARNING" and "cleanup" in r.getMessage().lower()
        ]
        assert len(cleanup_warnings) == 1
        assert "SECRET_CONVERTED_CANCEL" not in cleanup_warnings[0]

    asyncio.run(_run())


