"""Per-request timeout and bounded retry wrapper for Seeknal Ask LLM models."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from datetime import datetime, timezone
from typing import Any

from pydantic_ai._run_context import RunContext
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
    ModelResponseStreamEvent,
)
from pydantic_ai.models import (
    KnownModelName,
    Model,
    ModelRequestParameters,
    StreamedResponse,
    infer_model,
)
from pydantic_ai.models.wrapper import WrapperModel
from pydantic_ai.settings import ModelSettings
from pydantic_ai.usage import RequestUsage

logger = logging.getLogger(__name__)


def _format_timeout_display(timeout_seconds: float | int) -> int | float:
    if isinstance(timeout_seconds, float) and timeout_seconds.is_integer():
        return int(timeout_seconds)
    return timeout_seconds


class ModelRequestTimeoutError(TimeoutError):
    """Raised when an LLM model request exceeds the configured per-request timeout."""

    def __init__(
        self,
        model_id: str,
        timeout_seconds: float | int | None = None,
        attempts: int | None = None,
        message: str | None = None,
    ) -> None:
        self.model_id = model_id
        self.timeout_seconds = timeout_seconds
        self.attempts = attempts
        if message is None:
            if timeout_seconds is not None and attempts is not None:
                timeout_display = _format_timeout_display(timeout_seconds)
                attempt_word = "attempt" if attempts == 1 else "attempts"
                message = (
                    f"Model request to '{model_id}' timed out after {timeout_display}s "
                    f"({attempts} {attempt_word}). "
                    "Increase SEEKNAL_ASK_MODEL_TIMEOUT_SECONDS or "
                    "model_timeout_seconds in seeknal_agent.yml (or set to 0 to disable)."
                )
            else:
                message = str(model_id)
        super().__init__(message)


async def _cleanup_unentered_cm(cm: Any, exc: BaseException) -> None:
    """Clean up an async context manager whose ``__aenter__`` was interrupted."""
    gen = getattr(cm, "gen", None)
    if gen is not None:
        if getattr(gen, "ag_frame", None) is not None:
            with suppress(BaseException):
                await gen.aclose()
        return
    aexit = getattr(cm, "__aexit__", None)
    if aexit is not None:
        with suppress(BaseException):
            await aexit(type(exc), exc, exc.__traceback__)


class _TimeoutStreamedResponse(StreamedResponse):
    """StreamedResponse proxy enforcing a per-event idle timeout."""

    def __init__(
        self,
        inner: StreamedResponse | Any,
        model_wrapper: TimeoutModel,
        get_attempt: Callable[[], int],
        total_attempts: int,
        reopen_stream: Callable[[], Awaitable[StreamedResponse | Any]],
    ) -> None:
        self._inner = inner
        self._model_wrapper = model_wrapper
        self._get_attempt = get_attempt
        self._total_attempts = total_attempts
        self._reopen_stream = reopen_stream
        self._yielded_any_event = False
        self._timed_iterator: AsyncIterator[ModelResponseStreamEvent] | None = None

    @property
    def wrapped(self) -> StreamedResponse | Any:
        return self._inner

    @property
    def model_request_parameters(self) -> ModelRequestParameters:
        return getattr(
            self._inner, "model_request_parameters", ModelRequestParameters()
        )

    @model_request_parameters.setter
    def model_request_parameters(self, value: ModelRequestParameters) -> None:
        self._inner.model_request_parameters = value

    @property
    def final_result_event(self) -> Any:
        return getattr(self._inner, "final_result_event", None)

    @final_result_event.setter
    def final_result_event(self, value: Any) -> None:
        self._inner.final_result_event = value

    @property
    def provider_response_id(self) -> str | None:
        return getattr(self._inner, "provider_response_id", None)

    @provider_response_id.setter
    def provider_response_id(self, value: str | None) -> None:
        self._inner.provider_response_id = value

    @property
    def provider_details(self) -> dict[str, Any] | None:
        return getattr(self._inner, "provider_details", None)

    @provider_details.setter
    def provider_details(self, value: dict[str, Any] | None) -> None:
        self._inner.provider_details = value

    @property
    def finish_reason(self) -> Any:
        return getattr(self._inner, "finish_reason", None)

    @finish_reason.setter
    def finish_reason(self, value: Any) -> None:
        self._inner.finish_reason = value

    @property
    def _parts_manager(self) -> Any:
        return getattr(self._inner, "_parts_manager", None)

    @property
    def _usage(self) -> RequestUsage:
        usage_attr = getattr(self._inner, "usage", None)
        if callable(usage_attr):
            return usage_attr()
        if usage_attr is not None:
            return usage_attr
        return getattr(self._inner, "_usage", RequestUsage())

    def __aiter__(self) -> AsyncIterator[ModelResponseStreamEvent]:
        if self._timed_iterator is None:
            self._timed_iterator = self._iter_events()
        return self._timed_iterator

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        async for event in self:
            yield event

    async def _iter_events(self) -> AsyncIterator[ModelResponseStreamEvent]:
        it = self._inner.__aiter__()
        try:
            while True:
                try:
                    async with asyncio.timeout(self._model_wrapper.timeout_seconds):
                        event = await anext(it)
                except StopAsyncIteration:
                    return
                except TimeoutError as exc:
                    if isinstance(exc, ModelRequestTimeoutError):
                        raise
                    if hasattr(it, "aclose"):
                        with suppress(BaseException):
                            await it.aclose()
                    current_attempt = self._get_attempt()
                    if (
                        not self._yielded_any_event
                        and current_attempt < self._total_attempts
                    ):
                        self._model_wrapper._log_retry(
                            current_attempt,
                            self._total_attempts,
                        )
                        self._inner = await self._reopen_stream()
                        it = self._inner.__aiter__()
                        continue
                    raise ModelRequestTimeoutError(
                        self._model_wrapper._resolve_model_id(),
                        self._model_wrapper.timeout_seconds,
                        current_attempt,
                    ) from exc
                self._yielded_any_event = True
                yield event
        finally:
            if hasattr(it, "aclose"):
                with suppress(BaseException):
                    await it.aclose()

    def get(self) -> ModelResponse:
        return self._inner.get()

    async def cancel(self) -> None:
        cancel_fn = getattr(self._inner, "cancel", None)
        if cancel_fn is not None:
            await cancel_fn()

    async def close_stream(self) -> None:
        close_fn = getattr(self._inner, "close_stream", None)
        if close_fn is not None:
            await close_fn()

    def get_stream_cancel_errors(self) -> tuple[type[BaseException], ...]:
        fn = getattr(self._inner, "get_stream_cancel_errors", None)
        if fn is not None:
            return fn()
        return super().get_stream_cancel_errors()

    @property
    def cancelled(self) -> bool:
        return bool(getattr(self._inner, "cancelled", False))

    @property
    def model_name(self) -> str:
        return getattr(self._inner, "model_name", self._model_wrapper.model_name)

    @property
    def provider_name(self) -> str | None:
        return getattr(self._inner, "provider_name", None)

    @property
    def provider_url(self) -> str | None:
        return getattr(self._inner, "provider_url", None)

    @property
    def timestamp(self) -> datetime:
        ts = getattr(self._inner, "timestamp", None)
        if ts is not None:
            return ts
        return datetime.now(timezone.utc)

    def __getattr__(self, item: str) -> Any:
        if item == "_inner":
            raise AttributeError(item)
        return getattr(self._inner, item)


class TimeoutModel(WrapperModel):
    """WrapperModel that enforces a per-request timeout and bounded retry."""

    def __init__(
        self,
        wrapped: Model | KnownModelName | str,
        timeout_seconds: float | int = 120,
        max_retries: int | None = None,
        *,
        timeout: float | int | None = None,
        retries: int | None = None,
    ) -> None:
        if timeout is not None:
            timeout_seconds = timeout
        if retries is not None:
            max_retries = retries
        if max_retries is None:
            max_retries = 1

        self._wrapped: Model | None = (
            wrapped if isinstance(wrapped, Model) else None
        )
        self._model_spec: Model | str = wrapped
        self.timeout_seconds: float | int = (
            int(timeout_seconds)
            if isinstance(timeout_seconds, float) and timeout_seconds.is_integer()
            else timeout_seconds
        )
        self.max_retries: int = max(0, min(int(max_retries), 3))
        Model.__init__(self)

    @property
    def timeout(self) -> float | int:
        return self.timeout_seconds

    @property
    def retries(self) -> int:
        return self.max_retries

    @property
    def wrapped(self) -> Model:
        if self._wrapped is None:
            self._wrapped = infer_model(self._model_spec)
        return self._wrapped

    @wrapped.setter
    def wrapped(self, value: Model | KnownModelName | str) -> None:
        if isinstance(value, Model):
            self._wrapped = value
            self._model_spec = value
        else:
            self._wrapped = None
            self._model_spec = value

    def _resolve_model_id(self) -> str:
        if isinstance(self._model_spec, str) and ":" in self._model_spec:
            return self._model_spec
        with suppress(Exception):
            return self.model_id
        return str(self._model_spec)

    def _log_retry(self, attempt: int, total_attempts: int) -> None:
        logger.warning(
            "Model request to '%s' timed out after %ss (attempt %d/%d); retrying",
            self._resolve_model_id(),
            _format_timeout_display(self.timeout_seconds),
            attempt,
            total_attempts,
        )

    async def request(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
    ) -> ModelResponse:
        inner = self.wrapped
        if self.timeout_seconds <= 0:
            return await inner.request(
                messages, model_settings, model_request_parameters
            )

        total_attempts = 1 + self.max_retries
        for attempt in range(1, total_attempts + 1):
            try:
                async with asyncio.timeout(self.timeout_seconds):
                    return await inner.request(
                        messages, model_settings, model_request_parameters
                    )
            except TimeoutError as exc:
                if isinstance(exc, ModelRequestTimeoutError):
                    raise
                if attempt < total_attempts:
                    self._log_retry(attempt, total_attempts)
                    continue
                raise ModelRequestTimeoutError(
                    self._resolve_model_id(),
                    self.timeout_seconds,
                    total_attempts,
                ) from exc

        raise ModelRequestTimeoutError(
            self._resolve_model_id(),
            self.timeout_seconds,
            total_attempts,
        )

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: ModelRequestParameters,
        run_context: RunContext[Any] | None = None,
    ) -> AsyncGenerator[StreamedResponse]:
        inner = self.wrapped
        if self.timeout_seconds <= 0:
            async with inner.request_stream(
                messages, model_settings, model_request_parameters, run_context
            ) as response_stream:
                yield response_stream
            return

        total_attempts = 1 + self.max_retries
        async with AsyncExitStack() as stack:
            attempt = 0
            inner_stream: StreamedResponse | None = None
            while attempt < total_attempts:
                attempt += 1
                cm = inner.request_stream(
                    messages, model_settings, model_request_parameters, run_context
                )
                try:
                    async with asyncio.timeout(self.timeout_seconds):
                        inner_stream = await stack.enter_async_context(cm)
                    break
                except TimeoutError as exc:
                    if isinstance(exc, ModelRequestTimeoutError):
                        raise
                    await _cleanup_unentered_cm(cm, exc)
                    await stack.aclose()
                    if attempt < total_attempts:
                        self._log_retry(attempt, total_attempts)
                        continue
                    raise ModelRequestTimeoutError(
                        self._resolve_model_id(),
                        self.timeout_seconds,
                        total_attempts,
                    ) from exc

            assert inner_stream is not None

            async def _reopen_stream() -> StreamedResponse:
                nonlocal attempt
                while attempt < total_attempts:
                    attempt += 1
                    await stack.aclose()
                    cm = inner.request_stream(
                        messages,
                        model_settings,
                        model_request_parameters,
                        run_context,
                    )
                    try:
                        async with asyncio.timeout(self.timeout_seconds):
                            return await stack.enter_async_context(cm)
                    except TimeoutError as exc:
                        if isinstance(exc, ModelRequestTimeoutError):
                            raise
                        await _cleanup_unentered_cm(cm, exc)
                        await stack.aclose()
                        if attempt < total_attempts:
                            self._log_retry(attempt, total_attempts)
                            continue
                        raise ModelRequestTimeoutError(
                            self._resolve_model_id(),
                            self.timeout_seconds,
                            total_attempts,
                        ) from exc
                raise ModelRequestTimeoutError(
                    self._resolve_model_id(),
                    self.timeout_seconds,
                    attempt,
                )

            yield _TimeoutStreamedResponse(
                inner=inner_stream,
                model_wrapper=self,
                get_attempt=lambda: attempt,
                total_attempts=total_attempts,
                reopen_stream=_reopen_stream,
            )

    def __getattr__(self, item: str) -> Any:
        if item in {"_wrapped", "_model_spec", "wrapped"}:
            raise AttributeError(item)
        return getattr(self.wrapped, item)

    def __repr__(self) -> str:
        target = self._wrapped if self._wrapped is not None else self._model_spec
        return (
            f"{self.__class__.__name__}("
            f"wrapped={target!r}, "
            f"timeout_seconds={self.timeout_seconds!r}, "
            f"max_retries={self.max_retries!r})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TimeoutModel):
            return NotImplemented
        self_target = (
            self._wrapped if self._wrapped is not None else self._model_spec
        )
        other_target = (
            other._wrapped if other._wrapped is not None else other._model_spec
        )
        return (
            self_target == other_target
            and self.timeout_seconds == other.timeout_seconds
            and self.max_retries == other.max_retries
        )


ModelTimeoutWrapper = TimeoutModel


def wrap_model_with_timeout(
    model: Model | KnownModelName | str,
    timeout_seconds: float | int,
    max_retries: int = 1,
) -> Model | str:
    """Wrap *model* with :class:`TimeoutModel` when *timeout_seconds* > 0."""
    if timeout_seconds <= 0:
        return model
    return TimeoutModel(
        model,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
    )
