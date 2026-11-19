"""Per-request timeout and bounded retry wrapper for Seeknal Ask LLM models."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import replace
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

# Per-await cleanup deadline cap (min(timeout_seconds, 10)).
# The cap applies to each cleanup await individually rather than the entire
# cleanup sequence: with up to three bounded awaits per attempt (iterator
# aclose, unentered context-manager cleanup, and stack exit), worst-case
# cleanup overhead before ModelRequestTimeoutError is approximately
# (1 + max_retries) * 3 * min(timeout_seconds, 10) seconds. The bound is
# best-effort: cleanup code that swallows the first cancellation and awaits
# again, or uses shielded teardown, can run past it.
_CLEANUP_TIMEOUT_CAP_SECONDS = 10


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


class ModelStreamCloseTimeoutError(ModelRequestTimeoutError):
    """Raised when an explicit stream cancel() or close_stream() call exceeds the cleanup deadline."""

    def __init__(
        self,
        model_id: str,
        operation: str,
        timeout_seconds: float | int,
        message: str | None = None,
    ) -> None:
        self.operation = operation
        if message is None:
            timeout_display = _format_timeout_display(timeout_seconds)
            message = (
                f"Model stream {operation} for '{model_id}' timed out after "
                f"{timeout_display}s."
            )
        super().__init__(
            model_id=model_id,
            timeout_seconds=timeout_seconds,
            attempts=None,
            message=message,
        )


def _handle_cleanup_timeout(
    *,
    timeout: float | int,
    model_id: str | None,
    operation: str | None,
    raise_on_timeout: bool,
    cause: BaseException,
) -> None:
    if raise_on_timeout:
        raise ModelStreamCloseTimeoutError(
            model_id=model_id or "unknown",
            operation=operation or "close_stream",
            timeout_seconds=timeout,
        ) from cause
    timeout_display = _format_timeout_display(timeout)
    if model_id is not None:
        logger.warning(
            "Model stream cleanup for '%s' timed out after %ss; continuing",
            model_id,
            timeout_display,
        )
    else:
        logger.warning(
            "Model stream cleanup timed out after %ss; continuing",
            timeout_display,
        )


async def _bounded_cleanup(
    awaitable_factory: Any,
    *,
    timeout: float | int,
    suppress_errors: bool = True,
    model_id: str | None = None,
    operation: str | None = None,
    raise_on_timeout: bool = False,
) -> Any:
    """Await a cleanup coroutine with a bounded deadline."""
    try:
        async with asyncio.timeout(timeout) as deadline:
            return await awaitable_factory()
    except TimeoutError as exc:
        if deadline.expired():
            _handle_cleanup_timeout(
                timeout=timeout,
                model_id=model_id,
                operation=operation,
                raise_on_timeout=raise_on_timeout,
                cause=exc,
            )
            return None
        if not suppress_errors:
            raise
        return None
    except Exception as exc:
        if deadline.expired():
            _handle_cleanup_timeout(
                timeout=timeout,
                model_id=model_id,
                operation=operation,
                raise_on_timeout=raise_on_timeout,
                cause=exc,
            )
            return None
        if not suppress_errors:
            raise
        return None


async def _cleanup_unentered_cm(
    cm: Any,
    exc: BaseException,
    *,
    timeout: float | int,
    model_id: str | None = None,
) -> None:
    """Clean up an async context manager whose ``__aenter__`` was interrupted."""
    gen = getattr(cm, "gen", None)
    if gen is not None:
        if getattr(gen, "ag_frame", None) is not None:
            await _bounded_cleanup(
                gen.aclose, timeout=timeout, model_id=model_id
            )
        return
    aexit = getattr(cm, "__aexit__", None)
    if aexit is not None:
        await _bounded_cleanup(
            lambda: aexit(type(exc), exc, exc.__traceback__),
            timeout=timeout,
            model_id=model_id,
        )


class _TimeoutStreamedResponse(StreamedResponse):
    """StreamedResponse proxy enforcing a per-event idle timeout."""

    def __init__(
        self,
        inner: StreamedResponse | Any,
        model_wrapper: TimeoutModel,
        attempt: int = 1,
        inner_iterator: AsyncIterator[ModelResponseStreamEvent] | None = None,
        first_event: ModelResponseStreamEvent | None = None,
        has_first_event: bool = False,
    ) -> None:
        self._inner = inner
        self._model_wrapper = model_wrapper
        self._attempt = attempt
        self._inner_iterator = inner_iterator
        self._first_event = first_event
        self._has_pending_first_event = has_first_event
        self._stream_empty = not has_first_event and inner_iterator is not None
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
        inner_usage = getattr(self._inner, "_usage", None)
        if isinstance(inner_usage, RequestUsage):
            return inner_usage
        usage_attr = getattr(self._inner, "usage", None)
        if isinstance(usage_attr, RequestUsage):
            return usage_attr
        if callable(usage_attr):
            return usage_attr()
        return RequestUsage()

    def __aiter__(self) -> AsyncIterator[ModelResponseStreamEvent]:
        if self._timed_iterator is None:
            self._timed_iterator = self._iter_events()
        return self._timed_iterator

    async def _get_event_iterator(self) -> AsyncIterator[ModelResponseStreamEvent]:
        async for event in self:
            yield event

    async def _iter_events(self) -> AsyncIterator[ModelResponseStreamEvent]:
        if self._stream_empty:
            return
        it = (
            self._inner_iterator
            if self._inner_iterator is not None
            else self._inner.__aiter__()
        )
        try:
            if self.cancelled:
                return
            if self._has_pending_first_event:
                self._has_pending_first_event = False
                first_event = self._first_event
                self._first_event = None
                assert first_event is not None
                yield first_event

            while True:
                if self.cancelled:
                    return
                try:
                    async with asyncio.timeout(
                        self._model_wrapper.timeout_seconds
                    ) as deadline:
                        event = await anext(it)
                except StopAsyncIteration:
                    return
                except TimeoutError as exc:
                    if not deadline.expired():
                        raise
                    if hasattr(it, "aclose"):
                        await _bounded_cleanup(
                            it.aclose,
                            timeout=self._model_wrapper._cleanup_timeout_seconds(),
                            model_id=self._model_wrapper._resolve_model_id(),
                        )
                    raise ModelRequestTimeoutError(
                        self._model_wrapper._resolve_model_id(),
                        self._model_wrapper.timeout_seconds,
                        self._attempt,
                    ) from exc
                yield event
        finally:
            if hasattr(it, "aclose"):
                await _bounded_cleanup(
                    it.aclose,
                    timeout=self._model_wrapper._cleanup_timeout_seconds(),
                    model_id=self._model_wrapper._resolve_model_id(),
                )

    def get(self) -> ModelResponse:
        response = self._inner.get()
        if self._has_pending_first_event and isinstance(response, ModelResponse):
            return replace(response, parts=[])
        return response

    async def cancel(self) -> None:
        self._cancelled = True
        cancel_fn = getattr(self._inner, "cancel", None)
        if cancel_fn is not None:
            await _bounded_cleanup(
                cancel_fn,
                timeout=self._model_wrapper._cleanup_timeout_seconds(),
                suppress_errors=False,
                model_id=self._model_wrapper._resolve_model_id(),
                operation="cancel",
                raise_on_timeout=True,
            )

    async def close_stream(self) -> None:
        close_fn = getattr(self._inner, "close_stream", None)
        if close_fn is not None:
            await _bounded_cleanup(
                close_fn,
                timeout=self._model_wrapper._cleanup_timeout_seconds(),
                suppress_errors=False,
                model_id=self._model_wrapper._resolve_model_id(),
                operation="close_stream",
                raise_on_timeout=True,
            )

    def get_stream_cancel_errors(self) -> tuple[type[BaseException], ...]:
        fn = getattr(self._inner, "get_stream_cancel_errors", None)
        if fn is not None:
            return fn()
        return super().get_stream_cancel_errors()

    @property
    def cancelled(self) -> bool:
        return bool(
            getattr(self, "_cancelled", False)
            or getattr(self._inner, "cancelled", False)
        )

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
    """WrapperModel that enforces a per-request timeout and bounded retry.

    Stream cleanup awaits are bounded by ``min(timeout_seconds, 10)`` per await
    rather than across the whole cleanup sequence. With up to three bounded
    cleanup awaits per attempt (iterator ``aclose``, unentered context-manager
    cleanup, and ``AsyncExitStack.__aexit__``), the worst-case cleanup time
    added before ``ModelRequestTimeoutError`` is approximately
    ``(1 + max_retries) * 3 * min(timeout_seconds, 10)`` seconds. This bound is
    best-effort: cleanup coroutines that swallow the first cancellation and
    await again, or use shielded teardown, can run past it.
    """

    def __init__(
        self,
        wrapped: Model | KnownModelName | str,
        timeout_seconds: float | int = 120,
        max_retries: int = 1,
    ) -> None:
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

    def _cleanup_timeout_seconds(self) -> float | int:
        return min(self.timeout_seconds, _CLEANUP_TIMEOUT_CAP_SECONDS)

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
                async with asyncio.timeout(self.timeout_seconds) as deadline:
                    return await inner.request(
                        messages, model_settings, model_request_parameters
                    )
            except TimeoutError as exc:
                if not deadline.expired():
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
        attempt = 0
        stack: AsyncExitStack | None = None
        inner_stream: StreamedResponse | None = None
        inner_iterator: AsyncIterator[ModelResponseStreamEvent] | None = None
        first_event: ModelResponseStreamEvent | None = None
        has_first_event = False

        while attempt < total_attempts:
            attempt += 1
            attempt_stack = AsyncExitStack()
            cm = inner.request_stream(
                messages, model_settings, model_request_parameters, run_context
            )
            entered = False
            it: AsyncIterator[ModelResponseStreamEvent] | None = None
            try:
                async with asyncio.timeout(self.timeout_seconds) as deadline:
                    inner_stream = await attempt_stack.enter_async_context(cm)
                    entered = True
                    it = inner_stream.__aiter__()
                    try:
                        first_event = await anext(it)
                        has_first_event = True
                    except StopAsyncIteration:
                        first_event = None
                        has_first_event = False
                stack = attempt_stack
                inner_iterator = it
                break
            except TimeoutError as exc:
                cleanup_timeout = self._cleanup_timeout_seconds()
                model_id = self._resolve_model_id()
                if it is not None and hasattr(it, "aclose"):
                    await _bounded_cleanup(
                        it.aclose,
                        timeout=cleanup_timeout,
                        model_id=model_id,
                    )
                if not entered:
                    await _cleanup_unentered_cm(
                        cm, exc, timeout=cleanup_timeout, model_id=model_id
                    )
                await _bounded_cleanup(
                    lambda: attempt_stack.__aexit__(
                        type(exc), exc, exc.__traceback__
                    ),
                    timeout=cleanup_timeout,
                    model_id=model_id,
                )
                if not deadline.expired():
                    raise
                if attempt < total_attempts:
                    self._log_retry(attempt, total_attempts)
                    continue
                raise ModelRequestTimeoutError(
                    model_id,
                    self.timeout_seconds,
                    total_attempts,
                ) from exc
            except BaseException as exc:
                cleanup_timeout = self._cleanup_timeout_seconds()
                model_id = self._resolve_model_id()
                if it is not None and hasattr(it, "aclose"):
                    await _bounded_cleanup(
                        it.aclose,
                        timeout=cleanup_timeout,
                        model_id=model_id,
                    )
                if not entered:
                    await _cleanup_unentered_cm(
                        cm, exc, timeout=cleanup_timeout, model_id=model_id
                    )
                await _bounded_cleanup(
                    lambda: attempt_stack.__aexit__(
                        type(exc), exc, exc.__traceback__
                    ),
                    timeout=cleanup_timeout,
                    model_id=model_id,
                )
                raise

        assert stack is not None
        assert inner_stream is not None
        assert inner_iterator is not None

        proxy = _TimeoutStreamedResponse(
            inner=inner_stream,
            model_wrapper=self,
            attempt=attempt,
            inner_iterator=inner_iterator,
            first_event=first_event,
            has_first_event=has_first_event,
        )
        body_exc: BaseException | None = None
        try:
            yield proxy
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            cleanup_timeout = self._cleanup_timeout_seconds()
            model_id = self._resolve_model_id()
            if hasattr(inner_iterator, "aclose"):
                await _bounded_cleanup(
                    inner_iterator.aclose,
                    timeout=cleanup_timeout,
                    model_id=model_id,
                )
            if body_exc is not None:
                await _bounded_cleanup(
                    lambda: stack.__aexit__(
                        type(body_exc), body_exc, body_exc.__traceback__
                    ),
                    timeout=cleanup_timeout,
                    model_id=model_id,
                )
            else:
                await _bounded_cleanup(
                    lambda: stack.__aexit__(None, None, None),
                    timeout=cleanup_timeout,
                    suppress_errors=False,
                    model_id=model_id,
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
