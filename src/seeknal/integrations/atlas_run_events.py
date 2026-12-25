"""Strict, bounded SSE reader for Atlas remote-run events."""

from __future__ import annotations

import codecs
from collections.abc import Iterator
from typing import Any, ContextManager, Protocol

import httpx

from seeknal.remote._contracts.canonical import canonical_json, loads_strict
from seeknal.remote._contracts.events import validate_stored_event

MAX_SSE_LINE_BYTES = 16 * 1024
MAX_SSE_BUFFER_BYTES = 32 * 1024
MAX_RESUMES = 4


class RunLogsProtocolError(RuntimeError):
    """The Catalog event stream did not match its reviewed contract."""

    def __init__(self, message: str = "Atlas returned an invalid run event stream.") -> None:
        super().__init__(message)


class RunLogsIncomplete(RuntimeError):
    """The stream ended before a validated run_end event."""

    def __init__(self) -> None:
        super().__init__("Atlas run event stream ended before run_end.")


class RunLogsTransportError(RuntimeError):
    """The event stream could not be read safely."""

    def __init__(self) -> None:
        super().__init__("Atlas run event stream is unavailable.")


class EventStreamClient(Protocol):
    def open_event_stream(self, run_id: str, since: int) -> ContextManager[httpx.Response]: ...
    def event_secrets(self) -> tuple[str, ...]: ...


def _safe_json_loads(raw: str) -> dict[str, Any]:
    try:
        value = loads_strict(raw)
    except Exception:
        raise RunLogsProtocolError() from None
    if not isinstance(value, dict):
        raise RunLogsProtocolError()
    return value


def _validate_envelope(
    fields: dict[str, str], *, run_id: str, expected_seq: int, secrets: tuple[str, ...],
) -> dict[str, Any]:
    if set(fields) != {"id", "event", "data"}:
        raise RunLogsProtocolError()
    raw_id = fields["id"]
    if (
        not raw_id.isascii()
        or not raw_id.isdecimal()
        or raw_id.startswith("0")
        or len(raw_id) > 16
    ):
        raise RunLogsProtocolError()
    seq = int(raw_id)
    if seq != expected_seq or seq > 9_007_199_254_740_991:
        raise RunLogsProtocolError()
    event_type = fields["event"]
    if not event_type or any(ord(char) < 33 or ord(char) > 126 for char in event_type):
        raise RunLogsProtocolError()
    event = _safe_json_loads(fields["data"])
    try:
        validate_stored_event(event)
    except Exception:
        raise RunLogsProtocolError() from None
    if event.get("seq") != seq or event.get("run_id") != run_id or event.get("type") != event_type:
        raise RunLogsProtocolError()
    canonical_json(event)

    def contains_secret(value: Any) -> bool:
        if isinstance(value, str):
            return any(secret and secret in value for secret in secrets)
        if isinstance(value, dict):
            return any(contains_secret(key) or contains_secret(item) for key, item in value.items())
        if isinstance(value, list):
            return any(contains_secret(item) for item in value)
        return False

    if contains_secret(event):
        raise RunLogsProtocolError()
    return event


def _iter_sse_events(
    response: httpx.Response,
    *,
    run_id: str,
    after_seq: int,
    secrets: tuple[str, ...],
) -> Iterator[dict[str, Any]]:
    content_type = response.headers.get("content-type", "")
    media_type = content_type.split(";", 1)[0].strip().lower()
    if media_type != "text/event-stream":
        raise RunLogsProtocolError()
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    text_buffer = ""
    fields: dict[str, str] = {}
    expected_seq = after_seq + 1

    def process_line(line: str) -> dict[str, Any] | None:
        nonlocal fields, expected_seq
        if len(line.encode("utf-8")) > MAX_SSE_LINE_BYTES:
            raise RunLogsProtocolError()
        if line == "":
            if not fields:
                return None
            event = _validate_envelope(
                fields,
                run_id=run_id,
                expected_seq=expected_seq,
                secrets=secrets,
            )
            fields = {}
            expected_seq += 1
            return event
        if line.startswith(":"):
            if fields:
                raise RunLogsProtocolError()
            return None
        if ":" not in line:
            raise RunLogsProtocolError()
        name, value = line.split(":", 1)
        if value.startswith(" "):
            value = value[1:]
        if name not in {"id", "event", "data"} or name in fields:
            raise RunLogsProtocolError()
        fields[name] = value
        return None

    try:
        if response.headers.get("content-encoding", "").lower() not in ("", "identity"):
            raise RunLogsProtocolError()
        for chunk in response.iter_raw():
            if not chunk:
                continue
            for offset in range(0, len(chunk), 4096):
                text_buffer += decoder.decode(chunk[offset : offset + 4096], final=False)
                while "\n" in text_buffer:
                    line, text_buffer = text_buffer.split("\n", 1)
                    if line.endswith("\r"):
                        line = line[:-1]
                    event = process_line(line)
                    if event is not None:
                        yield event
                if len(text_buffer.encode("utf-8")) > MAX_SSE_BUFFER_BYTES:
                    raise RunLogsProtocolError()
        text_buffer += decoder.decode(b"", final=True)
    except UnicodeError:
        raise RunLogsProtocolError() from None
    if text_buffer or fields:
        raise RunLogsProtocolError()


def iter_run_events(
    client: EventStreamClient,
    run_id: str,
    *,
    since: int = 0,
    follow: bool = True,
    max_resumes: int = MAX_RESUMES,
) -> Iterator[dict[str, Any]]:
    """Yield validated stored events and resume only recoverable read failures."""
    if not follow:
        raise RunLogsProtocolError("Finite non-follow log reads are not available.")
    if (
        not isinstance(max_resumes, int)
        or isinstance(max_resumes, bool)
        or not 0 <= max_resumes <= MAX_RESUMES
    ):
        raise RunLogsProtocolError()
    cursor = since
    resumes = 0
    while True:
        terminal = False
        try:
            with client.open_event_stream(run_id, cursor) as response:
                for event in _iter_sse_events(
                    response,
                    run_id=run_id,
                    after_seq=cursor,
                    secrets=client.event_secrets(),
                ):
                    yield event
                    cursor = event["seq"]
                    if event["type"] == "run_end":
                        terminal = True
                        break
        except RunLogsProtocolError:
            raise
        except httpx.TransportError:
            if resumes >= max_resumes:
                raise RunLogsIncomplete() from None
            resumes += 1
            continue
        except GeneratorExit:
            raise
        except Exception as error:
            from seeknal.integrations.atlas_runs import RunClientError

            if isinstance(error, RunClientError):
                raise
            # Fixed safe error; never reflect response or transport details.
            raise RunLogsTransportError() from None
        if terminal:
            return
        if resumes >= max_resumes:
            raise RunLogsIncomplete()
        resumes += 1
