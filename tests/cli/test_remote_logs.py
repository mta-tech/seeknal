"""Synthetic SSE and CLI controls for ``seeknal runs logs``."""

from __future__ import annotations

import json
from typing import Iterator

import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli import runs as runs_module
from seeknal.cli.main import app
from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_run_events import (
    RunLogsIncomplete,
    RunLogsProtocolError,
)
from seeknal.integrations.atlas_runs import AtlasRunsClient, RunClientError


RUN_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
TOKEN = "synthetic-logs-bearer"
runner = CliRunner()


@pytest.fixture(autouse=True)
def _enable_experimental_remote_run(monkeypatch):
    monkeypatch.setenv("SEEKNAL_EXPERIMENTAL_REMOTE_RUN", "1")


def _event(seq: int, *, msg: str = "useful log", event_type: str = "log") -> dict:
    common = {
        "seq": seq,
        "src_seq": seq,
        "ts": f"2026-11-22T00:{(seq // 60) % 60:02d}:{seq % 60:02d}.000Z",
        "run_id": RUN_ID,
        "src": "controller" if event_type == "log" else "supervisor",
        "type": event_type,
    }
    if event_type == "log":
        return {**common, "level": "info", "msg": msg}
    return {**common, "status": "failed", "reason": "synthetic failure"}


def _frame(event: dict, *, event_name: str | None = None, event_id: int | None = None) -> bytes:
    name = event_name if event_name is not None else str(event["type"])
    cursor = event_id if event_id is not None else int(event["seq"])
    return (
        f"id: {cursor}\nevent: {name}\ndata: "
        + json.dumps(event, ensure_ascii=False, separators=(",", ":"))
        + "\n\n"
    ).encode()


class _Chunks(httpx.SyncByteStream):
    def __init__(self, chunks: list[bytes], *, failure: Exception | None = None) -> None:
        self.chunks = chunks
        self.failure = failure
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        yield from self.chunks
        if self.failure is not None:
            raise self.failure

    def close(self) -> None:
        self.closed = True


def _client(handler, *, token: str = TOKEN, refresher=None, allow_refresh: bool = False):
    return AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.internal",
            token=token,
            timeout_seconds=20.0,
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        token_refresher=refresher,
        allow_refresh=allow_refresh,
    )


def test_exact_get_cursor_bearer_fragmented_utf8_ping_and_failed_terminal() -> None:
    calls: list[tuple[str, str, str, str | None]] = []
    stream: _Chunks | None = None
    log = _event(2, msg="résultat useful")
    terminal = _event(3, event_type="run_end")
    wire = b": ping\n\n" + _frame(log) + _frame(terminal)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal stream
        calls.append((request.method, request.url.path, request.url.query.decode(), request.headers.get("authorization")))
        assert request.headers["accept"] == "text/event-stream"
        assert request.headers["accept-encoding"] == "identity"
        stream = _Chunks([wire[:7], wire[7:31], wire[31:73], wire[73:]])
        return httpx.Response(200, headers={"content-type": "text/event-stream; charset=utf-8"}, stream=stream)

    client = _client(handler)
    assert list(client.iter_events(RUN_ID, since=1)) == [log, terminal]
    assert calls == [(
        "GET", f"/api/runtime/v1/runs/{RUN_ID}/events", "since=1", f"Bearer {TOKEN}",
    )]
    assert stream is not None and stream.closed


@pytest.mark.parametrize("run_id,since", [("bad", 0), (RUN_ID, -1), (RUN_ID, True), (RUN_ID, 2**53)])
def test_invalid_run_or_since_fails_before_transport(run_id, since) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    with pytest.raises((RunLogsProtocolError, RunClientError)):
        list(_client(handler).iter_events(run_id, since=since))
    assert calls == 0


@pytest.mark.parametrize(
    "payload",
    [
        _frame(_event(1), event_id=2),
        _frame(_event(1), event_name="node_log"),
        _frame({**_event(1), "run_id": "01ARZ3NDEKTSV4RRFFQ69G5FAW"}),
        _frame(_event(1)) + _frame(_event(1)),
        b"id: 1\nevent: log\ndata: {bad json}\n\n",
        b"id: 1\nid: 1\nevent: log\ndata: {}\n\n",
        b"data: " + b"x" * 9000 + b"\n\n",
        b"x" * (32 * 1024 + 1),
    ],
)
def test_malformed_duplicate_or_mismatched_frames_fail_closed_without_resume(payload: bytes) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_Chunks([payload]))

    with pytest.raises(RunLogsProtocolError):
        list(_client(handler).iter_events(RUN_ID))
    assert calls == 1


@pytest.mark.parametrize("max_resumes", [-1, 5, True])
def test_resume_bound_is_validated_before_transport(max_resumes) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    with pytest.raises(RunLogsProtocolError):
        list(_client(handler).iter_events(RUN_ID, max_resumes=max_resumes))
    assert calls == 0


def test_duplicate_json_keys_are_rejected_without_resume() -> None:
    payload = (
        'id: 1\nevent: log\ndata: {"seq":1,"seq":1,'
        f'"src_seq":1,"ts":"2026-11-22T00:00:01.000Z","run_id":"{RUN_ID}",'
        '"src":"controller","type":"log","level":"info","msg":"x"}\n\n'
    ).encode()
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_Chunks([payload]))

    with pytest.raises(RunLogsProtocolError):
        list(_client(handler).iter_events(RUN_ID))
    assert calls == 1


def test_many_bounded_valid_frames_in_one_chunk_are_processed() -> None:
    events = [_event(seq, msg=f"message-{seq}") for seq in range(1, 101)]
    events.append(_event(101, event_type="run_end"))
    payload = b"".join(_frame(event) for event in events)
    client = _client(lambda _request: httpx.Response(
        200, headers={"content-type": "text/event-stream"}, stream=_Chunks([payload]),
    ))
    assert [item["seq"] for item in client.iter_events(RUN_ID)] == list(range(1, 102))


def test_compressed_sse_is_refused_without_resume() -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream", "content-encoding": "gzip"},
            stream=_Chunks([_frame(_event(1, event_type="run_end"))]),
        )

    with pytest.raises(RunLogsProtocolError):
        list(_client(handler).iter_events(RUN_ID))
    assert calls == 1


def test_content_type_must_be_exact_event_stream_media_type() -> None:
    calls = 0

    def invalid(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200, headers={"content-type": "text/event-streaming"},
            stream=_Chunks([_frame(_event(1, event_type="run_end"))]),
        )

    with pytest.raises(RunLogsProtocolError):
        list(_client(invalid).iter_events(RUN_ID))
    assert calls == 1

    valid = _client(lambda _request: httpx.Response(
        200,
        headers={"content-type": "text/event-stream; charset=utf-8"},
        stream=_Chunks([_frame(_event(1, event_type="run_end"))]),
    ))
    assert list(valid.iter_events(RUN_ID))[-1]["type"] == "run_end"


def test_bearer_reflected_inside_event_is_rejected_before_yield() -> None:
    wire = _frame(_event(1, msg=f"prefix {TOKEN} suffix")) + _frame(_event(2, event_type="run_end"))
    client = _client(lambda _request: httpx.Response(
        200, headers={"content-type": "text/event-stream"}, stream=_Chunks([wire]),
    ))
    observed = []
    with pytest.raises(RunLogsProtocolError):
        for event in client.iter_events(RUN_ID):
            observed.append(event)
    assert observed == []


def test_json_escaped_bearer_reflection_is_rejected() -> None:
    token = 'synthetic"\\logs-token'
    wire = _frame(_event(1, msg=f"prefix {token} suffix")) + _frame(
        _event(2, event_type="run_end"),
    )
    client = _client(
        lambda _request: httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=_Chunks([wire]),
        ),
        token=token,
    )
    with pytest.raises(RunLogsProtocolError):
        list(client.iter_events(RUN_ID))


def test_recoverable_interruption_resumes_exclusively_from_last_rendered_cursor() -> None:
    queries: list[str] = []
    first = _frame(_event(1))
    second = _frame(_event(2)) + _frame(_event(3, event_type="run_end"))

    def handler(request: httpx.Request) -> httpx.Response:
        queries.append(request.url.query.decode())
        if len(queries) == 1:
            failure = httpx.RemoteProtocolError("synthetic interruption")
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_Chunks([first], failure=failure))
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_Chunks([second]))

    assert [event["seq"] for event in _client(handler).iter_events(RUN_ID)] == [1, 2, 3]
    assert queries == ["since=0", "since=1"]


def test_clean_eof_before_terminal_is_incomplete_and_resume_is_bounded() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.query.decode())
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_Chunks([_frame(_event(1)) if len(calls) == 1 else b""]))

    observed: list[int] = []
    with pytest.raises(RunLogsIncomplete):
        for event in _client(handler).iter_events(RUN_ID, max_resumes=2):
            observed.append(event["seq"])
    assert observed == [1]
    assert calls == ["since=0", "since=1", "since=1"]


def test_explicit_token_never_refreshes_but_managed_token_refreshes_once() -> None:
    explicit_calls = 0
    refresh_calls = 0

    def unauthorized(_request: httpx.Request) -> httpx.Response:
        nonlocal explicit_calls
        explicit_calls += 1
        return httpx.Response(401, json={"error": "unauthorized", "token": TOKEN})

    def refresher() -> str:
        nonlocal refresh_calls
        refresh_calls += 1
        return "fresh-managed-token"

    with pytest.raises(RunClientError):
        list(_client(unauthorized, refresher=refresher).iter_events(RUN_ID))
    assert explicit_calls == 1 and refresh_calls == 0

    auth: list[str | None] = []
    terminal = _frame(_event(1, event_type="run_end"))

    def managed(request: httpx.Request) -> httpx.Response:
        auth.append(request.headers.get("authorization"))
        if len(auth) == 1:
            return httpx.Response(401)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_Chunks([terminal]))

    assert list(_client(managed, refresher=refresher, allow_refresh=True).iter_events(RUN_ID))[-1]["type"] == "run_end"
    assert auth == [f"Bearer {TOKEN}", "Bearer fresh-managed-token"]
    assert refresh_calls == 1


@pytest.mark.parametrize("status", [403, 404, 500])
def test_http_errors_are_safe_and_never_retry_or_reflect_body(status: int) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, json={"error": f"private {TOKEN} https://portal.internal"})

    with pytest.raises(RunClientError) as caught:
        list(_client(handler).iter_events(RUN_ID))
    assert calls == 1
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


def test_generator_close_closes_response_stream() -> None:
    stream = _Chunks([_frame(_event(1)) + _frame(_event(2, event_type="run_end"))])
    client = _client(lambda _request: httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=stream))
    iterator = client.iter_events(RUN_ID)
    assert next(iterator)["seq"] == 1
    close = getattr(iterator, "close", None)
    assert callable(close)
    close()
    assert stream.closed


class _FakeEventsClient:
    def __init__(self, events=None, failure: Exception | None = None) -> None:
        self.events = events or []
        self.failure = failure
        self.calls = []

    def iter_events(self, run_id: str, *, since=0, follow=True, max_resumes=4):
        self.calls.append((run_id, since, follow, max_resumes))
        yield from self.events
        if self.failure is not None:
            raise self.failure


def test_cli_follow_json_writes_events_only_to_stdout_and_failed_terminal_is_complete(monkeypatch) -> None:
    events = [_event(1), _event(2, event_type="run_end")]
    client = _FakeEventsClient(events)
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: client)
    result = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow", "--since", "0", "--json"])
    assert result.exit_code == 0, result.output
    assert [json.loads(line) for line in result.stdout.splitlines()] == events
    assert result.stderr == ""
    assert client.calls == [(RUN_ID, 0, True, 4)]


def test_cli_plain_output_preserves_text_without_controls_or_bearer(monkeypatch) -> None:
    message = "colored\x1b[31m useful\nnext\tline\x85\u202esecret"
    client = _FakeEventsClient([_event(1, msg=message), _event(2, event_type="run_end")])
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: client)
    result = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow"])
    assert result.exit_code == 0, result.output
    assert "colored" in result.stdout and "useful" in result.stdout and "next" in result.stdout
    assert "\x1b" not in result.stdout and "\x85" not in result.stdout
    assert "\u202e" not in result.stdout and TOKEN not in result.output


def test_cli_clean_eof_is_incomplete_with_json_stdout_and_stderr_diagnostic(monkeypatch) -> None:
    client = _FakeEventsClient([_event(1)], RunLogsIncomplete())
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: client)
    result = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow", "--json"])
    assert result.exit_code == 1
    assert [json.loads(line)["seq"] for line in result.stdout.splitlines()] == [1]
    assert "incomplete" in result.stderr.lower()
    assert TOKEN not in result.output


def test_cli_no_follow_and_invalid_input_do_not_create_client(monkeypatch) -> None:
    calls = 0

    def factory():
        nonlocal calls
        calls += 1
        return _FakeEventsClient([])

    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", factory)
    no_follow = runner.invoke(app, ["runs", "logs", RUN_ID])
    invalid_id = runner.invoke(app, ["runs", "logs", "bad", "--follow"])
    invalid_since = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow", "--since", "-1"])
    assert no_follow.exit_code == 2
    assert invalid_id.exit_code == 2
    assert invalid_since.exit_code == 2
    assert calls == 0


def test_cli_output_failure_reports_prior_rendered_cursor_and_closes_iterator(monkeypatch) -> None:
    class ClosingClient(_FakeEventsClient):
        closed = False

        def iter_events(self, run_id: str, *, since=0, follow=True, max_resumes=4):
            try:
                yield _event(1)
                yield _event(2)
                yield _event(3, event_type="run_end")
            finally:
                self.closed = True

    client = ClosingClient()
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: client)
    real_echo = runs_module.typer.echo
    event_lines = 0

    def fail_second_event(message=None, *args, **kwargs):
        nonlocal event_lines
        if not kwargs.get("err") and isinstance(message, str) and message.startswith("{"):
            event_lines += 1
            if event_lines == 2:
                raise OSError("synthetic output failure with secret")
        return real_echo(message, *args, **kwargs)

    monkeypatch.setattr(runs_module.typer, "echo", fail_second_event)
    result = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow", "--json"])
    assert result.exit_code == 1
    assert [json.loads(line)["seq"] for line in result.stdout.splitlines()] == [1]
    assert "--since 1" in result.stderr
    assert "synthetic output" not in result.output
    assert client.closed


def test_cli_keyboard_interrupt_closes_iterator_and_returns_130(monkeypatch) -> None:
    class InterruptingClient(_FakeEventsClient):
        closed = False

        def iter_events(self, run_id: str, *, since=0, follow=True, max_resumes=4):
            try:
                yield _event(1)
                raise KeyboardInterrupt
            finally:
                self.closed = True

    client = InterruptingClient()
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: client)
    result = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow", "--json"])
    assert result.exit_code == 130
    assert [json.loads(line)["seq"] for line in result.stdout.splitlines()] == [1]
    assert "stopped by caller" in result.stderr.lower()
    assert client.closed
