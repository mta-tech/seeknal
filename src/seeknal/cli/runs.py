"""Inspect, follow, and cancel Atlas remote runs."""

from __future__ import annotations

import json
import unicodedata

import typer

from seeknal.integrations.atlas_run_events import (
    RunLogsIncomplete,
    RunLogsProtocolError,
    RunLogsTransportError,
)
from seeknal.integrations.atlas_runs import (
    EXPERIMENTAL_REMOTE_RUN_MESSAGE,
    PORTAL_HTTPS_ERROR,
    PORTAL_NOT_CONFIGURED_ERROR,
    REMOTE_RUN_UNAVAILABLE_MESSAGE,
    RemoteRunUnavailable,
    RunClientError,
    create_runs_client_from_env,
    experimental_remote_run_enabled,
)
from seeknal.remote._contracts.errors import ContractError
from seeknal.remote._contracts.events import ULID_PATTERN, validate_stored_event
from seeknal.ui.output import echo_error

# Narrow factory alias kept in this module so CLI tests and future command wiring
# can inject the read-only event client without changing status/cancel behavior.
create_run_events_client_from_env = create_runs_client_from_env


runs_app = typer.Typer(
    name="runs",
    help="Inspect, follow, and cancel Atlas remote runs.",
)

_RUN_STATUSES = frozenset(
    {
        "submitted",
        "granted",
        "starting",
        "running",
        "succeeded",
        "failed",
        "cancelled",
        "denied",
        "timed_out",
        "lost",
    }
)
_SAFE_CLIENT_ERRORS = frozenset(
    {
        "Atlas authentication is required. Run 'seeknal auth login'.",
        "Atlas authentication expired. Run 'seeknal auth login'.",
        "Atlas is unavailable. Try again later.",
        "Atlas is unavailable; cancellation outcome is unknown. Check status before retrying.",
        "You do not have access to this run.",
        "Run not found.",
        "Atlas could not process the run request.",
        "Atlas returned an invalid run response.",
        "Atlas returned an invalid cancellation response; outcome is unknown. Check status before retrying.",
        "Atlas configuration is invalid.",
        PORTAL_NOT_CONFIGURED_ERROR,
        PORTAL_HTTPS_ERROR,
        REMOTE_RUN_UNAVAILABLE_MESSAGE,
    }
)


@runs_app.callback()
def _require_experimental_flag() -> None:
    if not experimental_remote_run_enabled():
        echo_error(EXPERIMENTAL_REMOTE_RUN_MESSAGE)
        raise typer.Exit(2)


def _validate_run_id(run_id: str) -> None:
    if not ULID_PATTERN.fullmatch(run_id):
        echo_error("Invalid run ID; expected a 26-character ULID.")
        raise typer.Exit(2)


def _validate_reason(reason: str) -> None:
    try:
        utf16_length = len(reason.encode("utf-16-le")) // 2
    except UnicodeEncodeError:
        utf16_length = 0
    if not 1 <= utf16_length <= 1024:
        echo_error("Cancellation reason must contain 1 to 1024 UTF-16 code units.")
        raise typer.Exit(2)


def _validate_since(since: int) -> None:
    if isinstance(since, bool) or not 0 <= since <= 9_007_199_254_740_991:
        typer.echo("Invalid event cursor; --since must be a safe nonnegative integer.", err=True)
        raise typer.Exit(2)


def _client():
    client = create_runs_client_from_env()
    if client is None:
        echo_error(PORTAL_NOT_CONFIGURED_ERROR)
        raise typer.Exit(2)
    return client


def _report_client_error(error: RunClientError) -> None:
    message = str(error)
    if message not in _SAFE_CLIENT_ERRORS:
        message = "Atlas could not process the run request."
    echo_error(message)


def _safe_result(result: dict[str, object], *, include_changed: bool = False) -> None:
    invalid_message = (
        "Atlas returned an invalid cancellation response; outcome is unknown. "
        "Check status before retrying."
        if include_changed
        else "Atlas returned an invalid run response."
    )
    run_id = result.get("run_id")
    status = result.get("status")
    if not isinstance(run_id, str) or not ULID_PATTERN.fullmatch(run_id):
        raise RunClientError(invalid_message)
    if not isinstance(status, str) or status not in _RUN_STATUSES:
        raise RunClientError(invalid_message)
    changed = result.get("changed")
    if include_changed and not isinstance(changed, bool):
        raise RunClientError(invalid_message)
    typer.echo(f"run_id: {run_id}")
    typer.echo(f"status: {status}")
    if include_changed:
        typer.echo(f"changed: {str(changed).lower()}")


def _safe_plain_text(value: object) -> str:
    """Preserve useful text without emitting raw terminal control characters."""

    if value is None:
        return ""
    rendered: list[str] = []
    for char in str(value):
        code = ord(char)
        if char == "\n":
            rendered.append(r"\n")
        elif char == "\r":
            rendered.append(r"\r")
        elif char == "\t":
            rendered.append(" ")
        elif (
            code < 32
            or 0x7F <= code <= 0x9F
            or unicodedata.category(char) in {"Cc", "Cf", "Cs", "Zl", "Zp"}
        ):
            rendered.append(f"\\u{code:04x}")
        else:
            rendered.append(char)
    return "".join(rendered)


def _plain_event(event: dict[str, object]) -> str:
    prefix = f"[{event['seq']}] {event['type']}"
    if event["type"] == "log":
        return f"{prefix} {_safe_plain_text(event['level'])}: {_safe_plain_text(event['msg'])}"
    if event["type"] == "node_log":
        return (
            f"{prefix} {_safe_plain_text(event['node_id'])} "
            f"{_safe_plain_text(event['level'])}: {_safe_plain_text(event['msg'])}"
        )
    if event["type"] in {"node_start", "node_end"}:
        suffix = _safe_plain_text(event.get("node_id"))
        if event["type"] == "node_end":
            suffix += f" {_safe_plain_text(event.get('status'))}"
            if event.get("error"):
                suffix += f" ({_safe_plain_text(event['error'])})"
        return f"{prefix} {suffix}"
    if event["type"] == "run_end":
        suffix = f"event_status={_safe_plain_text(event.get('status'))}"
        if event.get("reason"):
            suffix += f" ({_safe_plain_text(event['reason'])})"
        return f"{prefix} {suffix}"
    if event["type"] == "events_gap":
        return f"{prefix} {_safe_plain_text(event.get('reason'))}"
    return prefix


@runs_app.command("status")
def status(run_id: str = typer.Argument(..., help="Remote run ULID.")) -> None:
    """Show the current status of a remote run."""

    _validate_run_id(run_id)
    try:
        _safe_result(_client().get_status(run_id))
    except RemoteRunUnavailable as exc:
        echo_error(str(exc) or REMOTE_RUN_UNAVAILABLE_MESSAGE)
        raise typer.Exit(2) from exc
    except RunClientError as exc:
        _report_client_error(exc)
        raise typer.Exit(2 if str(exc) == PORTAL_HTTPS_ERROR else 1) from exc


@runs_app.command("cancel")
def cancel(
    run_id: str = typer.Argument(..., help="Remote run ULID."),
    reason: str = typer.Option(..., "--reason", help="Cancellation reason."),
) -> None:
    """Request cancellation of a remote run."""

    _validate_run_id(run_id)
    _validate_reason(reason)
    try:
        _safe_result(_client().cancel(run_id, reason), include_changed=True)
    except RemoteRunUnavailable as exc:
        echo_error(str(exc) or REMOTE_RUN_UNAVAILABLE_MESSAGE)
        raise typer.Exit(2) from exc
    except RunClientError as exc:
        _report_client_error(exc)
        raise typer.Exit(2 if str(exc) == PORTAL_HTTPS_ERROR else 1) from exc


@runs_app.command("logs")
def logs(
    run_id: str = typer.Argument(..., help="Remote run ULID."),
    follow: bool = typer.Option(False, "--follow", "-f", help="Follow live run events."),
    since: int = typer.Option(0, "--since", min=0, help="Resume after this global event cursor."),
    json_output: bool = typer.Option(False, "--json", help="Write canonical event JSON lines."),
) -> None:
    """Follow validated Atlas run events until a verified run_end event."""

    if not ULID_PATTERN.fullmatch(run_id):
        typer.echo("Invalid run ID; expected a 26-character ULID.", err=True)
        raise typer.Exit(2)
    _validate_since(since)
    if not follow:
        typer.echo("Finite run log reads are not available yet; use --follow.", err=True)
        raise typer.Exit(2)

    iterator = None
    terminal = False
    last_cursor = since
    try:
        client = create_run_events_client_from_env()
        if client is None:
            typer.echo(PORTAL_NOT_CONFIGURED_ERROR, err=True)
            raise typer.Exit(2)
        iterator = client.iter_events(run_id, since=since, follow=True)
        for event in iterator:
            validate_stored_event(event)
            if event.get("run_id") != run_id:
                raise RunLogsProtocolError()
            seq = event.get("seq")
            if not isinstance(seq, int) or isinstance(seq, bool) or seq <= last_cursor:
                raise RunLogsProtocolError()
            if json_output:
                typer.echo(
                    json.dumps(
                        event,
                        ensure_ascii=True,
                        allow_nan=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                )
            else:
                typer.echo(_plain_event(event))
            last_cursor = seq
            if event.get("type") == "run_end":
                terminal = True
                break
        if not terminal:
            raise RunLogsIncomplete()
    except KeyboardInterrupt:
        typer.echo("Run log following stopped by caller.", err=True)
        raise typer.Exit(130) from None
    except (RunLogsIncomplete, RunLogsProtocolError, RunLogsTransportError, ContractError):
        typer.echo(
            f"Run event stream is incomplete or invalid. Resume with --since {last_cursor}.",
            err=True,
        )
        raise typer.Exit(1) from None
    except OSError:
        typer.echo(
            f"Run event output failed. Resume with --since {last_cursor}.",
            err=True,
        )
        raise typer.Exit(1) from None
    except RemoteRunUnavailable as exc:
        typer.echo(str(exc) or REMOTE_RUN_UNAVAILABLE_MESSAGE, err=True)
        raise typer.Exit(2) from None
    except RunClientError as exc:
        if str(exc) == PORTAL_HTTPS_ERROR:
            typer.echo(PORTAL_HTTPS_ERROR, err=True)
            raise typer.Exit(2) from None
        typer.echo(f"Atlas run logs request failed. Resume with --since {last_cursor}.", err=True)
        raise typer.Exit(1) from None
    finally:
        close = getattr(iterator, "close", None)
        if callable(close):
            close()
