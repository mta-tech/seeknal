"""Synthetic contract and CLI controls for detached Atlas submission."""

from __future__ import annotations

import json

import httpx
import pytest
import seeknal
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_runs import (
    AtlasRunsClient,
    RunCheckDenied,
    RunSubmitOutcomeUnknown,
)
from seeknal.remote.dry_run import run_remote_detached


TOKEN = "synthetic-submit-token"
RUN_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
GRANT_JTI = "123e4567-e89b-42d3-a456-426614174000"
runner = CliRunner()


@pytest.fixture(autouse=True)
def _enable_experimental_remote_run(monkeypatch):
    monkeypatch.setenv("SEEKNAL_EXPERIMENTAL_REMOTE_RUN", "1")


def _descriptor(env: str = "dev") -> dict:
    return {
        "project": "orders",
        "env": env,
        "warehouse": "lakekeeper",
        "namespace_map": {"analytics": "analytics"},
        "connections": [],
        "params_allowed": [],
        "compiler_versions": [seeknal.__version__],
    }


def _project(tmp_path):
    project = tmp_path / "orders"
    source = project / "seeknal" / "sources" / "raw.yml"
    source.parent.mkdir(parents=True)
    (project / "seeknal_project.yml").write_text("name: orders\n", encoding="utf-8")
    source.write_text(
        "kind: source\nname: raw\nsource: iceberg\ntable: analytics.raw\n",
        encoding="utf-8",
    )
    return project


def _client(handler) -> AtlasRunsClient:
    return AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.internal",
            token=TOKEN,
            timeout_seconds=1.0,
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        token_refresher=lambda: "different-saved-login-token",
        allow_refresh=True,
    )


def _run(project, client):
    return run_remote_detached(
        project_dir=project,
        env="dev",
        run_date="2026-11-22",
        params={},
        start=None,
        end=None,
        backfill=False,
        restate=False,
        continue_on_error=False,
        retry=0,
        parallel=False,
        max_workers=1,
        max_run_minutes=60,
        client_factory=lambda: client,
    )


def _submit_ack(body: dict, **overrides) -> dict:
    value = {
        "run_id": RUN_ID,
        "grant_jti": GRANT_JTI,
        "plan_sha256": body["plan_sha256"],
        "bundle_sha256": body["bundle_sha256"],
        "events_url": f"/api/runtime/v1/runs/{RUN_ID}/events",
    }
    value.update(overrides)
    return value


def test_detached_orders_descriptor_bundle_submit_once_and_returns_only_public_fields(tmp_path) -> None:
    project = _project(tmp_path)
    calls: list[tuple[str, str]] = []
    submit_body: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        assert request.headers["Authorization"] == f"Bearer {TOKEN}"
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders",
                "files": 2,
                "size": 10240,
            })
        assert request.url.path == "/api/runtime/v1/runs:submit"
        assert request.method == "POST"
        submit_body.update(json.loads(request.content))
        assert set(submit_body) == {
            "project", "env", "bundle_sha256", "release", "run_options",
            "plan", "plan_sha256", "max_run_minutes", "client",
        }
        assert submit_body["project"] == "orders"
        assert submit_body["env"] == "dev"
        assert submit_body["max_run_minutes"] == 60
        return httpx.Response(202, json=_submit_ack(submit_body))

    result = _run(project, _client(handler))
    assert result.run_id == RUN_ID
    assert result.plan_sha256 == submit_body["plan_sha256"]
    assert result.bundle_sha256 == submit_body["bundle_sha256"]
    assert not hasattr(result, "grant_jti")
    assert not hasattr(result, "events_url")
    assert calls == [
        ("GET", "/api/runtime/v1/projects/orders/envs/dev"),
        ("POST", "/api/runtime/v1/bundles"),
        ("POST", "/api/runtime/v1/runs:submit"),
    ]
    assert all(path not in (
        "/api/runtime/v1/runs:check", "/api/runtime/v1/controller/start",
    ) for _, path in calls)


def test_real_cli_detach_uses_submit_and_hides_private_fields(tmp_path, monkeypatch) -> None:
    project = _project(tmp_path)
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(200, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        body = json.loads(request.content)
        return httpx.Response(202, json=_submit_ack(body))

    monkeypatch.chdir(project)
    monkeypatch.setattr(
        "seeknal.remote.dry_run.create_runs_client_from_env",
        lambda: _client(handler),
    )
    result = runner.invoke(app, ["run", "--remote", "--detach"])
    assert result.exit_code == 0, result.output
    assert f"run_id: {RUN_ID}" in result.output
    assert GRANT_JTI not in result.output
    assert "events" not in result.output.lower()
    assert TOKEN not in result.output
    assert paths == [
        "/api/runtime/v1/projects/orders/envs/dev",
        "/api/runtime/v1/bundles",
        "/api/runtime/v1/runs:submit",
    ]


@pytest.mark.parametrize("status", [200, 201, 302, 401, 408, 409, 429, 500, 503])
def test_ambiguous_submit_status_is_never_retried(tmp_path, status: int) -> None:
    project = _project(tmp_path)
    submit_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submit_calls
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        submit_calls += 1
        return httpx.Response(status, json={"error": "unknown", "token": TOKEN})

    with pytest.raises(RunSubmitOutcomeUnknown):
        _run(project, _client(handler))
    assert submit_calls == 1


def test_submit_401_never_refreshes_into_another_identity(tmp_path) -> None:
    project = _project(tmp_path)
    submit_calls = 0
    refresh_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submit_calls
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        submit_calls += 1
        return httpx.Response(401, json={"error": "unauthorized"})

    def refresher() -> str:
        nonlocal refresh_calls
        refresh_calls += 1
        return "other-user-token"

    client = AtlasRunsClient(
        AtlasContractConfig(base_url="https://portal.internal", token=TOKEN),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        token_refresher=refresher,
        allow_refresh=True,
    )
    with pytest.raises(RunSubmitOutcomeUnknown):
        _run(project, client)
    assert submit_calls == 1
    assert refresh_calls == 0


def test_submit_transport_failure_is_unknown_and_never_retried(tmp_path) -> None:
    project = _project(tmp_path)
    submit_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submit_calls
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        submit_calls += 1
        raise httpx.ReadError(
            f"ambiguous {request.url} bearer={TOKEN}", request=request,
        )

    with pytest.raises(RunSubmitOutcomeUnknown) as caught:
        _run(project, _client(handler))
    assert submit_calls == 1
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


@pytest.mark.parametrize(
    "mutation",
    [
        {"run_id": "not-a-ulid"},
        {"grant_jti": "not-a-uuid"},
        {"plan_sha256": "0" * 64},
        {"bundle_sha256": "0" * 64},
        {"events_url": "/api/runtime/v1/runs/other/events"},
        {"private": "unexpected"},
    ],
)
def test_malformed_or_mismatched_202_ack_is_unknown(tmp_path, mutation: dict) -> None:
    project = _project(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        body = json.loads(request.content)
        return httpx.Response(202, json={**_submit_ack(body), **mutation})

    with pytest.raises(RunSubmitOutcomeUnknown):
        _run(project, _client(handler))


def test_missing_ack_field_is_unknown(tmp_path) -> None:
    project = _project(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        body = json.loads(request.content)
        ack = _submit_ack(body)
        del ack["grant_jti"]
        return httpx.Response(202, json=ack)

    with pytest.raises(RunSubmitOutcomeUnknown):
        _run(project, _client(handler))


def test_submit_definitive_typed_denial_is_not_unknown_or_reflected(tmp_path) -> None:
    project = _project(tmp_path)
    submit_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal submit_calls
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(200, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        submit_calls += 1
        return httpx.Response(403, json={
            "error": "run_not_authorized",
            "denied": [{
                "table": f"private.{TOKEN}", "action": "read", "reason": "can_select",
            }],
        })

    with pytest.raises(RunCheckDenied) as caught:
        _run(project, _client(handler))
    assert submit_calls == 1
    assert caught.value.denials[0].resource_type == "table"
    assert TOKEN not in str(caught.value)


def test_cli_typed_submit_denial_is_bounded_and_hides_resource(tmp_path, monkeypatch) -> None:
    project = _project(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(200, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        return httpx.Response(403, json={
            "error": "run_not_authorized",
            "denied": [{
                "connection": f"secret-{TOKEN}", "action": "use", "reason": "can_use",
            }],
        })

    monkeypatch.chdir(project)
    monkeypatch.setattr(
        "seeknal.remote.dry_run.create_runs_client_from_env",
        lambda: _client(handler),
    )
    result = runner.invoke(app, ["run", "--remote", "--detach"])
    assert result.exit_code == 3
    assert "connection: use (can_use)" in result.output
    assert TOKEN not in result.output
    assert "secret-" not in result.output
    assert GRANT_JTI not in result.output


def test_follow_and_conflicting_modes_fail_before_scanner_or_transport(tmp_path, monkeypatch) -> None:
    project = _project(tmp_path)
    calls = 0

    def must_not_run(*args, **kwargs):
        nonlocal calls
        calls += 1
        raise AssertionError("preflight must not start")

    monkeypatch.chdir(project)
    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_detached", must_not_run)
    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", must_not_run)
    follow = runner.invoke(app, ["run", "--remote"])
    conflict = runner.invoke(app, ["run", "--remote", "--detach", "--dry-run"])
    local_detach = runner.invoke(app, ["run", "--detach"])
    assert follow.exit_code == 2
    assert conflict.exit_code == 2
    assert local_detach.exit_code == 2
    assert calls == 0


def test_cli_unknown_outcome_is_safe_and_never_echoes_private_fields(tmp_path, monkeypatch) -> None:
    project = _project(tmp_path)

    def unknown(*args, **kwargs):
        raise RunSubmitOutcomeUnknown()

    monkeypatch.chdir(project)
    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_detached", unknown)
    result = runner.invoke(app, ["run", "--remote", "--detach"])
    assert result.exit_code == 1
    assert "outcome is unknown" in result.output.lower()
    assert "do not retry" in result.output.lower()
    assert TOKEN not in result.output
    assert GRANT_JTI not in result.output


@pytest.mark.parametrize(
    "bad_result",
    [
        {"run_id": "not-a-run", "bundle_sha256": "a" * 64, "plan_sha256": "b" * 64},
        {"run_id": RUN_ID, "bundle_sha256": "secret", "plan_sha256": "b" * 64},
        {"run_id": RUN_ID, "bundle_sha256": "a" * 64},
    ],
)
def test_cli_malformed_submit_result_is_unknown_not_retriable(
    tmp_path, monkeypatch, bad_result,
) -> None:
    from types import SimpleNamespace

    project = _project(tmp_path)
    monkeypatch.chdir(project)
    monkeypatch.setattr(
        "seeknal.remote.dry_run.run_remote_detached",
        lambda **kwargs: SimpleNamespace(**bad_result),
    )
    result = runner.invoke(app, ["run", "--remote", "--detach"])
    assert result.exit_code == 1
    assert "outcome is unknown" in result.output.lower()
    assert "do not retry" in result.output.lower()
    assert "secret" not in result.output.lower()
