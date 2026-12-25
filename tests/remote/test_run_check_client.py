"""Synthetic contract tests for the compiled Atlas ``runs:check`` preflight."""

# ruff: noqa: E402 -- timezone must be pinned before importing Seeknal.

from __future__ import annotations

import json
from pathlib import Path

import pendulum

pendulum.set_local_timezone(pendulum.timezone("UTC"))

import httpx
import pytest

import seeknal
from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_runs import AtlasRunsClient, RunClientError
from seeknal.remote._contracts.bundle import bundle_sha256
from seeknal.remote._contracts.errors import ContractError
from seeknal.remote._contracts.plan import plan_sha256
from seeknal.remote._contracts.release import parse_release
from seeknal.remote._contracts.run_options import run_options_sha256
from seeknal.remote.bundle import build_manifest_for
from seeknal.remote.compile import compile_run_plan
from seeknal.remote.options import build_compile_context, build_run_options
from seeknal.remote import run_check as run_check_module
from seeknal.remote.run_check import RunCheckRequest, build_run_check_request


TOKEN = "synthetic-bearer-token"


def _compiled_request(
    tmp_path: Path,
) -> tuple[RunCheckRequest, Path, dict, dict, dict, dict]:
    project = tmp_path / "project"
    project.mkdir()
    (project / "seeknal_project.yml").write_text(
        "name: test-project\n", encoding="utf-8",
    )
    source = project / "seeknal" / "sources" / "raw.yml"
    transform = project / "seeknal" / "transforms" / "modeled.yml"
    source.parent.mkdir(parents=True)
    transform.parent.mkdir(parents=True)
    source.write_text(
        "kind: source\nname: raw\nsource: iceberg\ntable: analytics.raw\n",
        encoding="utf-8",
    )
    transform.write_text(
        """kind: transform
name: modeled
inputs:
  - ref: source.raw
materializations:
  - type: iceberg
    table: lakekeeper.analytics.modeled
""",
        encoding="utf-8",
    )
    descriptor = {
        "project": "test-project",
        "env": "prod",
        "warehouse": "lakekeeper",
        "namespace_map": {"analytics": "analytics"},
        "connections": [],
        "params_allowed": [],
        "runner": {
            "compiler_versions": {
                seeknal.__version__: "registry.test/seeknal@sha256:" + "a" * 64,
            },
        },
    }
    context = build_compile_context(descriptor, "2026-11-22", {})
    options = build_run_options(compile_context=context)
    plan = compile_run_plan(project, options)
    manifest = build_manifest_for(project)
    request = build_run_check_request(
        bundle_dir=project,
        bundle_manifest=manifest,
        env_descriptor=descriptor,
        run_options=options,
        plan=plan,
        max_run_minutes=60,
        seeknal_version=seeknal.__version__,
        git={"sha": "b" * 40, "dirty": False, "branch": "test"},
    )
    return request, project, manifest, descriptor, options, plan


def _client(handler, *, allow_refresh: bool = False, refresher=None) -> AtlasRunsClient:
    return AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.internal",
            token=TOKEN,
            timeout_seconds=1.0,
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        allow_refresh=allow_refresh,
        token_refresher=refresher,
    )


def _ack(request: RunCheckRequest, **overrides):
    value = {
        "plan_sha256": request.plan_sha256,
        "bundle_sha256": request.bundle_sha256,
        "run_options_sha256": request.run_options_sha256,
        "denied": [],
    }
    value.update(overrides)
    return value


def test_builder_uses_real_compiler_and_contract_digest_semantics(tmp_path: Path) -> None:
    request, _project, manifest, descriptor, options, plan = _compiled_request(tmp_path)
    body = request.body()

    assert body["project"] == descriptor["project"]
    assert body["env"] == descriptor["env"]
    assert body["bundle_sha256"] == request.bundle_sha256 == bundle_sha256(manifest)
    assert body["plan_sha256"] == request.plan_sha256 == plan_sha256(plan)
    assert request.run_options_sha256 == run_options_sha256(options)
    assert parse_release(body["release"]) == (
        "adhoc", request.bundle_sha256, request.run_options_sha256,
    )
    assert body["run_options"] == options
    assert body["plan"] == plan
    assert body["max_run_minutes"] == 60
    assert body["client"] == {
        "seeknal_version": seeknal.__version__,
        "git": {"sha": "b" * 40, "dirty": False, "branch": "test"},
    }


def test_request_is_frozen_and_snapshots_all_compiled_inputs(tmp_path: Path) -> None:
    request, _project, manifest, descriptor, options, plan = _compiled_request(tmp_path)
    original = request.body()
    manifest["project"] = "changed"
    descriptor["env"] = "changed"
    options["retry"] = 10
    plan["nodes"][0]["id"] = "changed"
    first = request.body()
    first["plan"]["nodes"][0]["id"] = "changed-again"
    assert request.body() == original
    with pytest.raises((AttributeError, TypeError)):
        request.plan_sha256 = "0" * 64  # type: ignore[misc]


def test_builder_uses_server_utf16_limits_for_client_fields(tmp_path: Path) -> None:
    _request, project, manifest, descriptor, options, plan = _compiled_request(tmp_path)
    accepted = build_run_check_request(
        bundle_dir=project,
        bundle_manifest=manifest,
        env_descriptor=descriptor,
        run_options=options,
        plan=plan,
        max_run_minutes=60,
        seeknal_version="😀" * 32,
        git={"branch": "😀" * 127 + "a"},
    )
    assert accepted.body()["client"]["seeknal_version"] == "😀" * 32
    with pytest.raises(ContractError, match="run_check_client"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=manifest, env_descriptor=descriptor,
            run_options=options, plan=plan, max_run_minutes=60,
            seeknal_version="😀" * 33,
        )
    with pytest.raises(ContractError, match="run_check_client"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=manifest, env_descriptor=descriptor,
            run_options=options, plan=plan, max_run_minutes=60,
            git={"branch": "😀" * 128},
        )


def test_builder_rejects_supplied_manifest_not_matching_bundle_dir(tmp_path: Path) -> None:
    _request, project, manifest, descriptor, options, plan = _compiled_request(tmp_path)
    wrong_manifest = json.loads(json.dumps(manifest))
    wrong_manifest["files"][0]["sha256"] = "0" * 64
    with pytest.raises(ContractError, match="bundle_manifest_mismatch"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=wrong_manifest,
            env_descriptor=descriptor,
            run_options=options,
            plan=plan,
            max_run_minutes=60,
        )


def test_builder_rejects_valid_plan_from_different_source_snapshot(tmp_path: Path) -> None:
    _request, project, _manifest, descriptor, options, stale_plan = _compiled_request(tmp_path)
    transform = project / "seeknal" / "transforms" / "modeled.yml"
    transform.write_text(
        transform.read_text(encoding="utf-8").replace(
            "lakekeeper.analytics.modeled", "lakekeeper.analytics.changed",
        ),
        encoding="utf-8",
    )
    current_manifest = build_manifest_for(project)
    with pytest.raises(ContractError, match="compiled_plan_mismatch"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=current_manifest,
            env_descriptor=descriptor,
            run_options=options,
            plan=stale_plan,
            max_run_minutes=60,
        )


def test_builder_detects_bundle_change_after_compile(tmp_path: Path, monkeypatch) -> None:
    _request, project, manifest, descriptor, options, plan = _compiled_request(tmp_path)
    real_compile = run_check_module.compile_run_plan

    def compile_then_change(snapshot_dir, compiled_options):
        compiled = real_compile(snapshot_dir, compiled_options)
        transform = project / "seeknal" / "transforms" / "modeled.yml"
        transform.write_text(
            transform.read_text(encoding="utf-8") + "# changed after compile\n",
            encoding="utf-8",
        )
        return compiled

    monkeypatch.setattr(run_check_module, "compile_run_plan", compile_then_change)
    with pytest.raises(ContractError, match="bundle_changed_during_compile"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=manifest,
            env_descriptor=descriptor,
            run_options=options,
            plan=plan,
            max_run_minutes=60,
        )


def test_builder_compiles_only_manifest_files_not_ignored_root_nodes(
    tmp_path: Path, monkeypatch,
) -> None:
    _request, project, _manifest, descriptor, options, _plan = _compiled_request(tmp_path)
    ignored = project / "seeknal" / "transforms" / "ignored.yml"
    ignored.write_text(
        """kind: transform
name: ignored
inputs:
  - ref: source.raw
materializations:
  - type: iceberg
    table: lakekeeper.analytics.ignored
""",
        encoding="utf-8",
    )
    (project / ".seeknalignore").write_text(
        "seeknal/transforms/ignored.yml\n", encoding="utf-8",
    )
    supplied_plan = compile_run_plan(project, options)
    manifest = build_manifest_for(project)
    assert all(entry["path"] != "seeknal/transforms/ignored.yml" for entry in manifest["files"])
    real_compile = run_check_module.compile_run_plan
    snapshot_checks: list[bool] = []

    def observe_snapshot(snapshot_dir, compiled_options):
        snapshot_checks.append(
            not (Path(snapshot_dir) / "seeknal" / "transforms" / "ignored.yml").exists(),
        )
        return real_compile(snapshot_dir, compiled_options)

    monkeypatch.setattr(run_check_module, "compile_run_plan", observe_snapshot)
    with pytest.raises(ContractError, match="compiled_plan_mismatch"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=manifest,
            env_descriptor=descriptor,
            run_options=options,
            plan=supplied_plan,
            max_run_minutes=60,
        )
    assert snapshot_checks == [True]


@pytest.mark.parametrize("symlink_parent", [False, True])
def test_builder_rejects_symlinked_manifest_file_or_parent(
    tmp_path: Path, symlink_parent: bool,
) -> None:
    _request, project, manifest, descriptor, options, plan = _compiled_request(tmp_path)
    source = project / "seeknal" / "sources" / "raw.yml"
    if symlink_parent:
        sources = source.parent
        external_dir = tmp_path / "external-sources"
        sources.rename(external_dir)
        sources.symlink_to(external_dir, target_is_directory=True)
    else:
        external = tmp_path / "external-raw.yml"
        external.write_bytes(source.read_bytes())
        source.unlink()
        source.symlink_to(external)
    with pytest.raises(ContractError, match="bundle_snapshot_invalid"):
        build_run_check_request(
            bundle_dir=project,
            bundle_manifest=manifest,
            env_descriptor=descriptor,
            run_options=options,
            plan=plan,
            max_run_minutes=60,
        )


def test_check_uses_exact_route_body_and_bearer_without_submit_or_upload(tmp_path: Path) -> None:
    request, *_ = _compiled_request(tmp_path)
    calls: list[tuple[str, str, dict, str | None]] = []

    def handler(http_request: httpx.Request) -> httpx.Response:
        calls.append((
            http_request.method,
            http_request.url.path,
            json.loads(http_request.content),
            http_request.headers.get("authorization"),
        ))
        assert http_request.url.path != "/api/runtime/v1/runs:submit"
        assert "bundle" not in http_request.url.path
        return httpx.Response(200, json=_ack(request))

    result = _client(handler).check(request)
    assert result == _ack(request)
    assert calls == [(
        "POST", "/api/runtime/v1/runs:check", request.body(), f"Bearer {TOKEN}",
    )]


@pytest.mark.parametrize(
    "response",
    [
        lambda request: _ack(request, plan_sha256="0" * 64),
        lambda request: _ack(request, bundle_sha256="0" * 64),
        lambda request: _ack(request, run_options_sha256="0" * 64),
        lambda request: {"bundle_sha256": request.bundle_sha256},
        lambda request: _ack(request, denied=[{"resource": "table:x"}]),
        lambda request: _ack(request, denied=False),
    ],
)
def test_check_rejects_mismatched_missing_or_denied_ack(tmp_path: Path, response) -> None:
    request, *_ = _compiled_request(tmp_path)

    def handler(_http_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=response(request))

    with pytest.raises(RunClientError, match="invalid or denied run check response"):
        _client(handler).check(request)


@pytest.mark.parametrize("status", [400, 403, 409, 503])
def test_check_never_treats_server_errors_or_denials_as_approval(
    tmp_path: Path, status: int,
) -> None:
    request, *_ = _compiled_request(tmp_path)
    calls = 0

    def handler(_http_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, json={"error": "run_not_authorized", "secret": TOKEN})

    with pytest.raises(RunClientError) as caught:
        _client(handler).check(request)
    assert calls == 1
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


def test_check_transport_failure_is_safe_and_not_retried(tmp_path: Path) -> None:
    request, *_ = _compiled_request(tmp_path)
    calls = 0

    def handler(http_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError(
            f"failed {http_request.url} bearer={TOKEN}", request=http_request,
        )

    with pytest.raises(RunClientError) as caught:
        _client(handler).check(request)
    assert calls == 1
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


def test_check_preserves_explicit_token_identity_and_managed_refresh_semantics(
    tmp_path: Path,
) -> None:
    request, *_ = _compiled_request(tmp_path)
    explicit_calls = 0
    explicit_refreshes = 0

    def unauthorized(_http_request: httpx.Request) -> httpx.Response:
        nonlocal explicit_calls
        explicit_calls += 1
        return httpx.Response(401, json={"error": "unauthorized"})

    def explicit_refresher() -> str:
        nonlocal explicit_refreshes
        explicit_refreshes += 1
        return "different-saved-login-token"

    with pytest.raises(RunClientError, match="authentication expired"):
        _client(unauthorized, refresher=explicit_refresher).check(request)
    assert explicit_calls == 1
    assert explicit_refreshes == 0

    managed_calls: list[str | None] = []
    managed_refreshes = 0

    def managed(http_request: httpx.Request) -> httpx.Response:
        managed_calls.append(http_request.headers.get("authorization"))
        if len(managed_calls) == 1:
            return httpx.Response(401, json={"error": "unauthorized"})
        return httpx.Response(200, json=_ack(request))

    def managed_refresher() -> str:
        nonlocal managed_refreshes
        managed_refreshes += 1
        return "managed-refreshed-token"

    result = _client(managed, allow_refresh=True, refresher=managed_refresher).check(request)
    assert result == _ack(request)
    assert managed_refreshes == 1
    assert managed_calls == [f"Bearer {TOKEN}", "Bearer managed-refreshed-token"]


def test_check_revalidates_request_snapshot_before_transport(tmp_path: Path) -> None:
    request, *_ = _compiled_request(tmp_path)
    object.__setattr__(request, "plan_sha256", "0" * 64)
    calls = 0

    def handler(_http_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={})

    with pytest.raises(RunClientError, match="Invalid run check request"):
        _client(handler).check(request)
    assert calls == 0
