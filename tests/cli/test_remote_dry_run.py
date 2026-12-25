"""Synthetic transport and CLI controls for remote dry-run."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx
import pytest
import seeknal
from typer.testing import CliRunner

from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_runs import (
    AtlasRunsClient,
    RunCheckDenied,
    RunClientError,
)
from seeknal.remote._contracts.bundle import build_manifest, bundle_sha256
from seeknal.remote.bundle import BundleError, build_manifest_for
from seeknal.remote.dry_run import RemoteDryRunError, RemoteDryRunResult, run_remote_dry_run
from seeknal.cli.main import app


runner = CliRunner()


TOKEN = "synthetic-dry-run-token"


@pytest.fixture(autouse=True)
def _enable_experimental_remote_run(monkeypatch):
    monkeypatch.setenv("SEEKNAL_EXPERIMENTAL_REMOTE_RUN", "1")


def _descriptor() -> dict:
    return {
        "project": "orders",
        "env": "dev",
        "warehouse": "lakekeeper",
        "namespace_map": {"analytics": "analytics"},
        "connections": [],
        "params_allowed": [],
        "compiler_versions": [seeknal.__version__],
    }


def _manifest() -> dict:
    content = b"kind: transform\nname: modeled\n"
    return build_manifest("orders", [{
        "path": "seeknal/transforms/modeled.yml",
        "sha256": hashlib.sha256(content).hexdigest(),
        "size": len(content),
        "mode": "0644",
    }])


def _client(handler) -> AtlasRunsClient:
    return AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.internal",
            token=TOKEN,
            timeout_seconds=1.0,
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )


def _project(tmp_path, *, secret: bool = False):
    project = tmp_path / "orders"
    source = project / "seeknal" / "sources" / "raw.yml"
    source.parent.mkdir(parents=True)
    (project / "seeknal_project.yml").write_text("name: orders\n", encoding="utf-8")
    suffix = "password: exposed-value\n" if secret else ""
    source.write_text(
        "kind: source\nname: raw\nsource: iceberg\ntable: analytics.raw\n" + suffix,
        encoding="utf-8",
    )
    return project


def _run_remote(project, client):
    return run_remote_dry_run(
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


def test_descriptor_and_bundle_transport_use_exact_contract_in_order() -> None:
    manifest = _manifest()
    expected_sha = bundle_sha256(manifest)
    archive = b"\x1f\x8bsynthetic-bounded-fixture"
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        assert request.headers["Authorization"] == f"Bearer {TOKEN}"
        if request.method == "GET":
            assert request.url.path == "/api/runtime/v1/projects/orders/envs/dev"
            return httpx.Response(200, json=_descriptor())
        assert request.method == "POST"
        assert request.url.path == "/api/runtime/v1/bundles"
        assert request.headers["X-Bundle-Sha256"] == expected_sha
        assert request.content == archive
        return httpx.Response(201, json={
            "bundle_sha256": expected_sha,
            "project": "orders",
            "files": 1,
            "size": 10240,
        })

    client = _client(handler)
    descriptor = client.get_env_descriptor("orders", "dev")
    assert descriptor == _descriptor()
    assert "runner" not in descriptor
    assert descriptor["compiler_versions"] == [seeknal.__version__]
    ack = client.upload_bundle(archive, manifest)
    assert ack == {
        "bundle_sha256": expected_sha,
        "project": "orders",
        "files": 1,
        "size": 10240,
    }
    assert calls == [
        ("GET", "/api/runtime/v1/projects/orders/envs/dev"),
        ("POST", "/api/runtime/v1/bundles"),
    ]


@pytest.mark.parametrize(
    "response",
    [
        {"bundle_sha256": "0" * 64, "project": "orders", "files": 1, "size": 1},
        {"bundle_sha256": "1" * 64, "project": "other", "files": 1, "size": 1},
        {"bundle_sha256": "1" * 64, "project": "orders", "files": 2, "size": 1},
        {"bundle_sha256": "1" * 64, "project": "orders", "files": True, "size": 1},
        {"bundle_sha256": "1" * 64, "project": "orders", "files": 1},
        {"bundle_sha256": "1" * 64, "project": "orders", "files": 1, "size": -1},
    ],
)
def test_bundle_upload_rejects_malformed_or_mismatched_ack(response: dict) -> None:
    manifest = _manifest()
    response = dict(response)
    if response.get("bundle_sha256") == "1" * 64:
        response["bundle_sha256"] = bundle_sha256(manifest)

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=response)

    with pytest.raises(RunClientError, match="invalid bundle acknowledgment"):
        _client(handler).upload_bundle(b"bundle", manifest)


@pytest.mark.parametrize(
    "response",
    [
        {},
        {**_descriptor(), "runner": {"compiler_versions": {seeknal.__version__: "secret-image"}}},
        {**_descriptor(), "project": "other"},
        {**_descriptor(), "compiler_versions": [seeknal.__version__, seeknal.__version__]},
        {
            **_descriptor(),
            "connections": [
                {"name": "warehouse", "type": "postgres"},
                {"name": "warehouse", "type": "mysql"},
            ],
        },
    ],
)
def test_descriptor_rejects_malformed_wrong_or_unsupported_projection(response: dict) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=response)

    with pytest.raises(RunClientError, match="invalid environment descriptor"):
        _client(handler).get_env_descriptor("orders", "dev")


@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 503])
def test_descriptor_and_bundle_errors_never_become_approval(status: int) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, json={
            "error": "denied",
            "detail": f"{TOKEN} https://portal.internal",
        })

    client = _client(handler)
    with pytest.raises(RunClientError) as caught:
        client.get_env_descriptor("orders", "dev")
    assert calls == 1
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


def test_bundle_transport_failure_is_not_retried_or_exposed() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError(
            f"failed {request.url} bearer={TOKEN}", request=request,
        )

    with pytest.raises(RunClientError) as caught:
        _client(handler).upload_bundle(b"bounded", _manifest())
    assert calls == 1
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


def test_remote_dry_run_orders_descriptor_bundle_check_and_never_submits(tmp_path) -> None:
    project = _project(tmp_path)
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        assert request.headers["Authorization"] == f"Bearer {TOKEN}"
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            digest = request.headers["X-Bundle-Sha256"]
            assert request.content.startswith(b"\x1f\x8b")
            return httpx.Response(201, json={
                "bundle_sha256": digest,
                "project": "orders",
                "files": 2,
                "size": 20 * 1024 * 1024 + 1,
            })
        assert request.url.path == "/api/runtime/v1/runs:check"
        body = json.loads(request.content)
        return httpx.Response(200, json={
            "plan_sha256": body["plan_sha256"],
            "bundle_sha256": body["bundle_sha256"],
            "run_options_sha256": body["release"].rsplit(":", 1)[1],
            "denied": [],
        })

    result = _run_remote(project, _client(handler))
    assert len(result.bundle_sha256) == 64
    assert len(result.plan_sha256) == 64
    assert len(result.run_options_sha256) == 64
    assert result.denied == ()
    assert calls == [
        ("GET", "/api/runtime/v1/projects/orders/envs/dev"),
        ("POST", "/api/runtime/v1/bundles"),
        ("POST", "/api/runtime/v1/runs:check"),
    ]
    assert all(path not in ("/api/runtime/v1/runs:submit", "/api/runtime/v1/controller/start") for _, path in calls)


def test_real_cli_path_orders_descriptor_bundle_check_with_synthetic_transport(
    tmp_path, monkeypatch,
) -> None:
    project = _project(tmp_path)
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.url.path.endswith("/envs/dev"):
            return httpx.Response(200, json=_descriptor())
        if request.url.path == "/api/runtime/v1/bundles":
            return httpx.Response(201, json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders", "files": 2, "size": 10240,
            })
        assert request.url.path == "/api/runtime/v1/runs:check"
        body = json.loads(request.content)
        options = body["run_options"]
        assert options["compile_context"]["run_date"] == "2026-11-22"
        assert options["start"] == "2026-11-01"
        assert options["end"] == "2026-11-22"
        assert options["backfill"] is True
        assert options["continue_on_error"] is True
        assert options["retry"] == 2
        assert options["parallel"] is True
        assert options["max_workers"] == 3
        assert body["max_run_minutes"] == 90
        return httpx.Response(200, json={
            "plan_sha256": body["plan_sha256"],
            "bundle_sha256": body["bundle_sha256"],
            "run_options_sha256": body["release"].rsplit(":", 1)[1],
            "denied": [],
        })

    monkeypatch.chdir(project)
    monkeypatch.setattr(
        "seeknal.remote.dry_run.create_runs_client_from_env",
        lambda: _client(handler),
    )
    result = runner.invoke(app, [
        "run", "--remote", "--dry-run", "--env", "dev",
        "--date", "2026-11-22", "--start", "2026-11-01", "--end", "2026-11-22",
        "--backfill", "--continue-on-error", "--retry", "2", "--parallel",
        "--max-workers", "3", "--max-minutes", "90",
    ])
    assert result.exit_code == 0, result.output
    assert calls == [
        ("GET", "/api/runtime/v1/projects/orders/envs/dev"),
        ("POST", "/api/runtime/v1/bundles"),
        ("POST", "/api/runtime/v1/runs:check"),
    ]
    assert "denied: []" in result.output


def test_content_scanner_denies_before_credentials_or_transport(tmp_path) -> None:
    project = _project(tmp_path, secret=True)
    client_factory_calls = 0

    def client_factory():
        nonlocal client_factory_calls
        client_factory_calls += 1
        raise AssertionError("client must not be created before scan")

    with pytest.raises(BundleError, match="secret_detected"):
        run_remote_dry_run(
            project_dir=project,
            env="dev",
            run_date=None,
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
            client_factory=client_factory,
        )
    assert client_factory_calls == 0


def test_missing_client_factory_has_typed_error_and_cli_safe_exit(tmp_path, monkeypatch) -> None:
    project = _project(tmp_path)
    with pytest.raises(RemoteDryRunError, match="atlas_portal_not_configured"):
        run_remote_dry_run(
            project_dir=project, env="dev", run_date=None, params={},
            start=None, end=None, backfill=False, restate=False,
            continue_on_error=False, retry=0, parallel=False, max_workers=1,
            max_run_minutes=60, client_factory=lambda: None,
        )

    monkeypatch.chdir(project)
    monkeypatch.setattr("seeknal.remote.dry_run.create_runs_client_from_env", lambda: None)
    result = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert result.exit_code == 2
    assert "not configured" in result.output.lower()
    assert TOKEN not in result.output
    assert "traceback" not in result.output.lower()


def test_oversize_bundle_stops_before_upload_or_check_and_cli_is_safe(
    tmp_path, monkeypatch,
) -> None:
    project = _project(tmp_path)
    calls: list[str] = []

    class FakeClient:
        def get_env_descriptor(self, project_name, env):
            calls.append("descriptor")
            return _descriptor()

        def upload_bundle(self, archive, manifest):
            calls.append("upload")
            raise AssertionError

        def check(self, request):
            calls.append("check")
            raise AssertionError

    def oversize_bundle(root, out_path):
        manifest = build_manifest_for(root)
        with open(out_path, "wb") as bundle_file:
            bundle_file.truncate(20 * 1024 * 1024 + 1)
        return {
            "bundle_sha256": bundle_sha256(manifest),
            "manifest": manifest,
            "path": str(out_path),
            "size": 20 * 1024 * 1024 + 1,
        }

    monkeypatch.setattr("seeknal.remote.dry_run.write_bundle", oversize_bundle)
    monkeypatch.setattr("seeknal.remote.dry_run.create_runs_client_from_env", lambda: FakeClient())
    monkeypatch.chdir(project)
    result = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert result.exit_code == 1
    assert calls == ["descriptor"]
    assert TOKEN not in result.output
    assert "traceback" not in result.output.lower()


def test_unsupported_compiler_stops_after_descriptor_before_bundle_upload(tmp_path) -> None:
    project = _project(tmp_path)
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        descriptor = _descriptor()
        descriptor["compiler_versions"] = ["0.0.1"]
        return httpx.Response(200, json=descriptor)

    from seeknal.remote.compile import CompileError

    with pytest.raises(CompileError, match="compiler_version_unsupported"):
        _run_remote(project, _client(handler))
    assert calls == ["/api/runtime/v1/projects/orders/envs/dev"]


def test_remote_dry_run_surfaces_bounded_typed_check_denial(tmp_path) -> None:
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
                "table": f"private.{TOKEN}",
                "action": "read",
                "reason": "can_select",
            }],
        })

    with pytest.raises(RunCheckDenied) as caught:
        _run_remote(project, _client(handler))
    assert len(caught.value.denials) == 1
    assert caught.value.denials[0].resource_type == "table"
    assert caught.value.denials[0].action == "read"
    assert caught.value.denials[0].reason == "can_select"
    assert TOKEN not in str(caught.value)


def test_malformed_denial_is_generic_and_never_reflected(tmp_path) -> None:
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
            "denied": [{"resource": f"{TOKEN} https://portal.internal"}],
        })

    with pytest.raises(RunClientError) as caught:
        _run_remote(project, _client(handler))
    assert not isinstance(caught.value, RunCheckDenied)
    assert TOKEN not in str(caught.value)
    assert "portal.internal" not in str(caught.value)


def test_unhashable_malformed_denial_is_generic_and_never_crashes(tmp_path) -> None:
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
            "denied": [{"table": "private", "action": [], "reason": []}],
        })

    with pytest.raises(RunClientError) as caught:
        _run_remote(project, _client(handler))
    assert not isinstance(caught.value, RunCheckDenied)
    assert "denied" in str(caught.value).lower()


def test_orchestrator_revalidates_upload_ack_before_check(tmp_path) -> None:
    project = _project(tmp_path)

    class FakeClient:
        check_calls = 0

        def get_env_descriptor(self, project_name, env):
            return _descriptor()

        def upload_bundle(self, archive, manifest):
            return {"bundle_sha256": "0" * 64, "project": "orders", "files": 2, "size": 1}

        def check(self, request):
            self.check_calls += 1
            raise AssertionError("check must not run after invalid upload ack")

    client = FakeClient()
    with pytest.raises(RemoteDryRunError, match="invalid_bundle_upload_response"):
        _run_remote(project, client)
    assert client.check_calls == 0


@pytest.mark.parametrize("check_result", [
    {"bundle_sha256": "0" * 64, "plan_sha256": "b" * 64, "run_options_sha256": "c" * 64, "denied": []},
    {"bundle_sha256": "a" * 64, "plan_sha256": "b" * 64, "run_options_sha256": "c" * 64, "denied": [("table", "read", "can_select")]},
])
def test_orchestrator_revalidates_check_result_from_injected_client(tmp_path, check_result) -> None:
    project = _project(tmp_path)

    class FakeClient:
        def get_env_descriptor(self, project_name, env):
            return _descriptor()

        def upload_bundle(self, archive, manifest):
            return {
                "bundle_sha256": bundle_sha256(manifest),
                "project": manifest["project"],
                "files": len(manifest["files"]),
                "size": 10240,
            }

        def check(self, request):
            value = dict(check_result)
            if value["bundle_sha256"] == "a" * 64:
                value.update({
                    "bundle_sha256": request.bundle_sha256,
                    "plan_sha256": request.plan_sha256,
                    "run_options_sha256": request.run_options_sha256,
                })
            return value

    with pytest.raises(RemoteDryRunError, match="invalid_remote_dry_run_result"):
        _run_remote(project, FakeClient())


@pytest.mark.parametrize(
    "args",
    [
        ["--remote"],
        ["--remote", "--dry-run", "--nodes", "source.raw"],
        ["--remote", "--dry-run", "--types", "source"],
        ["--remote", "--dry-run", "--tags", "daily"],
        ["--remote", "--dry-run", "--exclude-tags", "slow"],
        ["--remote", "--dry-run", "--profile", "profiles.yml"],
        ["--remote", "--dry-run", "--materialize"],
        ["--remote", "--dry-run", "--no-materialize"],
        ["--remote", "--dry-run", "--show-plan"],
        ["--remote", "--dry-run", "--run-id", "custom"],
    ],
)
def test_remote_rejects_unmapped_or_submit_flags_before_preflight(monkeypatch, args) -> None:
    calls = 0

    def unexpected(**_kwargs):
        nonlocal calls
        calls += 1
        raise AssertionError("preflight must not start")

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", unexpected)
    result = runner.invoke(app, ["run", *args])
    assert result.exit_code != 0
    assert calls == 0


def test_local_dry_run_path_remains_the_existing_pipeline(monkeypatch) -> None:
    calls = []

    def local_pipeline(**kwargs):
        calls.append(kwargs)

    monkeypatch.setattr("seeknal.cli.main._run_yaml_pipeline", local_pipeline)
    result = runner.invoke(app, ["run", "--dry-run"])
    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert calls[0]["dry_run"] is True


def test_remote_only_max_minutes_is_rejected_for_local_run(monkeypatch) -> None:
    calls = 0

    def local_pipeline(**_kwargs):
        nonlocal calls
        calls += 1

    monkeypatch.setattr("seeknal.cli.main._run_yaml_pipeline", local_pipeline)
    result = runner.invoke(app, ["run", "--dry-run", "--max-minutes", "10"])
    assert result.exit_code != 0
    assert calls == 0


def test_remote_cli_maps_supported_flags_to_preflight(monkeypatch) -> None:
    calls = []

    def remote_pipeline(**kwargs):
        calls.append(kwargs)
        return RemoteDryRunResult("a" * 64, "b" * 64, "c" * 64)

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", remote_pipeline)
    result = runner.invoke(app, [
        "run", "--remote", "--dry-run", "--env", "prod",
        "--params", '{"region":"EU"}', "--date", "2026-11-22",
        "--start", "2026-11-01", "--end", "2026-11-22", "--backfill",
        "--restate", "--continue-on-error", "--retry", "2", "--parallel",
        "--max-workers", "3", "--max-minutes", "90",
    ])
    assert result.exit_code == 0, result.output
    assert calls == [{
        "project_dir": Path.cwd(),
        "env": "prod",
        "run_date": "2026-11-22",
        "params": {"region": "EU"},
        "start": "2026-11-01",
        "end": "2026-11-22",
        "backfill": True,
        "restate": True,
        "continue_on_error": True,
        "retry": 2,
        "parallel": True,
        "max_workers": 3,
        "max_run_minutes": 90,
    }]


@pytest.mark.parametrize(("extra_args", "expected_env"), [([], "dev"), (["--env", "prod"], "prod")])
def test_remote_cli_reports_only_safe_digests_and_env(monkeypatch, extra_args, expected_env) -> None:
    calls = []

    def remote_pipeline(**kwargs):
        calls.append(kwargs)
        return RemoteDryRunResult(
            bundle_sha256="a" * 64,
            plan_sha256="b" * 64,
            run_options_sha256="c" * 64,
        )

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", remote_pipeline)
    result = runner.invoke(app, ["run", "--remote", "--dry-run", *extra_args])
    assert result.exit_code == 0, result.output
    assert calls[0]["env"] == expected_env
    assert result.output == (
        f"bundle_sha256: {'a' * 64}\n"
        f"plan_sha256: {'b' * 64}\n"
        f"run_options_sha256: {'c' * 64}\n"
        "denied: []\n"
    )


def test_remote_cli_renders_bounded_denial_without_resource(monkeypatch) -> None:
    from seeknal.integrations.atlas_runs import CheckDenial

    def denied(**_kwargs):
        raise RunCheckDenied((CheckDenial("table", "read", "can_select"),))

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", denied)
    result = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert result.exit_code == 3
    assert "Atlas denied" in result.output
    assert "table: read (can_select)" in result.output
    assert TOKEN not in result.output


def test_remote_cli_does_not_echo_malformed_typed_denial(monkeypatch) -> None:
    from seeknal.integrations.atlas_runs import CheckDenial

    def denied(**_kwargs):
        raise RunCheckDenied((CheckDenial(TOKEN, "https://portal.internal", TOKEN),))

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", denied)
    result = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert result.exit_code == 3
    assert "Atlas denied" in result.output
    assert TOKEN not in result.output
    assert "portal.internal" not in result.output


def test_remote_cli_rejects_malformed_result_without_echo(monkeypatch) -> None:
    from types import SimpleNamespace

    def malformed(**_kwargs):
        return SimpleNamespace(
            bundle_sha256=f"{TOKEN}-https://portal.internal",
            plan_sha256="b" * 64,
            run_options_sha256="c" * 64,
            denied=(),
        )

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", malformed)
    result = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert result.exit_code != 0
    assert TOKEN not in result.output
    assert "portal.internal" not in result.output


@pytest.mark.parametrize("error_kind", ["bundle", "compile", "contract"])
def test_remote_cli_never_echoes_untrusted_exception_codes(monkeypatch, error_kind) -> None:
    from seeknal.remote._contracts.errors import ContractError
    from seeknal.remote.compile import CompileError

    secret = f"{TOKEN}-https://portal.internal"

    def fail(**_kwargs):
        if error_kind == "bundle":
            raise BundleError(secret)
        if error_kind == "compile":
            raise CompileError(secret)
        raise ContractError(secret)

    monkeypatch.setattr("seeknal.remote.dry_run.run_remote_dry_run", fail)
    result = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert result.exit_code != 0
    assert TOKEN not in result.output
    assert "portal.internal" not in result.output
