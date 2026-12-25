"""Tests for experimental remote-run gating, availability detection, and 2.16 integration."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli import runs as runs_module
from seeknal.cli.main import app
from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_runs import (
    AtlasRunsClient,
    EXPERIMENTAL_REMOTE_RUN_ENV,
    EXPERIMENTAL_REMOTE_RUN_MESSAGE,
    PORTAL_HTTPS_ERROR,
    REMOTE_RUN_UNAVAILABLE_MESSAGE,
    RemoteRunUnavailable,
    RunClientError,
    experimental_remote_run_enabled,
)
from seeknal.pipeline.discoverer import PythonPipelineDiscoverer
from seeknal.remote.static_discovery import StaticPythonDiscoverer
from seeknal.utils.project_env import USER_ONLY, load_project_env

RUN_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
TOKEN = "synthetic-experimental-token"
runner = CliRunner()


def _client(handler, *, allow_refresh: bool = False, refresher=None) -> AtlasRunsClient:
    return AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.example",
            token=TOKEN,
            timeout_seconds=5.0,
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        allow_refresh=allow_refresh,
        token_refresher=refresher,
    )


@pytest.mark.parametrize("raw", [None, "", "0", "false", "no", "off", "maybe"])
def test_experimental_flag_off_values(monkeypatch, raw):
    if raw is None:
        monkeypatch.delenv(EXPERIMENTAL_REMOTE_RUN_ENV, raising=False)
    else:
        monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, raw)
    assert experimental_remote_run_enabled() is False


@pytest.mark.parametrize("raw", ["1", "true", "TRUE", "Yes", "on", " ON "])
def test_experimental_flag_on_values(monkeypatch, raw):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, raw)
    assert experimental_remote_run_enabled() is True


@pytest.mark.parametrize(
    "args",
    [
        ["run", "--remote", "--dry-run"],
        ["run", "--remote", "--detach"],
        ["run", "--detach"],
        ["run", "--max-minutes", "10"],
        ["runs", "status", RUN_ID],
        ["runs", "cancel", RUN_ID, "--reason", "stop"],
        ["runs", "logs", RUN_ID, "--follow"],
    ],
)
def test_experimental_flag_blocks_commands_before_bundle_or_network(monkeypatch, args):
    monkeypatch.delenv(EXPERIMENTAL_REMOTE_RUN_ENV, raising=False)
    with (
        patch("seeknal.remote.dry_run.run_remote_dry_run") as mock_dry,
        patch("seeknal.remote.dry_run.run_remote_detached") as mock_det,
        patch.object(runs_module, "create_runs_client_from_env") as mock_runs_client,
        patch.object(runs_module, "create_run_events_client_from_env") as mock_events_client,
    ):
        result = runner.invoke(app, args)

    assert result.exit_code == 2, result.output
    assert EXPERIMENTAL_REMOTE_RUN_MESSAGE in " ".join(result.output.split())
    mock_dry.assert_not_called()
    mock_det.assert_not_called()
    mock_runs_client.assert_not_called()
    mock_events_client.assert_not_called()


def test_project_dotenv_cannot_enable_experimental_remote_run(monkeypatch, tmp_path: Path):
    assert EXPERIMENTAL_REMOTE_RUN_ENV in USER_ONLY
    monkeypatch.delenv(EXPERIMENTAL_REMOTE_RUN_ENV, raising=False)
    env_file = tmp_path / ".env"
    env_file.write_text(f"{EXPERIMENTAL_REMOTE_RUN_ENV}=1\n", encoding="utf-8")

    load_project_env(env_file)

    assert experimental_remote_run_enabled() is False


def test_remote_options_and_runs_group_are_hidden_from_help():
    root_help = runner.invoke(app, ["--help"])
    assert root_help.exit_code == 0
    assert "\n  runs " not in root_help.output

    run_help = runner.invoke(app, ["run", "--help"])
    assert run_help.exit_code == 0
    for flag in ("--remote", "--detach", "--max-minutes"):
        assert flag not in run_help.output


def test_remote_refuses_with_downstream(monkeypatch):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    result = runner.invoke(
        app,
        ["run", "--remote", "--dry-run", "--nodes", "transform.a", "--with-downstream"],
    )
    assert result.exit_code == 2
    assert "--with-downstream" in result.output
    assert "--remote" in result.output


def test_static_python_discoverer_code_hash_matches_pipeline_discoverer(tmp_path: Path):
    script_dir = tmp_path / "seeknal" / "transforms"
    script_dir.mkdir(parents=True)
    script = script_dir / "clean.py"
    script.write_text(
        "# /// script\n"
        '# dependencies = ["pandas"]\n'
        "# ///\n"
        '"""Transform docstring."""\n'
        "from seeknal.pipeline import transform\n"
        "\n"
        "@transform(name='clean')\n"
        "def clean(ctx):\n"
        "    # comment ignored in hash\n"
        "    return ctx.ref('source.raw')\n",
        encoding="utf-8",
    )

    static = StaticPythonDiscoverer(tmp_path)
    dynamic = PythonPipelineDiscoverer(tmp_path)

    assert static.code_hash(script) == dynamic.code_hash(script)


def test_atlas_proxy_401_backstop_raises_remote_run_unavailable_after_refresh():
    refreshes = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            json={"error": "Authentication required", "code": "UNAUTHORIZED"},
        )

    def refresher() -> str:
        nonlocal refreshes
        refreshes += 1
        return "refreshed-token"

    client = _client(handler, allow_refresh=True, refresher=refresher)
    with pytest.raises(RemoteRunUnavailable, match=REMOTE_RUN_UNAVAILABLE_MESSAGE):
        client.get_env_descriptor("orders", "dev")
    assert refreshes == 1


def test_real_401_without_proxy_code_keeps_login_message():
    refreshes = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": "unauthorized"})

    def refresher() -> str:
        nonlocal refreshes
        refreshes += 1
        return "refreshed-token"

    client = _client(handler, allow_refresh=True, refresher=refresher)
    with pytest.raises(RunClientError, match="authentication expired") as exc_info:
        client.get_env_descriptor("orders", "dev")
    assert not isinstance(exc_info.value, RemoteRunUnavailable)
    assert refreshes == 1


@pytest.mark.parametrize("status_code", [405, 501])
def test_runtime_405_501_before_api_confirmed_raise_unavailable(status_code: int):
    client = _client(lambda _req: httpx.Response(status_code, json={"error": "not found"}))
    with pytest.raises(RemoteRunUnavailable, match=REMOTE_RUN_UNAVAILABLE_MESSAGE):
        client.get_env_descriptor("orders", "dev")


def test_env_descriptor_404_gives_project_env_message(monkeypatch):
    client = _client(lambda _req: httpx.Response(404, json={"error": "not found"}))
    with pytest.raises(RemoteRunUnavailable) as exc_info:
        client.get_env_descriptor("orders", "staging")
    msg = str(exc_info.value)
    assert "orders" in msg
    assert "staging" in msg
    assert "--env" in msg
    assert "may not offer remote runs yet" in msg

    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    with patch(
        "seeknal.remote.dry_run.run_remote_dry_run",
        side_effect=RemoteRunUnavailable(msg),
    ):
        res = runner.invoke(app, ["run", "--remote", "--dry-run", "--env", "staging"])
    assert res.exit_code == 2
    out = " ".join(res.output.split())
    assert "orders" in out and "staging" in out and "--env" in out


def test_event_stream_proxy_401_backstop_raises_unavailable_after_refresh():
    refreshes = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            json={"error": "Authentication required", "code": "UNAUTHORIZED"},
        )

    def refresher() -> str:
        nonlocal refreshes
        refreshes += 1
        return "refreshed-token"

    client = _client(handler, allow_refresh=True, refresher=refresher)
    with pytest.raises(RemoteRunUnavailable, match=REMOTE_RUN_UNAVAILABLE_MESSAGE):
        with client.open_event_stream(RUN_ID, 0):
            pass
    assert refreshes == 1


def test_event_stream_real_401_keeps_login_message():
    client = _client(lambda _req: httpx.Response(401, json={"error": "unauthorized"}))
    with pytest.raises(RunClientError, match="authentication expired") as exc_info:
        with client.open_event_stream(RUN_ID, 0):
            pass
    assert not isinstance(exc_info.value, RemoteRunUnavailable)


def test_404_on_run_resource_after_api_confirmed_is_run_not_found():
    calls = {"n": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, json={"run_id": RUN_ID, "status": "running"})
        return httpx.Response(404, json={"error": "not found"})

    client = _client(handler)
    assert client.get_status(RUN_ID) == {"run_id": RUN_ID, "status": "running"}
    with pytest.raises(RunClientError, match="Run not found.") as exc_info:
        client.get_status(RUN_ID)
    assert not isinstance(exc_info.value, RemoteRunUnavailable)


def test_cli_surfaces_remote_run_unavailable_with_exit_2(monkeypatch):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")

    class UnavailableClient:
        def get_status(self, _run_id: str):
            raise RemoteRunUnavailable()

        def iter_events(self, _run_id: str, **_kwargs):
            raise RemoteRunUnavailable()

    monkeypatch.setattr(runs_module, "create_runs_client_from_env", lambda: UnavailableClient())
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: UnavailableClient())

    st = runner.invoke(app, ["runs", "status", RUN_ID])
    assert st.exit_code == 2
    assert REMOTE_RUN_UNAVAILABLE_MESSAGE in st.output

    lg = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow"])
    assert lg.exit_code == 2
    assert REMOTE_RUN_UNAVAILABLE_MESSAGE in lg.output

    with patch("seeknal.remote.dry_run.run_remote_dry_run", side_effect=RemoteRunUnavailable()):
        dr = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert dr.exit_code == 2
    assert REMOTE_RUN_UNAVAILABLE_MESSAGE in dr.output


def test_non_loopback_http_portal_shows_actionable_https_error(monkeypatch):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    monkeypatch.setenv("ATLAS_PORTAL_URL", "http://atlas.example:4200")
    monkeypatch.setenv("ATLAS_API_TOKEN", TOKEN)

    st = runner.invoke(app, ["runs", "status", RUN_ID])
    assert st.exit_code == 2
    st_text = " ".join(st.output.split())
    assert "ATLAS_PORTAL_URL=https://" in st_text
    assert "--api-url <Atlas API URL> --portal-url https://" in st_text

    lg = runner.invoke(app, ["runs", "logs", RUN_ID, "--follow"])
    assert lg.exit_code == 2
    lg_text = " ".join(lg.output.split())
    assert "ATLAS_PORTAL_URL=https://" in lg_text
    assert "--api-url <Atlas API URL> --portal-url https://" in lg_text

    with patch(
        "seeknal.remote.dry_run.run_remote_dry_run",
        side_effect=RunClientError(PORTAL_HTTPS_ERROR),
    ):
        dr = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert dr.exit_code == 2
    dr_text = " ".join(dr.output.split())
    assert "ATLAS_PORTAL_URL=https://" in dr_text
    assert "--api-url <Atlas API URL> --portal-url https://" in dr_text


def test_importing_cli_main_does_not_import_remote_compile_or_atlas_runs():
    import os
    import subprocess
    import sys

    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, seeknal.cli.main; "
                "assert 'seeknal.remote.compile' not in sys.modules; "
                "assert 'seeknal.integrations.atlas_runs' not in sys.modules; "
                "assert 'seeknal.cli.runs' not in sys.modules"
            ),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_bundle_error_prints_capped_problem_list_without_secrets(monkeypatch):
    from seeknal.remote.bundle import BundleError

    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    problems = [
        {"path": f"seeknal/models/f{i:02d}.yml", "line": i + 1, "reason": "secret_detected", "hint": "value redacted"}
        for i in range(25)
    ]
    with patch(
        "seeknal.remote.dry_run.run_remote_dry_run",
        side_effect=BundleError("secret_detected", problems),
    ):
        result = runner.invoke(app, ["run", "--remote", "--dry-run"])

    assert result.exit_code == 1
    assert "Remote bundle validation failed." in result.output
    assert "seeknal/models/f00.yml:1: secret_detected (value redacted)" in result.output
    assert "seeknal/models/f19.yml:20: secret_detected (value redacted)" in result.output
    assert "seeknal/models/f20.yml" not in result.output
    assert "... and 5 more" in result.output


def test_upload_bundle_uses_longer_timeout():
    import hashlib
    from seeknal.remote._contracts.bundle import build_manifest, bundle_sha256

    seen_timeouts: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_timeouts.append(request.extensions["timeout"]["read"])
        return httpx.Response(
            201,
            json={
                "bundle_sha256": request.headers["X-Bundle-Sha256"],
                "project": "orders",
                "files": 1,
                "size": 10,
            },
        )

    client = AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.example",
            token=TOKEN,
            timeout_seconds=10.0,
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    content = b"kind: source\n"
    manifest = build_manifest(
        "orders",
        [
            {
                "path": "seeknal/sources/s.yml",
                "sha256": hashlib.sha256(content).hexdigest(),
                "size": len(content),
                "mode": 0o644,
            }
        ],
    )
    res = client.upload_bundle(content, manifest)
    assert res["bundle_sha256"] == bundle_sha256(manifest)
    assert seen_timeouts == [120.0]


def test_bundle_error_no_m0_wording(monkeypatch):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    sel = runner.invoke(app, ["run", "--remote", "--dry-run", "--nodes", "transform.a"])
    assert sel.exit_code == 2
    assert "M0" not in sel.output

    sd = runner.invoke(app, ["run", "--remote", "--dry-run", "--start-date", "2026-01-01"])
    assert sd.exit_code == 2
    assert "M0" not in sd.output


def test_windows_platform_refuses_remote_run_cleanly(monkeypatch, tmp_path: Path):
    import os
    from seeknal.remote.bundle import BundleError, collect

    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")

    with monkeypatch.context() as mp:
        mp.setattr(os, "name", "nt")
        with patch("seeknal.remote.bundle.write_bundle") as mock_bundle:
            res = runner.invoke(app, ["run", "--remote", "--dry-run"])
        bundle_err = None
        try:
            collect(tmp_path)
        except BundleError as exc:
            bundle_err = exc

    assert res.exit_code == 1
    assert "Windows" in res.output
    assert "Traceback" not in res.output
    mock_bundle.assert_not_called()

    assert bundle_err is not None
    assert bundle_err.code == "platform_unsupported"
    assert "Windows" in str(bundle_err)


def test_oversized_file_cli_prints_path_reason_and_limit(monkeypatch, tmp_path: Path):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: big-demo\nversion: 1.0.0\n", encoding="utf-8")
    models = tmp_path / "seeknal" / "models"
    models.mkdir(parents=True)
    (models / "huge.py").write_bytes(b"x" * (1048576 + 10))

    res = runner.invoke(app, ["run", "--remote", "--dry-run"])
    assert res.exit_code == 1
    out = " ".join(res.output.split())
    assert "seeknal/models/huge.py" in out
    assert "file_too_large" in out
    assert "1 MiB" in out
    assert "Remote preflight validation failed." not in out


def test_runs_not_configured_uses_working_portal_advice(monkeypatch):
    monkeypatch.setenv(EXPERIMENTAL_REMOTE_RUN_ENV, "1")
    monkeypatch.setattr(runs_module, "create_runs_client_from_env", lambda: None)
    monkeypatch.setattr(runs_module, "create_run_events_client_from_env", lambda: None)

    for args in (["runs", "status", RUN_ID], ["runs", "logs", RUN_ID, "--follow"]):
        res = runner.invoke(app, args)
        assert res.exit_code == 2
        text = " ".join(res.output.split())
        assert "ATLAS_PORTAL_URL=https://" in text
        assert "precedence" in text
        assert "--api-url <Atlas API URL> --portal-url https://" in text
        assert "run 'seeknal auth config set')" not in text
