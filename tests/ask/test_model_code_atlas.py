"""Code run by execute_python and execute_uv_script follows the Atlas tier of the turn."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.execute_uv_script import execute_uv_script
from seeknal.ask.egress import EgressTier
from seeknal.ask.sandbox import async_execute_in_sandbox, execute_in_sandbox
from seeknal.integrations import atlas_config, atlas_governance

ATLAS = "http://atlas.example.test"
LOGIN = "LOGIN-VALUE"

_VARIABLES = {
    "ATLAS_API_URL": ATLAS,
    "ATLAS_PORTAL_URL": ATLAS,
    "SEEKNAL_API_URL": ATLAS,
    "ATLAS_CATALOG_URL": ATLAS,
    "KEYCLOAK_ISSUER": ATLAS,
    "KEYCLOAK_TOKEN_URL": ATLAS,
    "KEYCLOAK_CLIENT_ID": LOGIN,
    "KEYCLOAK_CLIENT_SECRET": LOGIN,
    "LAKEKEEPER_URI": ATLAS,
    "LAKEKEEPER_URL": ATLAS,
    "LAKEKEEPER_TOKEN": LOGIN,
    "ATLAS_LAKEKEEPER_URI": ATLAS,
    "ATLAS_API_TOKEN": LOGIN,
    "SEEKNAL_ATLAS_ASK_SESSION_TOKEN": LOGIN,
    "ATLAS_ASK_SESSION_TOKEN_FILE": f"/{LOGIN}",
}

PROBE = """
import json, os
from seeknal.integrations.atlas_config import (
    atlas_address_configured, atlas_config, is_own_iceberg_catalog, may_be_atlas_catalog)
from seeknal.integrations.atlas_governance import local_read_refused, user_token_from_credentials
from seeknal.integrations.atlas_query import AtlasQueryClient, atlas_query_url
from seeknal.cli.atlas_repl import atlas_unavailable_reason
from seeknal.cli.repl import REPL
REPL._load_extensions = lambda self: None
try:
    AtlasQueryClient("http://127.0.0.1:9").query("SELECT 1")
    client = "ran"
except Exception as exc:
    client = type(exc).__name__
json.dumps({
    "env": sorted(k for k, v in os.environ.items() if "atlas.example.test" in v or "LOGIN-VALUE" in v),
    "address": atlas_query_url() + atlas_config().api_url,
    "token": user_token_from_credentials(),
    "client": client,
    "reason": atlas_unavailable_reason(),
    "configured": atlas_address_configured(),
    "may_be_atlas": may_be_atlas_catalog("http://lake.example.test/catalog"),
    "refused": local_read_refused("http://lake.example.test/catalog"),
    "own": is_own_iceberg_catalog("http://own.example.test/catalog"),
    "repl": REPL(skip_history=True).atlas_rows,
})
"""


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A user with a saved Atlas address and a login at the usual place."""
    folder = tmp_path / "home"
    saved = folder / ".config" / "seeknal"
    saved.mkdir(parents=True)
    (saved / "atlas.json").write_text(
        json.dumps(
            {
                "api_url": ATLAS,
                "portal_url": ATLAS,
                "own_iceberg_catalogs": ["http://own.example.test"],
            }
        )
    )
    (saved / "credentials.json").write_text(json.dumps({"access_token": LOGIN}))
    for name in (
        "SEEKNAL_CREDENTIALS_PATH",
        "SEEKNAL_ATLAS_CONFIG_PATH",
        "SEEKNAL_OWN_ICEBERG_CATALOGS",
        "ATLAS_ASK_MODE",
        "ATLAS_RUNTIME_MODE",
        "ATLAS_GOVERNANCE",
        *_VARIABLES,
    ):
        monkeypatch.delenv(name, raising=False)
    extensions = Path.home() / ".duckdb"
    if extensions.is_dir():  # the child processes need not fetch them again
        (folder / ".duckdb").symlink_to(extensions, target_is_directory=True)
    # tests/conftest.py replaces the default places in this process.
    monkeypatch.setattr(atlas_config, "_DEFAULT_CONFIG_PATH", str(saved / "atlas.json"))
    monkeypatch.setattr(
        atlas_governance, "_DEFAULT_CREDENTIALS_PATH", str(saved / "credentials.json")
    )
    monkeypatch.setenv("HOME", str(folder))
    monkeypatch.setenv("SEEKNAL_BASE_CONFIG_PATH", str(folder))
    return folder


def _turn(tmp_path: Path, tier: EgressTier | None) -> Path:
    project = tmp_path / "project"
    project.mkdir()
    set_tool_context(
        ToolContext(
            repl=None, artifact_discovery=None, project_path=project, atlas_egress_tier=tier
        )
    )
    return project


def _environment_of_uv_script(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """The environment execute_uv_script starts ``uv`` with; ``uv`` itself is not needed."""
    module = "seeknal.ask.agents.tools.execute_uv_script"
    started: list[dict[str, str]] = []

    def run(cmd, **kwargs):
        started.append(kwargs["env"])
        return subprocess.CompletedProcess(cmd, 0, stdout="{}", stderr="")

    with monkeypatch.context() as patch:
        patch.setattr(f"{module}.shutil.which", lambda name: "/bin/uv")
        patch.setattr(f"{module}.subprocess.run", run)
        asyncio.run(execute_uv_script("1"))
    return started[0]


def _probe(
    tool: str, project: Path, monkeypatch: pytest.MonkeyPatch, code: str = PROBE
) -> dict:
    if tool == "uv":
        body, last = code.rsplit("json.dumps(", 1)
        env = _environment_of_uv_script(monkeypatch)
        ran = subprocess.run(
            [sys.executable, "-W", "ignore", "-c", f"{body}print(json.dumps({last.rstrip()})"],
            env={**env, "PYTHONPATH": os.pathsep.join(sys.path)},
            cwd=project,
            capture_output=True,
            text=True,
        )
        result = ran.stdout or ran.stderr
    elif tool == "async":
        result = asyncio.run(async_execute_in_sandbox(code, project))
    else:
        result = execute_in_sandbox(code, project)
    assert result.startswith("{"), result
    return json.loads(result)


@pytest.mark.parametrize("tier", [EgressTier.E0, EgressTier.E1])
@pytest.mark.parametrize("tool", ["sync", "async", "uv"])
def test_no_address_token_or_login_when_rows_are_not_allowed(
    home, tmp_path, monkeypatch, tool, tier
) -> None:
    for name, value in _VARIABLES.items():
        monkeypatch.setenv(name, value)
    found = _probe(tool, _turn(tmp_path, tier), monkeypatch)

    assert found["env"] == []
    assert found["address"] == ""
    assert found["token"] is None
    assert found["client"] == "AtlasSignInRequired"
    assert "Seeknal Ask" in found["reason"]
    # Local rules that depend on the address hold as before.
    assert found["configured"] and found["may_be_atlas"] and found["refused"]
    assert found["own"]
    assert found["repl"] is False


@pytest.mark.parametrize("tool", ["sync", "uv"])
def test_a_saved_address_and_login_are_left_out_too(home, tmp_path, monkeypatch, tool) -> None:
    found = _probe(tool, _turn(tmp_path, EgressTier.E0), monkeypatch)
    assert (found["address"], found["token"]) == ("", None)
    assert found["may_be_atlas"]


@pytest.mark.parametrize("tier", [EgressTier.E3, None])
def test_code_sees_atlas_as_before_when_rows_are_allowed(
    home, tmp_path, monkeypatch, tier
) -> None:
    found = _probe("sync", _turn(tmp_path, tier), monkeypatch)
    assert found["address"] == ATLAS * 2
    assert found["token"] == LOGIN
    assert found["repl"] is True


@pytest.mark.parametrize("tool", ["sync", "uv"])
def test_without_atlas_nothing_changes(home, tmp_path, monkeypatch, tool) -> None:
    for name in ("atlas.json", "credentials.json"):
        (home / ".config/seeknal" / name).unlink()
    monkeypatch.setenv("LAKEKEEPER_URI", "http://lake.example.test")
    project = _turn(tmp_path, EgressTier.E0)
    found = _probe(tool, project, monkeypatch)
    assert not found["configured"] and not found["may_be_atlas"] and not found["refused"]
    assert found["repl"] is True


def test_governance_stays_on_in_the_child_process(home, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("ATLAS_GOVERNANCE", "enforce")
    result = execute_in_sandbox(
        "from seeknal.integrations.atlas_governance import create_governance_gate_from_env\n"
        "create_governance_gate_from_env()",
        _turn(tmp_path, EgressTier.E0),
    )
    assert "Atlas governance is on" in result
    assert "Run this command yourself" in result


def test_a_login_alone_builds_no_gate_in_the_child_process(home, tmp_path, monkeypatch) -> None:
    """As in the parent: without an address there is nothing to ask. The local rules still hold."""
    (home / ".config/seeknal/atlas.json").unlink()
    login = home / ".config/seeknal/credentials.json"
    monkeypatch.setenv("SEEKNAL_CREDENTIALS_PATH", str(login.rename(tmp_path / "login.json")))
    monkeypatch.setenv("ATLAS_GOVERNANCE", "enforce")
    assert atlas_governance.create_governance_gate_from_env() is None
    result = execute_in_sandbox(
        "from seeknal.integrations.atlas_config import atlas_withheld\n"
        "from seeknal.integrations.atlas_governance import (\n"
        "    create_governance_gate_from_env, local_read_refused, user_token_from_credentials)\n"
        "(atlas_withheld(), create_governance_gate_from_env(), user_token_from_credentials(),\n"
        " local_read_refused('http://lake.example.test/catalog'))",
        _turn(tmp_path, EgressTier.E0),
    )
    assert result == "('login', None, None, True)"


# Loads the project's .env, as every Seeknal session does.
ENV_PROBE = """
import json, os
from seeknal.cli.repl import REPL
from seeknal.utils.project_env import load_nearest_project_env
load_nearest_project_env()
json.dumps({k: v for k, v in os.environ.items() if v.startswith("from-project")})
"""


@pytest.mark.parametrize("tool", ["sync", "async", "uv"])
def test_the_projects_env_file_does_not_bring_the_settings_back(
    home, tmp_path, monkeypatch, tool
) -> None:
    project = _turn(tmp_path, EgressTier.E0)
    names = [*_VARIABLES, "KEYCLOAK_REALM", "LAKEKEEPER_WAREHOUSE", "PROJECT_SETTING"]
    (project / ".env").write_text("".join(f"{name}=from-project\n" for name in names))
    found = _probe(tool, project, monkeypatch, ENV_PROBE)
    assert found == {"PROJECT_SETTING": "from-project"}


def test_the_projects_env_file_still_completes_the_users_own_catalog(
    home, tmp_path, monkeypatch
) -> None:
    project = _turn(tmp_path, EgressTier.E0)
    monkeypatch.setenv("LAKEKEEPER_URI", "http://own.example.test/catalog")
    (project / ".env").write_text("LAKEKEEPER_WAREHOUSE=from-project\nATLAS_API_URL=from-project\n")
    found = _probe("sync", project, monkeypatch, ENV_PROBE)
    assert found == {"LAKEKEEPER_WAREHOUSE": "from-project"}


def test_the_credentials_of_the_users_own_catalog_stay(home, tmp_path, monkeypatch) -> None:
    from seeknal.ask.sandbox import _get_code_env

    _turn(tmp_path, EgressTier.E0)
    monkeypatch.setenv("LAKEKEEPER_URI", "http://own.example.test/catalog")
    env = _get_code_env(tmp_path)
    assert env["LAKEKEEPER_URI"] == "http://own.example.test/catalog"


def test_the_users_files_are_not_changed(home, tmp_path, monkeypatch) -> None:
    before = {p.name: p.read_text() for p in (home / ".config/seeknal").iterdir()}
    _probe("sync", _turn(tmp_path, EgressTier.E0), monkeypatch)
    assert {p.name: p.read_text() for p in (home / ".config/seeknal").iterdir()} == before
    assert "SEEKNAL_CREDENTIALS_PATH" not in os.environ
