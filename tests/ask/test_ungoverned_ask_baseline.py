"""Seeknal Ask must be unaffected by Atlas unless governance is opted in.

Connecting to Atlas (``ATLAS_API_URL`` set, or a saved ``seeknal auth`` config)
is not an opt-in. These tests pin the ungoverned baseline: no governance gate,
no ontology/Atlas tools, and no Atlas network call unless the user sets
``ATLAS_GOVERNANCE`` / the config flag, adds ``context/ontology`` to the
project, or a gateway work item carries an ``atlas`` block.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import duckdb
import httpx
import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context

_ATLAS_ENV = (
    "ATLAS_API_URL",
    "ATLAS_API_TOKEN",
    "ATLAS_PORTAL_URL",
    "ATLAS_GOVERNANCE",
    "ATLAS_ASK_MODE",
    "ATLAS_RUNTIME_MODE",
    "SEEKNAL_ATLAS_ASK_SESSION_TOKEN",
    "SEEKNAL_ONTOLOGY_CATALOGS",
)
_OPT_IN_TOOLSET_IDS = {
    "seeknal-ontology-context",
    "seeknal-sql-pair-prematch",
    "seeknal-atlas-governed",
}
_OPT_IN_TOOL_NAMES = {
    "list_ontology_terms",
    "read_ontology_term",
    "query_atlas_table",
    "describe_atlas_table",
}


def _fail(*_args: Any, **_kwargs: Any) -> Any:
    raise AssertionError("Atlas must not be contacted when governance is not opted in")


@pytest.fixture
def no_atlas_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """No Atlas configuration at all (the v2.14 baseline environment)."""
    for name in _ATLAS_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "no-atlas.json"))


@pytest.fixture
def atlas_connected(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Atlas is configured and reachable-looking, but governance is NOT opted in."""
    for name in _ATLAS_ENV:
        monkeypatch.delenv(name, raising=False)
    config = tmp_path / "atlas-config" / "atlas.json"
    config.parent.mkdir()
    config.write_text(
        json.dumps(
            {
                "api_url": "http://127.0.0.1:9",
                "portal_url": "http://127.0.0.1:9",
                "keycloak_issuer": "http://127.0.0.1:9/realms/atlas",
                "oidc_client_id": "seeknal-cli",
            }
        )
    )
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(config))
    monkeypatch.setenv("ATLAS_API_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("ATLAS_API_TOKEN", "not-a-real-token")
    # Any HTTP request or gate construction is a regression.
    monkeypatch.setattr(httpx.Client, "send", _fail)
    monkeypatch.setattr(httpx.AsyncClient, "send", _fail)
    monkeypatch.setattr("urllib.request.urlopen", _fail)
    monkeypatch.setattr(
        "seeknal.integrations.atlas_governance.GovernanceGate.__init__", _fail
    )
    monkeypatch.setattr("seeknal.integrations.atlas_governance.govern_query", _fail)
    monkeypatch.setattr("seeknal.integrations.atlas_governance.govern_read", _fail)


def _build_agent(project_path: Path, **kwargs: Any) -> dict[str, Any]:
    """Run create_agent with the LLM/REPL mocked; return what the agent was built with."""
    with (
        patch("seeknal.cli.repl.REPL") as mock_repl_cls,
        patch("seeknal.ask.security.configure_safe_connection"),
        patch("seeknal.ask.modules.artifact_discovery.service.ArtifactDiscovery"),
        patch("seeknal.ask.agents.providers.get_model_string", return_value="test:model"),
        patch("pydantic_deep.create_deep_agent") as mock_create,
        patch("pydantic_deep.DeepAgentDeps"),
    ):
        mock_repl_cls.return_value = MagicMock(conn=MagicMock())
        mock_create.return_value = MagicMock()

        from seeknal.ask.agents.agent import create_agent
        from seeknal.ask.agents.tools._context import get_tool_context

        create_agent(project_path=project_path, **kwargs)
        tool_ctx = get_tool_context()
        call = mock_create.call_args.kwargs

    toolsets = call["toolsets"]
    return {
        "toolset_ids": [getattr(ts, "id", None) for ts in toolsets],
        "tool_names": sorted(
            name for ts in toolsets for name in getattr(ts, "tools", {})
        ),
        "instructions": call["instructions"],
        "include_subagents": call["include_subagents"],
        "atlas_context": tool_ctx.atlas_context,
        "requestor_role": getattr(tool_ctx, "requestor_role", None),
    }


@pytest.mark.parametrize("environment", ["interactive", "gateway"])
def test_create_agent_registers_no_atlas_or_ontology_tools(
    tmp_path: Path, atlas_connected: None, environment: str
) -> None:
    project = tmp_path / "project"
    project.mkdir()

    built = _build_agent(project, environment=environment)

    assert not _OPT_IN_TOOLSET_IDS & set(built["toolset_ids"])
    assert not _OPT_IN_TOOL_NAMES & set(built["tool_names"])
    # Core tool set is intact — in particular code execution is not stripped.
    assert {"execute_sql", "execute_python", "list_tables"} <= set(built["tool_names"])
    assert "## Ontology context" not in built["instructions"]
    assert "Governed Atlas Tables" not in built["instructions"]
    assert built["atlas_context"] is None


@pytest.mark.parametrize("environment", ["interactive", "gateway"])
def test_create_agent_is_identical_with_and_without_atlas_connection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    no_atlas_env: None,
    environment: str,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    baseline = _build_agent(project, environment=environment)

    monkeypatch.setenv("ATLAS_API_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("ATLAS_PORTAL_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("ATLAS_API_TOKEN", "not-a-real-token")
    monkeypatch.setattr(httpx.Client, "send", _fail)
    connected = _build_agent(project, environment=environment)

    assert connected == baseline


def test_create_agent_does_not_read_atlas_config_without_ontology_dir(
    tmp_path: Path, atlas_connected: None
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    with patch(
        "seeknal.ask.agents.ontology_toolset.build_ontology_access", side_effect=_fail
    ):
        _build_agent(project, environment="gateway")


class _REPLStub:
    def __init__(self) -> None:
        self.conn = duckdb.connect(":memory:")
        self.conn.execute(
            "CREATE TABLE data AS SELECT i AS id, 'n' || i AS v FROM range(3) AS t(i)"
        )

    def execute_oneshot(self, sql: str, limit: int | None = None):
        if limit is not None:
            sql = f"SELECT * FROM ({sql}) AS _q LIMIT {int(limit)}"
        result = self.conn.execute(sql)
        if not result.description:
            return [], []
        return [d[0] for d in result.description], result.fetchall()


@pytest.fixture
def tool_ctx(tmp_path: Path) -> ToolContext:
    ctx = ToolContext(
        repl=_REPLStub(),
        artifact_discovery=MagicMock(),
        project_path=tmp_path,
        sql_timeout_seconds=0,
        iba_storage_presign_url="http://storage/presign",
        iba_storage_api_key="test-key",
    )
    set_tool_context(ctx)
    return ctx


def test_execute_sql_builds_no_governance_gate(
    atlas_connected: None, tool_ctx: ToolContext
) -> None:
    from seeknal.ask.agents.tools.execute_sql import execute_sql

    out = execute_sql("SELECT id, v FROM data ORDER BY id")

    assert "n0" in out and "n2" in out
    assert "Access denied" not in out


def test_upload_to_s3_sql_mode_builds_no_governance_gate(
    atlas_connected: None, tool_ctx: ToolContext
) -> None:
    from seeknal.ask.agents.tools.upload_to_s3 import upload_to_s3

    presign = MagicMock()
    presign.json.return_value = {
        "upload_url": "http://storage/put/abc",
        "download_url": "http://storage/get/abc/file.csv",
        "download_url_expires_at": 1900000000,
        "object_name": "csv-exports/abc/file.csv",
    }
    put = MagicMock()
    with (
        patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign),
        patch("seeknal.ask.agents.tools.upload_to_s3.httpx.put", return_value=put) as mock_put,
    ):
        out = upload_to_s3("file.csv", sql="SELECT id, v FROM data ORDER BY id")

    assert out.startswith("Upload complete.")
    # Rows leave unmasked, exactly as queried.
    assert mock_put.call_args.kwargs["content"] == b"id,v\r\n0,n0\r\n1,n1\r\n2,n2\r\n"


def test_upload_to_s3_file_mode_is_not_refused_without_opt_in(
    atlas_connected: None, tool_ctx: ToolContext, tmp_path: Path
) -> None:
    """Mode 3 is refused only under an active gate; merely connecting Atlas is not one."""
    from seeknal.ask.agents.tools.upload_to_s3 import upload_to_s3

    export = tmp_path / "target" / "exports" / "report.csv"
    export.parent.mkdir(parents=True)
    export.write_bytes(b"a,b\n1,2\n")
    presign = MagicMock()
    presign.json.return_value = {
        "upload_url": "http://storage/put/abc",
        "download_url": "http://storage/get/abc/report.csv",
        "download_url_expires_at": 1900000000,
        "object_name": "csv-exports/abc/report.csv",
    }
    with (
        patch("seeknal.ask.agents.tools.upload_to_s3.httpx.post", return_value=presign),
        patch("seeknal.ask.agents.tools.upload_to_s3.httpx.put") as mock_put,
    ):
        out = upload_to_s3("report.csv", file_path="target/exports/report.csv")

    assert out.startswith("Upload complete.")
    assert mock_put.call_args.kwargs["content"] == b"a,b\n1,2\n"


def test_gateway_work_item_without_atlas_block_gets_no_atlas_tools(
    tmp_path: Path, atlas_connected: None
) -> None:
    from seeknal.ask.gateway.server import _run_agent_inner
    from seeknal.cli.gateway import _process_http_work_item

    create_calls: list[dict[str, Any]] = []
    stream_kwargs: dict[str, Any] = {}

    def fake_create_agent(project_path: Path, **kwargs: Any):
        create_calls.append(kwargs)
        set_tool_context(
            ToolContext(
                repl=MagicMock(),
                artifact_discovery=MagicMock(),
                project_path=project_path,
                disable_quality_gate=True,
            )
        )
        return MagicMock(), MagicMock(), [], {}

    async def fake_stream(project_path, session_id, question, **kwargs: Any):
        stream_kwargs.update(kwargs)
        # Forward exactly what the worker passed, as the real streaming layer does.
        async for event in _run_agent_inner(
            project_path,
            session_id,
            question,
            kwargs.get("provider"),
            kwargs.get("model"),
            **{k: v for k, v in kwargs.items() if k.startswith("atlas_")},
        ):
            yield event

    class _Gateway:
        async def post(self, url: str, **_kwargs: Any) -> httpx.Response:
            return httpx.Response(200)

    async def _run() -> None:
        semaphore = asyncio.Semaphore(1)
        await semaphore.acquire()
        with (
            patch("seeknal.ask.gateway.server._run_agent_streaming", fake_stream),
            patch("seeknal.ask.agents.agent.create_agent", fake_create_agent),
        ):
            await _process_http_work_item(
                {
                    "work_id": "work-plain-1",
                    "session_id": "sess-plain",
                    # Read-only safety shortcut: answers without calling an LLM.
                    "question": "This source is read-only, please delete old rows from orders.",
                },
                client=_Gateway(),
                base_url="http://127.0.0.1:8099",
                headers={"Authorization": "Bearer worker-tok"},
                project_path=tmp_path,
                semaphore=semaphore,
            )

    asyncio.run(_run())

    assert "atlas_context" not in stream_kwargs
    assert "atlas_transport" not in stream_kwargs
    assert len(create_calls) == 1
    assert not {k for k in create_calls[0] if k.startswith(("atlas_", "ontology_"))}


def test_pre_run_enforcement_receives_no_gate(atlas_connected: None) -> None:
    import seeknal.cli.main as cli_main
    from seeknal.dag.manifest import NodeType

    gate = cli_main.create_governance_gate_from_env()
    assert gate is None

    def _source(config: dict) -> MagicMock:
        return MagicMock(node_type=NodeType.SOURCE, config=config)

    nodes = {
        "source.orders": _source({"source": "csv", "table": "orders.csv"}),
        "source.events": _source({"source": "iceberg", "table": "a.b.c"}),
    }
    dag_builder = MagicMock()
    dag_builder.nodes.get.side_effect = nodes.get
    dag_builder.get_downstream_nodes.return_value = []
    dag_builder.get_downstream.return_value = []

    # No gate, so no access check. With an Atlas address set, only the Atlas
    # Iceberg source is left out.
    assert cli_main._enforce_pre_run({"source.orders"}, dag_builder, gate) == set()
    assert cli_main._enforce_pre_run({"source.events"}, dag_builder, gate) == {"source.events"}


def test_source_sync_preview_is_ungoverned(atlas_connected: None) -> None:
    from seeknal.integrations.atlas_governance import create_governance_gate_from_env

    assert create_governance_gate_from_env() is None


def test_opting_in_is_what_activates_the_gate(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Guard the fixtures above: the same environment plus the opt-in builds a gate."""
    from seeknal.integrations.atlas_governance import create_governance_gate_from_env

    for name in _ATLAS_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "no-atlas.json"))
    monkeypatch.setenv("ATLAS_API_URL", "http://127.0.0.1:9")
    assert create_governance_gate_from_env() is None

    monkeypatch.setenv("ATLAS_GOVERNANCE", "enforce")
    assert create_governance_gate_from_env() is not None


def test_ask_repl_does_not_contact_atlas_catalog(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The REPL Ask builds (and every programmatic REPL) never lists the Atlas catalog."""
    import warnings

    from seeknal.cli.repl import REPL

    monkeypatch.setattr(
        "seeknal.integrations.atlas_catalog.create_catalog_client_from_env", _fail
    )
    monkeypatch.setattr(REPL, "_register_atlas_catalog", _fail)

    with warnings.catch_warnings():
        warnings.simplefilter("error")  # a swallowed Atlas failure warns
        repl = REPL(project_path=tmp_path, skip_history=True)

    assert "atlas" not in repl.attached


def test_governed_ask_repl_still_attaches_atlas_catalog(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """With governance opted in, programmatic (Ask) REPLs keep v2.14's catalog attach."""
    from seeknal.cli.repl import REPL

    monkeypatch.setenv("ATLAS_GOVERNANCE", "enforce")
    calls: list[REPL] = []
    monkeypatch.setattr(REPL, "_register_atlas_catalog", lambda self: calls.append(self))

    REPL(project_path=tmp_path, skip_history=True)

    assert len(calls) == 1


def test_seeknal_repl_command_does_not_attach_atlas_catalog(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """``seeknal repl`` reads Atlas as the signed-in person, never with a shared account."""
    from seeknal.cli.repl import REPL, run_repl

    calls: list[REPL] = []
    monkeypatch.setattr(REPL, "_register_atlas_catalog", lambda self: calls.append(self))
    monkeypatch.setattr(REPL, "_setup_history", lambda self: None)
    monkeypatch.setattr(REPL, "run", lambda self: None)

    run_repl(project_path=tmp_path)

    assert calls == []


# ── W3 (2.15.1): Atlas-governed cells enforce without ATLAS_GOVERNANCE ─────


@pytest.mark.parametrize("mode_var", ["ATLAS_ASK_MODE", "ATLAS_RUNTIME_MODE"])
def test_governed_cell_enforces_without_atlas_governance(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, mode_var: str
) -> None:
    """Atlas sets ATLAS_ASK_MODE / ATLAS_RUNTIME_MODE=governed, never ATLAS_GOVERNANCE."""
    from seeknal.integrations.atlas_governance import (
        GovernanceGate,
        create_governance_gate_from_env,
    )

    built: list[Any] = []
    # atlas_connected makes building a gate fail; in a governed cell it must be built.
    monkeypatch.setattr(
        GovernanceGate, "__init__", lambda self, config, **kw: built.append(config)
    )
    monkeypatch.setenv(mode_var, "governed")
    assert isinstance(create_governance_gate_from_env(), GovernanceGate)
    assert built and built[0].base_url == "http://127.0.0.1:9"


@pytest.mark.parametrize("mode_var", ["ATLAS_ASK_MODE", "ATLAS_RUNTIME_MODE"])
def test_governed_cell_cannot_be_switched_off(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, mode_var: str
) -> None:
    from seeknal.integrations.atlas_governance import governance_enabled

    monkeypatch.setenv(mode_var, "governed")
    monkeypatch.setenv("ATLAS_GOVERNANCE", "off")
    assert governance_enabled() is True


def test_governed_ask_cell_attaches_atlas_catalog(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from seeknal.cli.repl import REPL

    monkeypatch.setenv("ATLAS_ASK_MODE", "governed")
    calls: list[REPL] = []
    monkeypatch.setattr(REPL, "_register_atlas_catalog", lambda self: calls.append(self))
    REPL(project_path=tmp_path, skip_history=True)
    assert len(calls) == 1


@pytest.mark.parametrize("value", ["", "interactive", "ungoverned", "local"])
def test_other_mode_values_do_not_enforce(
    atlas_connected: None, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    from seeknal.integrations.atlas_governance import create_governance_gate_from_env

    monkeypatch.setenv("ATLAS_ASK_MODE", value)
    monkeypatch.setenv("ATLAS_RUNTIME_MODE", value)
    assert create_governance_gate_from_env() is None
