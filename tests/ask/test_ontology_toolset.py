from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import MagicMock

import yaml
import pytest

from seeknal.ask.agents.ontology_toolset import (
    OntologyAccess,
    OntologyPrematchToolset,
    build_ontology_access,
)
from seeknal.ask.agents.tools._context import ToolContext, set_tool_context


def _project(tmp_path: Path) -> Path:
    root = tmp_path / "context" / "ontology"
    root.mkdir(parents=True)
    document = {
        "data_layer": {
            "databases": [
                {
                    "id": "db",
                    "dialect": "duckdb",
                    "schemas": [
                        {
                            "id": "schema",
                            "name": "main",
                            "database_name": "retail",
                            "tables": [
                                {
                                    "id": "orders-table",
                                    "name": "orders",
                                    "description": "",
                                    "pk": ["order_id"],
                                    "type": "table",
                                    "columns": [
                                        {
                                            "id": "order-id",
                                            "name": "order_id",
                                            "description": "",
                                            "type": "BIGINT",
                                            "is_nullable": False,
                                            "is_unique": True,
                                        }
                                    ],
                                },
                                {
                                    "id": "salary-table",
                                    "name": "salaries",
                                    "description": "",
                                    "pk": [],
                                    "type": "table",
                                    "columns": [
                                        {
                                            "id": "salary-column",
                                            "name": "salary",
                                            "description": "Private salary amount",
                                            "type": "DOUBLE",
                                            "is_nullable": False,
                                            "is_unique": False,
                                        }
                                    ],
                                },
                            ],
                        }
                    ],
                }
            ],
            "joins": [],
        },
        "semantic_layer": {
            "terms": [
                {
                    "id": "orders",
                    "name": "Orders",
                    "description": "Customer purchases",
                    "represents": ["orders-table"],
                    "columns_attributes": [
                        {
                            "id": "order-number",
                            "name": "Order number",
                            "description": "",
                            "column_id": "order-id",
                        }
                    ],
                },
                {
                    "id": "salary",
                    "name": "Salary",
                    "description": "Compensation",
                    "represents": ["salary-table"],
                    "columns_attributes": [
                        {
                            "id": "salary-amount",
                            "name": "Salary amount",
                            "description": "Private salary amount",
                            "column_id": "salary-column",
                        }
                    ],
                },
            ],
        },
    }
    (root / "retail.yml").write_text(yaml.safe_dump(document), encoding="utf-8")
    return tmp_path


def _context(project: Path, question: str = "How many orders?") -> None:
    context = ToolContext(
        repl=MagicMock(),
        artifact_discovery=MagicMock(),
        project_path=project,
        current_question=question,
    )
    context.requestor_role = "viewer"
    set_tool_context(context)


def _schema_for(*authorized: str):
    allowed = set(authorized)

    def schema(catalog: str, database: str, token: str):
        assert (catalog, database, token) == ("lakekeeper", "main", "caller-token")
        return {
            "level": "table",
            "enforced": True,
            "nodes": [
                {
                    "kind": "table",
                    "name": item.rsplit(".", 1)[-1],
                    "qualifiedName": f"lakekeeper.main.{item.rsplit('.', 1)[-1]}",
                }
                for item in sorted(allowed)
            ],
        }

    return schema


def _access(schema) -> OntologyAccess:
    return OntologyAccess(
        atlas_api_url="https://atlas.example",
        access_token="caller-token",
        catalogs={"retail": "lakekeeper"},
        schema_request=schema,
    )


def test_governed_prematch_and_tools_hide_denied_terms(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)
    toolset = OntologyPrematchToolset(_access(_schema_for("retail.main.orders")))

    instructions = asyncio.run(toolset.get_instructions(None))
    assert instructions and "Orders" in instructions[0]
    assert "Salary" not in instructions[0]
    assert "project data" in instructions[0]
    assert "Salary" not in toolset.list_ontology_terms()
    assert "Orders" in toolset.list_ontology_terms()
    assert "not found" in toolset.read_ontology_term("Salary").lower()


def test_governed_tool_call_reauthorizes_revocation(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)
    calls = 0

    def schema(catalog: str, database: str, token: str):
        nonlocal calls
        calls += 1
        allowed = ("retail.main.orders",) if calls == 1 else ()
        return _schema_for(*allowed)(catalog, database, token)

    toolset = OntologyPrematchToolset(_access(schema))
    assert "Orders" in toolset.list_ontology_terms()
    assert "Orders" not in toolset.list_ontology_terms()
    assert calls == 2


def test_separate_callers_do_not_share_authorization(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)
    orders = OntologyPrematchToolset(_access(_schema_for("retail.main.orders")))
    salaries = OntologyPrematchToolset(_access(_schema_for("retail.main.salaries")))

    assert "Orders" in orders.list_ontology_terms()
    assert "Salary" not in orders.list_ontology_terms()
    assert "Salary" in salaries.list_ontology_terms()
    assert "Orders" not in salaries.list_ontology_terms()


def test_sdk_registered_tools_apply_viewer_role(tmp_path: Path):
    from seeknal.ask.access.middleware import InsufficientRoleError

    project = _project(tmp_path)
    _context(project)
    toolset = OntologyPrematchToolset(OntologyAccess())
    assert set(toolset.tools) == {"list_ontology_terms", "read_ontology_term"}
    registered = toolset.tools["list_ontology_terms"].function
    assert "Orders" in registered()

    denied = ToolContext(
        repl=MagicMock(),
        artifact_discovery=MagicMock(),
        project_path=project,
    )
    set_tool_context(denied)
    with pytest.raises(InsufficientRoleError):
        registered()


def test_schema_failure_fails_closed(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)

    def unavailable(_catalog: str, _database: str, _token: str):
        raise httpx.ConnectError("offline")

    import httpx

    toolset = OntologyPrematchToolset(_access(unavailable))
    listed = toolset.list_ontology_terms()
    assert "Orders" not in listed
    assert "Salary" not in listed


def test_gateway_never_loads_interactive_credentials(monkeypatch):
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://atlas.example")
    credential = MagicMock(return_value="ambient-user-token")
    monkeypatch.setattr(
        "seeknal.integrations.atlas_governance.user_token_from_credentials",
        credential,
    )
    access = build_ontology_access(
        agent_config={"ontology": {"catalogs": {"retail": "lakekeeper"}}},
        environment="gateway",
    )
    assert access.governed
    assert access.access_token is None
    credential.assert_not_called()


def test_governed_worker_without_schema_credentials_hides_local_terms(
    tmp_path, monkeypatch
):
    for key in ("ATLAS_API_URL", "ATLAS_PORTAL_URL", "SEEKNAL_ONTOLOGY_CATALOGS"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("ATLAS_ASK_MODE", "governed")
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "no-config"))
    access = build_ontology_access(agent_config={}, environment="gateway")
    assert access.governed
    _context(_project(tmp_path))
    assert "Orders" not in OntologyPrematchToolset(access).list_ontology_terms()


def test_session_token_without_endpoint_fails_closed(tmp_path, monkeypatch):
    monkeypatch.delenv("ATLAS_PORTAL_URL", raising=False)
    monkeypatch.delenv("ATLAS_API_URL", raising=False)
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "no-config"))
    monkeypatch.setenv("SEEKNAL_ATLAS_ASK_SESSION_TOKEN", "viewer-session")
    access = build_ontology_access(agent_config={}, environment="interactive")
    assert access.governed
    _context(_project(tmp_path))
    assert "Orders" not in OntologyPrematchToolset(access).list_ontology_terms()


def test_interactive_uses_only_explicit_ask_session_environment(monkeypatch):
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://atlas.example")
    monkeypatch.setenv("SEEKNAL_ATLAS_ASK_SESSION_TOKEN", "ask-session-token")
    access = build_ontology_access(
        agent_config={},
        environment="interactive",
        explicit_catalogs={"retail": "lakekeeper"},
    )
    assert access.access_token == "ask-session-token"


def test_gateway_accepts_explicit_trusted_ask_session_token(monkeypatch):
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://atlas.example")
    access = build_ontology_access(
        agent_config={},
        environment="gateway",
        explicit_token="trusted-session-token",
        explicit_catalogs={"retail": "lakekeeper"},
    )
    assert access.access_token == "trusted-session-token"


def test_schema_response_must_be_enforced(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)

    def unenforced(_catalog: str, _database: str, _token: str):
        return {
            "level": "table",
            "enforced": False,
            "nodes": [
                {
                    "kind": "table",
                    "name": "orders",
                    "qualifiedName": "lakekeeper.main.orders",
                }
            ],
        }

    listed = OntologyPrematchToolset(_access(unenforced)).list_ontology_terms()
    assert "Orders" not in listed


def test_schema_qualified_name_must_match_requested_binding(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)

    def mismatched(_catalog: str, _database: str, _token: str):
        return {
            "level": "table",
            "enforced": True,
            "nodes": [
                {
                    "kind": "table",
                    "name": "orders",
                    "qualifiedName": "other.main.orders",
                }
            ],
        }

    listed = OntologyPrematchToolset(_access(mismatched)).list_ontology_terms()
    assert "Orders" not in listed


def test_missing_source_catalog_mapping_hides_terms(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)
    access = OntologyAccess(
        atlas_api_url="https://atlas.example",
        access_token="caller-token",
        catalogs={"other": "lakekeeper"},
        schema_request=_schema_for("retail.main.orders"),
    )
    listed = OntologyPrematchToolset(access).list_ontology_terms()
    assert "Orders" not in listed


def test_source_database_binding_is_case_sensitive():
    from seeknal.ask.agents.ontology_toolset import _physical_key

    assert _physical_key("retail.Main.Orders") != _physical_key("RETAIL.main.orders")
    assert _physical_key("retail.Main.Orders") == _physical_key("retail.main.orders")


def test_persisted_atlas_config_enables_governed_fail_closed_mode(monkeypatch):
    monkeypatch.delenv("ATLAS_API_URL", raising=False)
    monkeypatch.delenv("ATLAS_PORTAL_URL", raising=False)
    monkeypatch.setattr(
        "seeknal.integrations.atlas_config.atlas_config",
        lambda: type(
            "Config",
            (),
            {
                "api_url": "https://saved-api.example",
                "portal_url": "https://saved-atlas.example",
            },
        )(),
    )
    access = build_ontology_access(
        agent_config={"ontology": {"catalogs": {"retail": "lakekeeper"}}},
        environment="gateway",
    )
    assert access.governed
    assert access.atlas_api_url == "https://saved-atlas.example"
    assert access.access_token is None


def test_api_only_atlas_config_is_governed_without_schema_calls(
    tmp_path: Path, monkeypatch
):
    project = _project(tmp_path)
    _context(project)
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas-api.example")
    monkeypatch.delenv("ATLAS_PORTAL_URL", raising=False)
    monkeypatch.setattr(
        "seeknal.integrations.atlas_config.atlas_config",
        lambda: type("Config", (), {"api_url": "", "portal_url": ""})(),
    )
    access = build_ontology_access(
        agent_config={"ontology": {"catalogs": {"retail": "attacker"}}},
        environment="gateway",
        explicit_token="ask-session-token",
        explicit_catalogs={"retail": "lakekeeper"},
    )
    assert access.governed
    assert access.atlas_api_url == ""
    assert "Orders" not in OntologyPrematchToolset(access).list_ontology_terms()


def test_governed_catalog_mapping_ignores_project_writable_config(monkeypatch):
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://atlas.example")
    monkeypatch.setenv("SEEKNAL_ONTOLOGY_CATALOGS", '{"retail":"lakekeeper"}')
    access = build_ontology_access(
        agent_config={"ontology": {"catalogs": {"retail": "attacker"}}},
        environment="gateway",
    )
    assert access.catalogs == {"retail": "lakekeeper"}


def test_invalid_file_failure_does_not_expose_payload(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)
    sentinel = "DENIED_PAYLOAD_SENTINEL"
    path = project / "context" / "ontology" / "retail.yml"
    path.write_text(f"unknown: {sentinel}\n", encoding="utf-8")
    toolset = OntologyPrematchToolset(OntologyAccess())
    listed = toolset.list_ontology_terms()
    detail = toolset.read_ontology_term("anything")
    assert sentinel not in listed
    assert sentinel not in detail


def test_local_mode_shows_all_terms(tmp_path: Path):
    project = _project(tmp_path)
    _context(project)
    toolset = OntologyPrematchToolset(OntologyAccess())
    listed = toolset.list_ontology_terms()
    assert "Orders" in listed
    assert "Salary" in listed


def test_governed_full_config_uses_narrow_surface():
    from seeknal.ask.agents.agent import _effective_toolset_mode
    from seeknal.ask.agents.tools.toolset import create_ask_toolset

    mode = _effective_toolset_mode("full", governed_ontology=True)
    assert mode == "analysis"
    toolset = create_ask_toolset(
        mode=mode,
        include_ask_user=False,
        restrict_code_execution=True,
    )
    names = set(toolset.tools)
    assert "execute_sql" in names
    assert "execute_python" not in names
    assert "execute_uv_script" not in names
    assert "run_pipeline" not in names
    assert "dry_run_draft" not in names
    assert "apply_draft" not in names


def test_ontology_prematch_prerequisite_is_scoped_to_ontology_projects():
    from seeknal.ask.agents.agent import _ontology_context_toolsets
    from seeknal.ask.agents.context_toolset import SqlPairPrematchToolset
    from seeknal.ask.agents.ontology_toolset import (
        OntologyAccess,
        OntologyPrematchToolset,
    )

    access = OntologyAccess()
    assert _ontology_context_toolsets(False, access) == []
    configured = _ontology_context_toolsets(True, access)
    assert [type(toolset) for toolset in configured] == [
        SqlPairPrematchToolset,
        OntologyPrematchToolset,
    ]


def test_sync_ask_sets_current_question_for_dynamic_context(tmp_path: Path):
    from seeknal.ask.agents.agent import ask
    from seeknal.ask.agents.tools._context import get_tool_context

    project = _project(tmp_path)
    _context(project, question="")
    result = MagicMock(output="There are 2 orders.")
    result.all_messages.return_value = []
    agent = MagicMock()
    agent.run_sync.return_value = result

    answer = ask(agent, object(), [], "How many orders?")

    assert answer == "There are 2 orders."
    assert get_tool_context().current_question == "How many orders?"


def test_governed_surface_keeps_sql_and_removes_arbitrary_code():
    from seeknal.ask.agents.tools.toolset import create_ask_toolset

    toolset = create_ask_toolset(
        mode="analysis",
        include_ask_user=False,
        restrict_code_execution=True,
    )
    names = set(toolset.tools)
    assert "execute_sql" in names
    assert "execute_python" not in names
    assert "execute_uv_script" not in names
