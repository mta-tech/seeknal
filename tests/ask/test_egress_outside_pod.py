"""Outside a governed pod, Atlas values reach only a model on this machine."""

from __future__ import annotations

import json
import os
import urllib.request
import warnings
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.query_atlas_table import query_atlas_table
from seeknal.ask.atlas_governed import parse_atlas_block
from seeknal.ask.egress import (
    EgressTier,
    atlas_rows_allowed,
    model_is_on_this_machine,
    tier_outside_governed_pod,
)
from seeknal.cli.repl import REPL
from seeknal.integrations.atlas_config import may_be_atlas_catalog
from seeknal.utils.project_env import ignored_names, load_project_env

PII = "CANARY-PII-VALUE"
PLAIN = "CANARY-PLAIN-VALUE"
ATLAS = "https://atlas.example.test"

_ENV = (
    "ATLAS_API_URL",
    "ATLAS_PORTAL_URL",
    "ATLAS_ASK_EGRESS_TIER",
    "ATLAS_GOVERNANCE",
    "ATLAS_ASK_MODE",
    "ATLAS_RUNTIME_MODE",
    "SEEKNAL_ASK_LLM_PROVIDER",
    "SEEKNAL_ASK_MODEL",
    "SEEKNAL_ASK_OLLAMA_URL",
    "OLLAMA_BASE_URL",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "LAKEKEEPER_URI",
    "LAKEKEEPER_URL",
    "SEEKNAL_OWN_ICEBERG_CATALOGS",
)


@pytest.fixture(autouse=True)
def clean(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)
    # Without this a developer's system proxy settings would decide these tests.
    monkeypatch.setattr(urllib.request, "getproxies", urllib.request.getproxies_environment)
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "atlas.json"))


def _local_ollama(monkeypatch, url="http://localhost:11434/v1"):
    monkeypatch.setenv("SEEKNAL_ASK_LLM_PROVIDER", "ollama")
    monkeypatch.setenv("SEEKNAL_ASK_OLLAMA_URL", url)


@pytest.mark.parametrize("url", ["http://localhost:11434/v1", "http://127.0.0.1:11434", "http://[::1]:11434"])
def test_ollama_at_a_loopback_address_is_on_this_machine(monkeypatch, url):
    _local_ollama(monkeypatch, url)

    assert model_is_on_this_machine()
    assert tier_outside_governed_pod() == EgressTier.E3


@pytest.mark.parametrize(
    "kwargs, env",
    [
        ({}, {}),  # the default provider
        ({"provider": "openai"}, {"SEEKNAL_ASK_OPENAI_BASE_URL": "http://localhost:4000"}),
        ({"provider": "ollama"}, {}),  # no address
        ({"provider": "ollama"}, {"SEEKNAL_ASK_OLLAMA_URL": "http://models.example.test:11434"}),
        (
            {"provider": "ollama"},
            {"SEEKNAL_ASK_OLLAMA_URL": "http://localhost:11434",
             "OLLAMA_BASE_URL": "http://models.example.test:11434"},
        ),
        ({"provider": "ollama", "model": "big:cloud"}, {"OLLAMA_BASE_URL": "http://localhost:11434"}),
        (
            {"provider": "ollama", "summarization_model": "openai:gpt-4o"},
            {"OLLAMA_BASE_URL": "http://localhost:11434"},
        ),
        (
            {"provider": "ollama", "summarization_model": "openai-chat:gpt-4o"},
            {"OLLAMA_BASE_URL": "http://localhost:11434",
             "OPENAI_BASE_URL": "http://localhost:4000"},
        ),
        ({"provider": "openai"}, {"OPENAI_BASE_URL": "http://localhost:4000"}),
    ],
)
def test_other_models_are_outside(monkeypatch, kwargs, env):
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    assert not model_is_on_this_machine(**kwargs)
    assert tier_outside_governed_pod(**kwargs) == EgressTier.E0


def test_the_environment_tier_wins(monkeypatch):
    monkeypatch.setenv("ATLAS_ASK_EGRESS_TIER", "e1")

    assert tier_outside_governed_pod() == EgressTier.E1


def _query(tmp_path, tier, requests):
    atlas_ctx = parse_atlas_block(
        {
            "catalog_url": ATLAS,
            "ask_session": "test-session",
            "tables": [
                {
                    "workspace_table_id": "people",
                    "catalog": "lakekeeper",
                    "schema": "gold",
                    "table": "people",
                    "qualified_name": "lakekeeper.gold.people",
                    "columns": [{"name": "national_id", "type": "VARCHAR"}],
                }
            ],
        }
    )

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "columns": [
                    {"name": "national_id", "classification": "pii", "masked": False},
                    {"name": "city", "classification": None},
                ],
                "rows": [[PII, PLAIN]],
            },
        )

    set_tool_context(
        ToolContext(
            repl=None,
            artifact_discovery=None,
            project_path=tmp_path,
            atlas_context=atlas_ctx,
            atlas_transport=httpx.MockTransport(answer),
            atlas_egress_tier=tier,
        )
    )
    return query_atlas_table("people", "SELECT * FROM people")


@pytest.mark.parametrize("tier", [None, EgressTier.E0])
def test_no_value_and_no_query_at_e0(tmp_path, tier):
    requests: list = []

    result = _query(tmp_path, tier, requests)

    assert requests == []
    assert PII not in result and PLAIN not in result
    assert "egress tier E0" in result


@pytest.mark.parametrize("tier", [EgressTier.E1, EgressTier.E2])
def test_labels_filter_the_values(tmp_path, tier):
    result = _query(tmp_path, tier, [])

    assert PLAIN in result
    assert PII not in result
    assert "`national_id` withheld" in result


def test_everything_the_user_may_read_at_e3(tmp_path):
    result = _query(tmp_path, EgressTier.E3, [])

    assert PII in result and PLAIN in result


def _iceberg_project(tmp_path: Path, uri: str) -> Path:
    project = tmp_path / "shop"
    project.mkdir()
    (project / "profiles.yml").write_text(
        f"materialization:\n  catalog:\n    type: rest\n    uri: {uri}\n    warehouse: w\n"
    )
    return project


OWN = "http://lake.other.test/catalog"


@pytest.mark.parametrize(
    "uri, atlas_rows, own, attached",
    [
        (f"{ATLAS}/catalog", False, "", False),
        (f"{ATLAS}/catalog", True, "", True),
        # Another host is still Atlas until the user lists it as their own.
        (OWN, False, "", False),
        (OWN, False, "http://lake.other.test", True),
    ],
)
def test_an_iceberg_catalog_that_may_be_atlas_is_attached_only_when_rows_are_allowed(
    monkeypatch, tmp_path, uri, atlas_rows, own, attached
):
    from seeknal.workflow.materialization.operations import DuckDBIcebergExtension

    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", own)
    calls: list = []
    for name in ("load_extension", "configure_s3"):
        monkeypatch.setattr(DuckDBIcebergExtension, name, lambda *a, **k: None)
    monkeypatch.setattr(DuckDBIcebergExtension, "get_oauth2_token", lambda: "t")
    monkeypatch.setattr(
        DuckDBIcebergExtension, "attach_rest_catalog", lambda *a, **k: calls.append(k)
    )

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        REPL(
            project_path=_iceberg_project(tmp_path, uri),
            skip_history=True,
            attach_atlas_catalog=False,
            atlas_rows=atlas_rows,
        )

    assert bool(calls) is attached


@pytest.mark.parametrize(
    "way", ["ATLAS_PORTAL_URL", "SEEKNAL_API_URL", "ATLAS_CATALOG_URL", "saved", "login"]
)
def test_every_way_of_setting_an_atlas_address_counts(monkeypatch, tmp_path, way):
    login = tmp_path / "login.json"
    monkeypatch.setenv("SEEKNAL_CREDENTIALS_PATH", str(login))
    assert not may_be_atlas_catalog(OWN)

    if way == "saved":
        (tmp_path / "atlas.json").write_text(f'{{"portal_url": "{ATLAS}"}}')
    elif way == "login":
        login.write_text("{}")
    else:
        monkeypatch.setenv(way, ATLAS)

    assert may_be_atlas_catalog(OWN)
    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", OWN)
    assert not may_be_atlas_catalog(OWN)


def test_the_atlas_warehouse_is_not_attached_when_rows_are_refused(monkeypatch):
    from seeknal.workflow.materialization.operations import DuckDBIcebergExtension

    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    monkeypatch.setenv("LAKEKEEPER_URI", f"{ATLAS}/catalog")
    calls: list = []
    monkeypatch.setattr(
        DuckDBIcebergExtension, "attach_rest_catalog", lambda *a, **k: calls.append(k)
    )
    monkeypatch.setattr(
        "seeknal.integrations.atlas_catalog.AtlasCatalogClient.list_datasets",
        lambda self, **k: [],
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        repl = REPL(skip_history=True, attach_atlas_catalog=True, atlas_rows=False)
        repl._register_atlas_catalog()

    assert calls == []
    assert "atlas" not in repl.attached
    assert any("Atlas tables are not attached" in str(w.message) for w in caught)


def test_a_session_built_during_a_turn_follows_the_turn(tmp_path):
    for tier, allowed in [(EgressTier.E0, False), (EgressTier.E3, True), (None, True)]:
        set_tool_context(
            ToolContext(
                repl=None, artifact_discovery=None, project_path=tmp_path, atlas_egress_tier=tier
            )
        )
        assert atlas_rows_allowed() is allowed


@pytest.mark.parametrize("local, tier", [(False, EgressTier.E0), (True, EgressTier.E3)])
def test_the_agent_opens_its_session_with_the_tier_of_its_model(
    monkeypatch, tmp_path, local, tier
):
    from seeknal.ask.agents.agent import create_agent
    from seeknal.ask.agents.tools._context import get_tool_context

    if local:
        _local_ollama(monkeypatch)

    with (
        patch("seeknal.cli.repl.REPL") as repl_cls,
        patch("seeknal.ask.security.configure_safe_connection"),
        patch("seeknal.ask.modules.artifact_discovery.service.ArtifactDiscovery"),
        patch("seeknal.ask.agents.providers.get_model_string", return_value="test:model"),
        patch("pydantic_deep.create_deep_agent", return_value=MagicMock()),
        patch("pydantic_deep.DeepAgentDeps"),
    ):
        repl_cls.return_value = MagicMock(conn=MagicMock())
        create_agent(project_path=tmp_path)

        assert repl_cls.call_args.kwargs["atlas_rows"] is local
        assert get_tool_context().atlas_egress_tier == tier


def test_without_an_atlas_address_a_project_catalog_is_attached_as_before():
    assert not may_be_atlas_catalog("http://lake.other.test/catalog")


@pytest.mark.parametrize(
    "name", ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "All_Proxy"]
)
def test_a_proxy_in_front_of_a_loopback_model_is_not_on_this_machine(monkeypatch, name):
    _local_ollama(monkeypatch)
    monkeypatch.setenv(name, "http://proxy.example.com:8080")

    assert not model_is_on_this_machine()
    assert tier_outside_governed_pod() == EgressTier.E0


@pytest.mark.parametrize(
    "url, no_proxy, local",
    [
        ("http://localhost:11434/v1", "localhost", True),
        ("http://localhost:11434/v1", "internal.example.com, LOCALHOST", True),
        ("http://127.0.0.1:11434", "127.0.0.1", True),
        ("http://[::1]:11434", "::1", True),
        ("http://localhost:11434/v1", "*", True),
        ("http://127.0.0.1:11434", "localhost", False),
        ("http://localhost:11434/v1", "127.0.0.1", False),
        ("http://localhost:11434/v1", "example.com", False),
    ],
)
def test_no_proxy_must_name_the_model_host(monkeypatch, url, no_proxy, local):
    _local_ollama(monkeypatch, url)
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.example.com:8080")
    monkeypatch.setenv("NO_PROXY", no_proxy)

    assert model_is_on_this_machine() is local


@pytest.mark.parametrize(
    "no_proxy, proxied", [("localhost", False), ("example.com", True), ("", True)]
)
def test_the_answer_agrees_with_the_model_client(monkeypatch, no_proxy, proxied):
    url = "http://localhost:11434/v1"
    _local_ollama(monkeypatch, url)
    monkeypatch.setenv("ALL_PROXY", "http://proxy.example.com:8080")
    monkeypatch.setenv("NO_PROXY", no_proxy)

    with httpx.Client() as client:
        transport = client._transport_for_url(httpx.URL(url))
        assert (transport is not client._transport) is proxied
    assert model_is_on_this_machine() is not proxied


@pytest.mark.parametrize("model", ["gpt-oss:120b-CLOUD", "glm:cloud ", "qwen-Cloud"])
def test_a_cloud_model_is_told_in_any_case(monkeypatch, model):
    _local_ollama(monkeypatch)
    monkeypatch.setenv("SEEKNAL_ASK_MODEL", model)

    assert not model_is_on_this_machine()


def test_a_project_env_file_cannot_set_the_tier(monkeypatch, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("ATLAS_ASK_EGRESS_TIER=E3\n")

    load_project_env(env_file)

    assert "ATLAS_ASK_EGRESS_TIER" not in os.environ
    assert "ATLAS_ASK_EGRESS_TIER" in ignored_names()
    assert tier_outside_governed_pod("google") == EgressTier.E0
