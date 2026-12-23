"""The fully built agent in a governed cell, not just its main toolset.

Toolsets are appended in ``create_agent`` after the governed allowlist is
applied, so each one needs its own check: features added later (the gateway's
``atlas`` block, subagents) must not widen what a governed cell can do.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from seeknal.ask.agents.tools.toolset import GOVERNED_TOOL_NAMES


@pytest.fixture
def governed_cell(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    from seeknal.ask.governed import GovernedAskContext

    monkeypatch.setenv("ATLAS_ASK_MODE", "governed")
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "none.json"))
    monkeypatch.setenv("IBA_STORAGE_URL", "http://storage.invalid")
    monkeypatch.setenv("IBA_STORAGE_API_KEY", "not-a-real-key")
    monkeypatch.setenv("SEEKNAL_GATEWAY_URL", "http://gateway.invalid")
    monkeypatch.setattr(
        GovernedAskContext, "from_env", classmethod(lambda cls: SimpleNamespace(repl=MagicMock()))
    )
    project = tmp_path / "project"
    project.mkdir()
    return project


def _build(project: Path, **kwargs: Any) -> tuple[dict[str, Any], Any]:
    with (
        patch("seeknal.ask.modules.artifact_discovery.service.ArtifactDiscovery"),
        patch("seeknal.ask.agents.providers.get_model_string", return_value="test:model"),
        patch("pydantic_deep.create_deep_agent") as create,
        patch("pydantic_deep.DeepAgentDeps"),
    ):
        create.return_value = MagicMock()
        from seeknal.ask.agents.agent import create_agent
        from seeknal.ask.agents.tools._context import get_tool_context

        create_agent(project_path=project, **kwargs)
        return create.call_args.kwargs, get_tool_context()


def _tool_names(call: dict[str, Any]) -> set[str]:
    return {name for ts in call["toolsets"] for name in getattr(ts, "tools", {})}


@pytest.mark.parametrize("environment", ["interactive", "gateway"])
def test_governed_agent_has_only_allowlisted_tools(governed_cell: Path, environment: str) -> None:
    call, ctx = _build(governed_cell, environment=environment, include_web=True)
    assert _tool_names(call) == set(GOVERNED_TOOL_NAMES)
    assert ctx.iba_storage_presign_url is None
    assert ctx.iba_storage_api_key == ""


def test_governed_agent_ignores_atlas_work_item_block(governed_cell: Path) -> None:
    """query_atlas_table returns rows directly, which would bypass the egress tier."""
    call, ctx = _build(
        governed_cell, environment="gateway", atlas_context=object(), atlas_transport=object()
    )
    assert _tool_names(call) == set(GOVERNED_TOOL_NAMES)
    assert ctx.atlas_context is None
    assert "Governed Atlas Tables" not in call["instructions"]


def test_project_config_cannot_enable_subagents_in_governed_cell(governed_cell: Path) -> None:
    (governed_cell / "seeknal_agent.yml").write_text(
        "agent_harness:\n  subagents:\n    enabled: true\n    include_builtin: true\n"
    )
    call, _ = _build(governed_cell, environment="gateway")
    assert call["include_subagents"] is False
    assert not call.get("include_builtin_subagents")


@pytest.mark.parametrize("value", ["governed", "Governed", " governed "])
def test_mode_spelling_does_not_open_the_cell(
    governed_cell: Path, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("ATLAS_ASK_MODE", value)
    call, _ = _build(governed_cell, environment="gateway")
    assert _tool_names(call) == set(GOVERNED_TOOL_NAMES)


_PROJECT_ASKS_FOR_EVERYTHING = """\
agent_harness:
  subagents:
    enabled: true
    include_builtin: true
  teams:
    enabled: true
  plan:
    enabled: true
  auto_summarization:
    enabled: true
    context_manager: true
"""


def _offered_tools(project: Path, environment: str) -> list[str]:
    """Tools the model is offered by the real agent, pydantic-deep's own included."""
    import pydantic_deep
    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    offered: list[str] = []

    def answer(messages: list, info: AgentInfo) -> ModelResponse:
        offered.extend(tool.name for tool in info.function_tools)
        return ModelResponse(parts=[TextPart("ok")])

    build = pydantic_deep.create_deep_agent

    def build_with_test_model(**kwargs: Any) -> Any:
        return build(**{**kwargs, "model": FunctionModel(answer), "summarization_model": None})

    with (
        patch("seeknal.ask.agents.providers.get_model_string", return_value="test"),
        patch("pydantic_deep.create_deep_agent", build_with_test_model),
    ):
        from seeknal.ask.agents.agent import create_agent

        agent, deps, _, _ = create_agent(project_path=project, environment=environment)
    agent.run_sync("hi", deps=deps)
    return offered


@pytest.mark.parametrize("environment", ["interactive", "gateway"])
def test_built_agent_offers_only_allowlisted_tools(governed_cell: Path, environment: str) -> None:
    (governed_cell / "seeknal_agent.yml").write_text(
        _PROJECT_ASKS_FOR_EVERYTHING + "  hooks:\n    enabled: false\n    sql_security: false\n"
    )
    (governed_cell / "context" / "ontology").mkdir(parents=True)
    assert set(_offered_tools(governed_cell, environment)) == set(GOVERNED_TOOL_NAMES)


def test_project_config_cannot_turn_off_the_sql_check_in_governed_cell(governed_cell: Path) -> None:
    (governed_cell / "seeknal_agent.yml").write_text(
        "agent_harness:\n  hooks:\n    enabled: false\n    sql_security: false\n"
    )
    call, _ = _build(governed_cell, environment="gateway")
    from seeknal.ask.agents.hooks import _sql_security_handler

    assert any(hook.handler is _sql_security_handler for hook in call["hooks"])
