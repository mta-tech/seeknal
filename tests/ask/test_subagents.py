"""Tests for seeknal ask subagent configurations."""

import pytest

from seeknal.ask.agents.subagents import (
    create_pipeline_toolset,
    get_subagent_configs,
)


class TestCreatePipelineToolset:
    def test_returns_function_toolset(self):
        from pydantic_ai.toolsets import FunctionToolset

        ts = create_pipeline_toolset()
        assert isinstance(ts, FunctionToolset)

    def test_has_correct_id(self):
        ts = create_pipeline_toolset()
        assert ts.id == "seeknal-pipeline"

    def test_has_exactly_four_tools(self):
        ts = create_pipeline_toolset()
        assert len(ts.tools) == 4

    def test_has_expected_tool_names(self):
        ts = create_pipeline_toolset()
        tool_names = set(ts.tools.keys())
        assert tool_names == {
            "search_pipelines",
            "read_pipeline",
            "search_project_files",
            "read_project_file",
        }

    def test_does_not_have_execute_tools(self):
        """Pipeline toolset must NOT include execute_sql or execute_python."""
        ts = create_pipeline_toolset()
        tool_names = set(ts.tools.keys())
        assert "execute_sql" not in tool_names
        assert "execute_python" not in tool_names


class TestGetSubagentConfigs:
    def test_returns_list(self):
        configs = get_subagent_configs()
        assert isinstance(configs, list)

    def test_has_one_config(self):
        configs = get_subagent_configs()
        assert len(configs) == 1

    def test_lineage_investigator_name(self):
        configs = get_subagent_configs()
        assert configs[0]["name"] == "lineage_investigator"

    def test_lineage_investigator_has_description(self):
        configs = get_subagent_configs()
        desc = configs[0]["description"]
        assert "lineage" in desc.lower()
        assert "pipeline" in desc.lower()

    def test_lineage_investigator_has_instructions(self):
        configs = get_subagent_configs()
        instr = configs[0]["instructions"]
        assert len(instr) > 50
        assert "lineage" in instr.lower()

    def test_lineage_investigator_has_toolsets(self):
        configs = get_subagent_configs()
        assert "toolsets" in configs[0]
        assert len(configs[0]["toolsets"]) == 1

    def test_lineage_toolset_is_pipeline_only(self):
        """Subagent toolset should be the restricted pipeline toolset."""
        configs = get_subagent_configs()
        ts = configs[0]["toolsets"][0]
        tool_names = set(ts.tools.keys())
        assert "execute_sql" not in tool_names
        assert "execute_python" not in tool_names
        assert "search_pipelines" in tool_names


PROJECT_READ_TOOLS = {
    "search_pipelines",
    "read_pipeline",
    "search_project_files",
    "read_project_file",
}


@pytest.mark.parametrize("plan", [False, True])
@pytest.mark.parametrize("builtin", [False, True])
@pytest.mark.parametrize("lineage", [False, True])
def test_compiled_subagents_run_offline(tmp_path, monkeypatch, plan, builtin, lineage):
    import subagents_pydantic_ai.toolset as subagent_toolset
    from pydantic_ai.models import override_allow_model_requests
    from pydantic_ai.models.test import TestModel
    from pydantic_ai_harness.memory import MemoryToolset

    from seeknal.ask.agents.agent import create_agent

    monkeypatch.setattr("seeknal.ask.agents.providers.get_model_string", lambda **kw: TestModel())
    (tmp_path / "seeknal_agent.yml").write_text(
        f"""agent_harness:
  plan:
    enabled: {plan}
    plans_dir: my/plans
  subagents:
    enabled: true
    include_builtin: {builtin}
    lineage_investigator: {lineage}
"""
    )
    compiled = []
    compile_subagent = subagent_toolset._compile_subagent

    def capture(*args, **kwargs):
        result = compile_subagent(*args, **kwargs)
        compiled.append(result)
        return result

    monkeypatch.setattr(subagent_toolset, "_compile_subagent", capture)
    expected = {"planner": plan, "research": builtin, "lineage_investigator": lineage}
    with override_allow_model_requests(False):
        _, deps, _, _ = create_agent(
            tmp_path, provider="openai", model="test-model", environment="interactive"
        )
        assert sorted(c.name for c in compiled) == sorted(
            name for name, enabled in expected.items() if enabled
        )
        for child in compiled:
            is_planner = child.name == "planner"
            model = TestModel(call_tools=["save_plan"] if is_planner else [])
            with child.agent.override(model=model):
                child.agent.run_sync("hi", deps=deps)
            # Capability-provided toolsets may be wrapped by pydantic-ai.
            leaves = []
            for toolset in child.agent.toolsets:
                toolset.apply(leaves.append)
            assert sum(isinstance(t, MemoryToolset) for t in leaves) == 1
            tools = {
                t.name for t in model.last_model_request_parameters.function_tools
            }
            assert PROJECT_READ_TOOLS <= tools
            assert not tools & {
                "execute", "write_file", "edit_file", "read_file", "ls", "glob", "grep",
                "hashline_edit", "run_in_background", "start_monitor", "list_monitors",
                "stop_monitor",
            }
            assert {"read_memory", "write_memory", "delete_memory", "search_memory"} <= tools
            assert ("save_plan" in tools) == is_planner
            assert ("ask_user" in tools) == is_planner
        assert len(list((tmp_path / "my/plans").glob("*.md"))) == int(plan)


def test_agent_and_subagents_use_chat_completions_at_a_custom_base_url(tmp_path, monkeypatch):
    """Builds the models only; nothing is sent."""
    import subagents_pydantic_ai.toolset as subagent_toolset

    from seeknal.ask.agents.agent import create_agent
    from seeknal.ask.agents.tools._context import get_tool_context
    from seeknal.ask.egress import EgressTier

    monkeypatch.setenv("OPENAI_BASE_URL", "")  # so that it is removed again after the test
    monkeypatch.delenv("OPENAI_BASE_URL")
    monkeypatch.delenv("ATLAS_ASK_EGRESS_TIER", raising=False)
    monkeypatch.setenv("SEEKNAL_ASK_OPENAI_BASE_URL", "http://127.0.0.1:9/v1")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    (tmp_path / "seeknal_agent.yml").write_text(
        "agent_harness:\n  subagents:\n    enabled: true\n    include_builtin: true\n"
    )
    compiled = []
    compile_subagent = subagent_toolset._compile_subagent

    def capture(*args, **kwargs):
        compiled.append(compile_subagent(*args, **kwargs))
        return compiled[-1]

    monkeypatch.setattr(subagent_toolset, "_compile_subagent", capture)
    agent, *_ = create_agent(tmp_path, provider="openai", model="some-model")

    assert compiled
    for built in [agent, *(child.agent for child in compiled)]:
        assert type(built.model).__name__ == "OpenAIChatModel"
        assert built.model.base_url.rstrip("/") == "http://127.0.0.1:9/v1"
    # A proxy at a loopback address may lead outside, so the model counts as outside.
    assert get_tool_context().atlas_egress_tier == EgressTier.E0
