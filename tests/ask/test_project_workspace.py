"""Exercise the assembled Ask agent against disk without a provider."""

import warnings

import pytest
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import FunctionModel
from pydantic_ai.models.test import TestModel

from seeknal.ask.agents.agent import create_agent


@pytest.fixture
def build(tmp_path, monkeypatch):
    def make(model):
        monkeypatch.setattr("seeknal.ask.agents.providers.get_model_string", lambda **kw: model)
        agent, deps, *_ = create_agent(tmp_path, environment="gateway")
        return agent, deps
    return make


def test_project_context_and_persistent_memory(tmp_path, build):
    (tmp_path / "SEEKNAL_ASK.md").write_text("project-marker-123")
    seen = []

    def respond(messages, info):
        seen.append(info)
        if len(seen) == 1:
            return ModelResponse(parts=[ToolCallPart("write_memory", {"content": "disk-marker"})])
        return ModelResponse(parts=[TextPart("done")])

    agent, deps = build(FunctionModel(respond))
    agent.run_sync("remember", deps=deps)
    assert "project-marker-123" in seen[0].instructions
    assert "disk-marker" in (tmp_path / ".seeknal/ask_memory/main/MEMORY.md").read_text()
    tools = {t.name for t in seen[0].function_tools}
    assert not tools & {"execute", "run_in_background", "start_monitor", "list_monitors",
                        "stop_monitor", "spawn_team", "search_conversation_history",
                        "run_skill_script", "read_file", "write_file", "hashline_edit"}


@pytest.mark.parametrize("target", ["../outside", "profiles.yml", ".env"])
async def test_workspace_blocks_reads_and_writes(tmp_path, target):
    from seeknal.ask.agents.workspace import ProjectWorkspace

    workspace = ProjectWorkspace(tmp_path).get_workspace(None, ref=None)
    (tmp_path / "alias.md").symlink_to(target)
    for path in [target, "alias.md", str(tmp_path / target)]:
        with pytest.raises(PermissionError):
            await workspace.read_bytes(path)
        with pytest.raises(PermissionError):
            await workspace.write_bytes(path, b"no")


def test_empty_skill_directories(build, monkeypatch):
    monkeypatch.setattr("seeknal.ask.agents.agent._resolve_skill_directories", lambda _: [])
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="Default skills directory.*")
        agent, deps = build(TestModel(call_tools=[]))
        agent.run_sync("hi", deps=deps)


def test_team_member_tools(tmp_path, build):
    (tmp_path / "seeknal_agent.yml").write_text("agent_harness:\n  teams:\n    enabled: true\n")
    calls = []

    def respond(messages, info):
        calls.append(info)
        if len(calls) == 1:
            return ModelResponse(parts=[ToolCallPart("spawn_team", {
                "team_name": "test", "members": [{"name": "member", "role": "analyst",
                "description": "Analyze", "instructions": "Analyze"}],
            })])
        return ModelResponse(parts=[TextPart("done")])

    agent, deps = build(FunctionModel(respond))
    agent.run_sync("spawn", deps=deps)
    delegates = next(t for t in agent.toolsets if t.id == "deep-subagents")
    member = delegates.registry.get("member")
    model = TestModel(call_tools=[])
    with member.override(model=model):
        member.run_sync("hi", deps=deps)
    tools = {t.name for t in model.last_model_request_parameters.function_tools}
    # Members read the project like research does, and nothing more.
    assert {"search_pipelines", "read_pipeline", "search_project_files",
            "read_project_file", "read_memory", "write_memory"} <= tools
    forbidden = {"execute", "run_in_background", "read_file", "write_file", "edit_file",
                 "ls", "glob", "grep", "hashline_edit", "run_skill_script", "spawn_team"}
    assert not tools & forbidden
    assert not any("monitor" in name for name in tools)
    # The lead still sees the subagents it can delegate to.
    assert "lineage_investigator" in calls[0].instructions


def test_domain_tools_block_sensitive_and_external_paths(tmp_path, build):
    from seeknal.ask.agents.tools.list_context_files import list_context_files
    from seeknal.ask.agents.tools.list_sql_pairs import list_sql_pairs
    from seeknal.ask.agents.tools.read_ask_test import read_ask_test
    from seeknal.ask.agents.tools.read_project_file import read_project_file
    from seeknal.ask.agents.tools.read_sql_pair import read_sql_pair
    from seeknal.ask.agents.tools.write_project_file import write_project_file

    build(TestModel(call_tools=[]))
    pairs = tmp_path / "context/sql_pairs"
    pairs.mkdir(parents=True)
    outside = tmp_path.parent / (tmp_path.name + "-outside.yml")
    for target in [tmp_path / "profiles.yml", outside]:
        target.write_text("description: forbidden-marker")
        alias = pairs / "alias.yml"
        alias.symlink_to(target)
        for read in [read_project_file, read_sql_pair, read_ask_test]:
            assert "forbidden-marker" not in read("context/sql_pairs/alias.yml")
            assert "forbidden-marker" not in read("profiles.yml")
        assert "forbidden-marker" not in list_context_files()
        assert "forbidden-marker" not in list_sql_pairs()
        assert "Error:" in write_project_file("sql_pairs/alias.yml", "replacement")
        assert target.read_text() == "description: forbidden-marker"
        alias.unlink()


@pytest.mark.parametrize("name, args", [
    ("read_tabular", {"path_or_url": "sample.csv"}),
    ("write_ingested_table", {"source_path": "sample.csv", "table_name": "test", "business_key": "id"}),
    ("check_ingestion_drift", {"source_path": "sample.csv", "table_name": "test", "business_key": "id"}),
    ("profile_data", {"file_path": "sample.csv"}),
    ("extract_from_image", {"image_path": "sample.csv"}),
])
def test_local_ingestion_rejects_sensitive_files(tmp_path, build, name, args):
    (tmp_path / "profiles.yml").write_text("id\n1\n")
    (tmp_path / "sample.csv").symlink_to(tmp_path / "profiles.yml")
    calls = []

    def respond(messages, info):
        calls.append(messages[-1])
        if len(calls) == 1:
            return ModelResponse(parts=[ToolCallPart(name, args)])
        return ModelResponse(parts=[TextPart("done")])

    agent, deps = build(FunctionModel(respond))
    agent.run_sync("inspect", deps=deps)
    assert "sensitive configuration file" in str(calls[-1].parts)


@pytest.mark.parametrize("name, key", [
    ("read_tabular", "path_or_url"),
    ("extract_from_image", "image_path"),
])
def test_local_ingestion_still_accepts_files_outside_project(tmp_path, build, name, key):
    # 2.15.x behaviour: users may point Ask at a file elsewhere, e.g. ~/Downloads.
    outside = tmp_path.parent / (tmp_path.name + "-outside.csv")
    outside.write_text("id\n1\n")
    calls = []

    def respond(messages, info):
        calls.append(messages[-1])
        if len(calls) == 1:
            return ModelResponse(parts=[ToolCallPart(name, {key: str(outside)})])
        return ModelResponse(parts=[TextPart("done")])

    agent, deps = build(FunctionModel(respond))
    agent.run_sync("inspect", deps=deps)
    assert "Access denied" not in str(calls[-1].parts)


def test_preferences_reject_external_links(tmp_path, build):
    from seeknal.ask.agents.tools.save_preference import save_preference

    build(TestModel(call_tools=[]))
    target = tmp_path.parent / (tmp_path.name + ".yml")
    target.write_text("dummy")
    (tmp_path / "preferences.yml").symlink_to(target)
    assert "Error:" in save_preference("Keep the project files private")


def test_external_seeknal_directory_is_rejected(tmp_path, build):
    outside = tmp_path.parent / (tmp_path.name + "-external")
    outside.mkdir()
    (tmp_path / ".seeknal").symlink_to(outside)
    with pytest.raises(PermissionError):
        build(TestModel(call_tools=[]))
    assert not list(outside.iterdir())


async def test_profile_overview_skips_links_to_sensitive_files(tmp_path, build):
    from seeknal.ask.agents.tools.profile_data import profile_data

    build(TestModel(call_tools=[]))
    (tmp_path / "profiles.yml").write_text("id\n1\n")
    shared = tmp_path.parent / (tmp_path.name + "-shared.csv")
    shared.write_text("id\n1\n")
    (tmp_path / "data").mkdir()
    (tmp_path / "data/secret.csv").symlink_to(tmp_path / "profiles.yml")
    # As in 2.15, data/ may link to files elsewhere, e.g. a shared drive.
    (tmp_path / "data/shared.csv").symlink_to(shared)
    overview = await profile_data()
    assert "secret.csv" not in overview
    assert "shared.csv" in overview


def test_context_symlink_does_not_reach_model(tmp_path, build):
    target = tmp_path.parent / (tmp_path.name + ".md")
    target.write_text("outside-marker")
    (tmp_path / "SEEKNAL_ASK.md").symlink_to(target)

    def respond(messages, info):
        assert "outside-marker" not in info.instructions
        return ModelResponse(parts=[TextPart("done")])

    agent, deps = build(FunctionModel(respond))
    agent.run_sync("hi", deps=deps)
