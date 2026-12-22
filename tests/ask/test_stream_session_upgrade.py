"""Regression coverage for pydantic-ai 2.82 streaming and saved sessions."""

from __future__ import annotations

import json
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from pydantic_ai import Agent
from pydantic_ai.messages import ModelMessagesTypeAdapter
from pydantic_ai.models.test import TestModel
from rich.console import Console

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.gateway.server import _messages_to_events, _run_agent_inner
from seeknal.ask.sessions import SessionStore
from seeknal.ask.streaming import _cost_totals, _stream_one_pass
from seeknal.ui.theme import DARK_THEME


def _lookup(value: int) -> str:
    return f"value={value}"


def _install_context(project_path: Path) -> None:
    set_tool_context(
        ToolContext(
            repl=MagicMock(),
            artifact_discovery=MagicMock(),
            project_path=project_path,
            disable_quality_gate=True,
        )
    )


@pytest.mark.asyncio
async def test_terminal_stream_uses_tool_result_part(tmp_path: Path):
    _install_context(tmp_path)
    agent = Agent(
        TestModel(call_tools=["_lookup"], custom_output_text="done"),
        tools=[_lookup],
    )
    output = StringIO()

    answer, messages = await _stream_one_pass(
        agent,
        None,
        [],
        "look it up",
        Console(file=output, force_terminal=False, theme=DARK_THEME),
    )

    assert answer == "done"
    assert messages
    assert "value=0" in output.getvalue()


@pytest.mark.asyncio
async def test_gateway_stream_uses_tool_result_part(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    def create_agent(*args, **kwargs):
        _install_context(tmp_path)
        agent = Agent(
            TestModel(call_tools=["_lookup"], custom_output_text="done"),
            tools=[_lookup],
        )
        return agent, None, [], {}

    monkeypatch.setattr("seeknal.ask.agents.agent.create_agent", create_agent)

    events = [
        event
        async for event in _run_agent_inner(tmp_path, "legacy-session", "continue")
    ]

    event_types = [event["type"] for event in events]
    assert event_types.index("tool_start") < event_types.index("tool_end")
    assert event_types.index("tool_end") < event_types.index("answer")
    assert events[-1] == {"type": "answer", "data": "done"}


def test_cost_totals_uses_current_cost_info_fields():
    cost_info = SimpleNamespace(
        total_request_tokens=120,
        total_response_tokens=30,
        total_cost_usd=0.0125,
    )

    assert _cost_totals(cost_info) == (150, 0.0125)


def test_cost_totals_for_a_model_without_a_known_price():
    cost_info = SimpleNamespace(
        total_request_tokens=120, total_response_tokens=30, total_cost_usd=None
    )

    assert _cost_totals(cost_info) == (150, None)


def test_legacy_retry_prompt_loads_without_replaying_as_tool_end(tmp_path: Path):
    legacy_json = json.dumps(
        [
            {
                "parts": [
                    {"content": "question", "timestamp": "2025-01-01T00:00:00Z", "part_kind": "user-prompt"}
                ],
                "kind": "request",
            },
            {
                "parts": [
                    {
                        "tool_name": "execute_sql",
                        "args": {"sql": "SELECT 1"},
                        "tool_call_id": "call-1",
                        "part_kind": "tool-call",
                    }
                ],
                "kind": "response",
            },
            {
                "parts": [
                    {
                        "content": "retry with valid SQL",
                        "tool_name": "execute_sql",
                        "tool_call_id": "call-1",
                        "timestamp": "2025-01-01T00:00:01Z",
                        "part_kind": "retry-prompt",
                    }
                ],
                "kind": "request",
            },
        ]
    )
    store = SessionStore(tmp_path)
    store.create("legacy")
    (tmp_path / ".seeknal" / "sessions" / "legacy" / "messages.json").write_text(
        legacy_json
    )

    messages = store.load_messages("legacy")
    events = _messages_to_events(messages)

    assert [event["type"] for event in events] == ["user_message", "tool_start"]


@pytest.mark.asyncio
async def test_gateway_resumes_loaded_legacy_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    store = SessionStore(tmp_path)
    store.create("saved")
    saved_messages = ModelMessagesTypeAdapter.validate_json(
        json.dumps(
            [
                {
                    "parts": [
                        {"content": "old question", "timestamp": "2025-01-01T00:00:00Z", "part_kind": "user-prompt"}
                    ],
                    "kind": "request",
                },
                {
                    "parts": [{"content": "old answer", "part_kind": "text"}],
                    "kind": "response",
                },
            ]
        )
    )
    store.save_messages("saved", list(saved_messages))

    def create_agent(*args, **kwargs):
        _install_context(tmp_path)
        return Agent(TestModel(custom_output_text="continued")), None, [], {}

    monkeypatch.setattr("seeknal.ask.agents.agent.create_agent", create_agent)

    events = [
        event async for event in _run_agent_inner(tmp_path, "saved", "new question")
    ]

    assert events[-1] == {"type": "answer", "data": "continued"}
    reloaded = store.load_messages("saved")
    assert len(reloaded) > len(saved_messages)
    assert reloaded[0].parts[0].content == "old question"


def test_resuming_a_session_keeps_its_memory_snapshot(tmp_path):
    """2.16 sessions hold memory snapshots; a new process must read them back."""
    import subprocess
    import sys

    from pydantic_ai.messages import ModelRequest, ModelSource
    from pydantic_ai_harness.memory import MemorySnapshotPart

    from seeknal.ask.sessions import SessionStore

    store = SessionStore(sessions_dir=tmp_path)
    name = store.create("resume")
    part = MemorySnapshotPart(
        content="[memory is empty]",
        source=ModelSource(author="agent in an earlier run"),
        scope_hash="x",
        memory_id="memory",
    )
    store.save_messages(name, [ModelRequest(parts=[part])])

    script = (
        "import sys, warnings\n"
        "warnings.simplefilter('error', UserWarning)\n"
        "from pathlib import Path\n"
        "from seeknal.ask.sessions import SessionStore\n"
        "store = SessionStore(sessions_dir=Path(sys.argv[1]))\n"
        "(message,) = store.load_messages(sys.argv[2])\n"
        "print(type(message.parts[0]).__name__)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), name], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "MemorySnapshotPart"
