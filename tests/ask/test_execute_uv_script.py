"""Tests for execute_uv_script tool."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from types import SimpleNamespace

from seeknal.ask.agents.tools.execute_uv_script import execute_uv_script


def test_execute_uv_script_requires_uv(monkeypatch):
    monkeypatch.setattr("seeknal.ask.agents.tools.execute_uv_script.shutil.which", lambda cmd: None)

    result = asyncio.run(execute_uv_script("print('hello')"))
    assert "uv is required" in result


def test_execute_uv_script_formats_structured_result(monkeypatch, tmp_path):
    monkeypatch.setattr("seeknal.ask.agents.tools.execute_uv_script.shutil.which", lambda cmd: "/usr/bin/uv")
    monkeypatch.setattr(
        "seeknal.ask.agents.tools.execute_uv_script.get_tool_context",
        lambda: SimpleNamespace(project_path=tmp_path, session_id="abc123"),
    )

    class Result:
        returncode = 0
        stdout = json.dumps({"stdout": "hello\n", "value": {"ok": True}, "error": None, "plots": []})
        stderr = ""

    monkeypatch.setattr(
        "seeknal.ask.agents.tools.execute_uv_script.subprocess.run",
        lambda *args, **kwargs: Result(),
    )

    result = asyncio.run(execute_uv_script("print('hello')", deps=["httpx", "httpx"]))
    assert "hello" in result
    assert "{'ok': True}" in result or '"ok": true' in result.lower()



def test_execute_uv_script_reads_the_stored_results(monkeypatch, tmp_path):
    """The script runs with this Python in place of uv."""
    import duckdb

    tool = "seeknal.ask.agents.tools.execute_uv_script"
    stored = tmp_path / "target" / "intermediate"
    stored.mkdir(parents=True)
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 42 AS n) TO '{stored / 'transform_totals.parquet'}'")
    run = subprocess.run
    commands = []

    def run_here(command, **kwargs):
        commands.append(command)
        return run([sys.executable, command[-1]], **kwargs)

    monkeypatch.setattr(f"{tool}.shutil.which", lambda cmd: "/usr/bin/uv")
    monkeypatch.setattr(
        f"{tool}.get_tool_context",
        lambda: SimpleNamespace(project_path=tmp_path, session_id="abc123"),
    )
    monkeypatch.setattr(f"{tool}.atlas_rows_allowed", lambda: True)
    monkeypatch.setattr(f"{tool}.subprocess.run", run_here)

    result = asyncio.run(
        execute_uv_script("conn.execute('SELECT n FROM transform_totals').fetchone()[0]")
    )
    assert result == "42"
    # Another Python version cannot load the duckdb that Seeknal installed.
    assert commands[0][:4] == ["uv", "run", "--python", sys.executable]
