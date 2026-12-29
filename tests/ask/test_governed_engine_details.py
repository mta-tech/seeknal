"""At tiers E0 and E1 no engine text and no count of a withheld result reaches the model."""

from __future__ import annotations

import json
import os
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.describe_table import describe_table
from seeknal.ask.agents.tools.execute_sql import execute_sql
from seeknal.ask.agents.tools.list_tables import list_tables
from seeknal.ask.agents.tools.preview_query import preview_query
from seeknal.ask.agents.tools.visualize_chart import visualize_chart
from seeknal.ask.governed import AskCatalogClient, GovernedRepl

VALUE = "VALUE-4711"
CONVERSION = f"Conversion Error: Could not convert string '{VALUE}' to INT32"


@pytest.fixture
def cell(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Build a governed session whose Catalog answers with ``reply(sql)``."""
    token = tmp_path / "token"
    token.write_text("t")
    os.chmod(token, 0o600)
    monkeypatch.setenv("ATLAS_ASK_MODE", "governed")

    def build(tier: str, reply):
        monkeypatch.setenv("ATLAS_ASK_EGRESS_TIER", tier)
        seen: list[str] = []

        def handle(request: httpx.Request) -> httpx.Response:
            sql = json.loads(request.content)["sql"] if request.content else request.url.path
            seen.append(sql)
            return reply(sql)

        client = AskCatalogClient(
            "https://catalog.example.test", token, transport=httpx.MockTransport(handle)
        )
        set_tool_context(
            ToolContext(
                repl=GovernedRepl(client),
                artifact_discovery=MagicMock(),
                project_path=tmp_path,
                is_governed=True,
            )
        )
        return seen

    return build


def _error(message: str, code: str | None = "query_failed", status: int = 400):
    return lambda sql: httpx.Response(status, json={"error": {"code": code, "message": message}})


def _chart(sql: str) -> str:
    return visualize_chart("bar_chart", "Title", sql=sql)


SQL = "SELECT CAST(secret AS INT) AS a, 1 AS b FROM people"
TOOLS = [execute_sql, preview_query, _chart]


@pytest.mark.parametrize("tier", ["E0", "E1"])
@pytest.mark.parametrize("tool", TOOLS)
def test_engine_text_is_replaced_by_a_class_and_a_code(cell, tool, tier) -> None:
    cell(tier, _error(CONVERSION))
    result = tool(SQL)
    assert VALUE not in result
    assert "type conversion" in result
    assert "query_failed" in result


@pytest.mark.parametrize("tier", ["E2", "E3"])
def test_engine_text_stays_at_the_other_tiers(cell, tier) -> None:
    cell(tier, _error(CONVERSION))
    assert VALUE in execute_sql(SQL)


def test_a_code_that_is_not_an_identifier_is_left_out(cell) -> None:
    cell("E1", _error("failed", code=f"near '{VALUE}'"))
    result = execute_sql(SQL)
    assert VALUE not in result
    assert "HTTP 400" in result


@pytest.mark.parametrize("status", [401, 429, 500, 503, 504])
def test_other_catalog_failures_are_replaced_too(cell, status) -> None:
    cell("E1", _error(f"failed at '{VALUE}'", status=status))
    assert VALUE not in execute_sql(SQL)


@pytest.mark.parametrize(
    "message, name",
    [
        ("Catalog Error: Table with name peple does not exist! Did you mean \"people\"?", "peple"),
        ('Binder Error: Referenced column "agee" not found in FROM clause!', "agee"),
        ("Column 'agee' cannot be resolved", "agee"),
        ("Unknown table 'peple'", "peple"),
    ],
)
def test_an_unknown_name_of_the_query_is_named(cell, message, name) -> None:
    cell("E1", _error(message))
    result = execute_sql("SELECT agee FROM peple")
    assert f"`{name}`" in result
    assert "describe_table" in result


@pytest.mark.parametrize("sql", ["SELECT a FROM people", f"SELECT a FROM people WHERE a = '{VALUE}'"])
def test_a_name_that_is_not_a_name_of_the_query_is_not_repeated(cell, sql) -> None:
    cell("E1", _error(f"Binder Error: Referenced column \"{VALUE}\" not found"))
    result = json.loads(execute_sql(sql))
    assert VALUE not in result["message"]


@pytest.mark.parametrize("tier", ["E0", "E1"])
def test_schema_errors_are_replaced_too(cell, tier) -> None:
    cell(tier, _error(f"failed near '{VALUE}'"))
    assert VALUE not in describe_table("people")
    assert VALUE not in list_tables()


def _count_reply(count: int):
    def reply(sql: str) -> httpx.Response:
        if "COUNT(*)" in sql:
            rows, name = [[count]], "c"
        elif sql.startswith("DESCRIBE"):
            rows, name = [["secret"]], "column_name"
        else:
            rows, name = [[VALUE]] * min(count, 3), "secret"
        label = "pii" if name == "secret" else None
        return httpx.Response(
            200,
            json={
                "columns": [{"name": name, "classification": label, "masked": False}],
                "rows": rows,
                "rowCount": len(rows),
            },
        )

    return reply


@pytest.mark.parametrize("tier", ["E0", "E1"])
@pytest.mark.parametrize("tool", TOOLS)
def test_a_withheld_result_looks_the_same_for_any_row_count(cell, tool, tier) -> None:
    results = []
    for count in (0, 1, 3, 20_000, 200_000):
        seen = cell(tier, _count_reply(count))
        results.append(tool("SELECT secret FROM people WHERE secret LIKE 'V%'"))
        assert not any("COUNT(*)" in sql for sql in seen)
    assert len(set(results)) == 1


def test_preview_still_checks_the_schema_and_says_why_it_shows_no_count(cell) -> None:
    cell("E1", _count_reply(5))
    result = preview_query("SELECT secret FROM people")
    assert "Columns in projection: **1**" in result
    assert "egress tier E1" in result


@pytest.mark.parametrize("tier", ["E2", "E3"])
def test_preview_counts_rows_at_the_other_tiers(cell, tier) -> None:
    cell(tier, _count_reply(5))
    assert "Estimated rows: **5**" in preview_query("SELECT secret FROM people")
