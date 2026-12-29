"""In a governed cell each read tool opens only the files of its own folder."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from seeknal.ask.agents.sql_pair_prematch import prematch_sql_pairs
from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.execute_sql_pair import execute_sql_pair
from seeknal.ask.agents.tools.list_ask_test_results import list_ask_test_results
from seeknal.ask.agents.tools.list_ask_tests import list_ask_tests
from seeknal.ask.agents.tools.list_context_files import list_context_files
from seeknal.ask.agents.tools.list_source_context import list_source_context
from seeknal.ask.agents.tools.list_sql_pairs import list_sql_pairs
from seeknal.ask.agents.tools.read_ask_test import read_ask_test
from seeknal.ask.agents.tools.read_ask_test_result import read_ask_test_result
from seeknal.ask.agents.tools.read_sql_pair import read_sql_pair
from seeknal.ask.governed import read_project_file_governed

SAMPLE = "SAMPLE-ROW-VALUE"
PREVIEW = ".seeknal/context/sources/wh/public/people/preview.md"


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


@pytest.fixture
def project(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    _write(root / PREVIEW, f"# {SAMPLE}\n| {SAMPLE} |\n")
    _write(root / "target/reports/r.md", f"# {SAMPLE}\n")
    _write(root / "target/rows.yml", f"name: {SAMPLE}\nprompt: {SAMPLE}\nsql: SELECT '{SAMPLE}'\n")
    _write(root / "target/rows.json", f'{{"rows": ["{SAMPLE}"]}}')
    _write(root / "seeknal_agent.yml", f"note: {SAMPLE}\n")
    _write(root / "seeknal/sql_pairs/sales.yml", "name: sales\nprompt: PAIR\nsql: SELECT 1 AS n\n")
    _write(root / "context/sql_pairs/notes/stock.md", "# STOCK\n")
    _write(root / "seeknal/tests/sales_test.yml", "name: t\nprompt: TEST\nsql: SELECT 1 AS n\n")
    _write(root / "seeknal/tests/outputs/ask_sql_results_1.json", '{"ok": "RESULT"}')
    return root


def _session(project: Path, governed: bool) -> None:
    set_tool_context(
        ToolContext(
            repl=SimpleNamespace(), artifact_discovery=None, project_path=project, is_governed=governed
        )
    )


@pytest.fixture
def governed(project: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("ATLAS_ASK_MODE", "governed")
    _session(project, True)
    return project


OUTSIDE = [PREVIEW, "target/reports/r.md", "target/rows.yml", "target/rows.json", "seeknal_agent.yml"]


@pytest.mark.parametrize("path", OUTSIDE)
@pytest.mark.parametrize(
    "tool", [read_sql_pair, execute_sql_pair, read_ask_test, read_ask_test_result]
)
def test_a_path_outside_the_folder_is_not_opened(governed: Path, tool, path: str) -> None:
    result = tool(path)
    assert SAMPLE not in result
    assert "not found" in result


@pytest.mark.parametrize("tool", [read_sql_pair, execute_sql_pair, read_ask_test])
def test_a_link_out_of_the_folder_is_not_opened(governed: Path, tool) -> None:
    for folder in ("seeknal/sql_pairs", "seeknal/tests"):
        (governed / folder / "linked.yml").symlink_to(governed / "target/rows.yml")
    for name in ("linked", "linked.yml", "seeknal/sql_pairs/linked.yml", "seeknal/tests/linked.yml"):
        assert SAMPLE not in tool(name)


@pytest.mark.parametrize("tool", [read_sql_pair, read_ask_test, list_sql_pairs, list_ask_tests])
def test_a_folder_that_is_a_link_is_not_followed(governed: Path, tool) -> None:
    for folder in ("context/sql_pairs", "context/tests"):
        path = governed / folder
        if path.exists():
            (path / "notes/stock.md").unlink()
            (path / "notes").rmdir()
            path.rmdir()
        path.symlink_to(governed / "target", target_is_directory=True)
    assert SAMPLE not in tool("rows")


def test_matched_pairs_come_from_the_pair_folders_only(governed: Path) -> None:
    (governed / "context/sql_pairs/notes/stock.md").unlink()
    (governed / "context/sql_pairs/notes").rmdir()
    (governed / "context/sql_pairs").rmdir()
    (governed / "context/sql_pairs").symlink_to(governed / "target", target_is_directory=True)
    (governed / "seeknal/sql_pairs/sales.yml").write_text(
        "name: sales\nprompt: total revenue per region\nsql: SELECT 1 AS n\n"
    )
    (governed / "target/rows.yml").write_text(
        f"name: rows\nprompt: total revenue per region\nsql: SELECT '{SAMPLE}'\n"
    )
    matches = prematch_sql_pairs(governed, "total revenue per region")
    assert [match.path for match in matches] == ["seeknal/sql_pairs/sales.yml"]


def test_a_linked_result_file_is_not_opened(governed: Path) -> None:
    link = governed / "seeknal/tests/outputs/ask_sql_results_2.json"
    link.symlink_to(governed / "target/rows.json")
    for name in ("latest", "ask_sql_results_2", link.relative_to(governed).as_posix()):
        assert SAMPLE not in read_ask_test_result(name)
    assert "ask_sql_results_2" not in list_ask_test_results()


@pytest.mark.parametrize(
    "tool, link, target",
    [
        (list_sql_pairs, "seeknal/sql_pairs/linked.yml", "target/rows.yml"),
        (list_ask_tests, "seeknal/tests/linked.yml", "target/rows.yml"),
        (list_context_files, "context/linked.md", "target/reports/r.md"),
        (list_source_context, ".seeknal/context/sources/wh/linked.md", "target/reports/r.md"),
    ],
)
def test_a_list_shows_no_text_of_a_file_outside_its_folder(
    governed: Path, tool, link: str, target: str
) -> None:
    (governed / PREVIEW).write_text("# Preview\n")
    (governed / link).symlink_to(governed / target)
    assert SAMPLE not in tool()


@pytest.mark.parametrize("link, target", [("notes.md", PREVIEW), ("docs.md", "target/reports/r.md")])
def test_read_project_file_governed_follows_links_before_it_decides(
    governed: Path, link: str, target: str
) -> None:
    (governed / link).symlink_to(governed / target)
    assert SAMPLE not in read_project_file_governed(link)


def test_files_in_the_folders_still_open(governed: Path) -> None:
    for name in ("sales", "sales.yml", "seeknal/sql_pairs/sales.yml"):
        assert "PAIR" in read_sql_pair(name)
    assert "STOCK" in read_sql_pair("context/sql_pairs/notes/stock.md")
    for name in ("t", "sales_test", "seeknal/tests/sales_test.yml"):
        assert "TEST" in read_ask_test(name)
    assert "RESULT" in read_ask_test_result("latest")
    assert "sales.yml" in list_sql_pairs()
    assert "sales_test.yml" in list_ask_tests()


def test_an_ungoverned_session_reads_project_paths_as_before(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ATLAS_ASK_MODE", raising=False)
    _session(project, False)
    assert SAMPLE in read_sql_pair("target/reports/r.md")
    assert SAMPLE in read_ask_test("seeknal_agent.yml")
    assert SAMPLE in read_ask_test_result("target/rows.json")
