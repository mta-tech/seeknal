"""Raw ontology documents must only reach the caller-filtered ontology tools."""

from pathlib import Path
from unittest.mock import Mock

import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.list_context_files import list_context_files
from seeknal.ask.agents.tools.list_sql_pairs import list_sql_pairs
from seeknal.ask.agents.tools.read_ask_test import read_ask_test
from seeknal.ask.agents.tools.read_project_file import read_project_file
from seeknal.ask.agents.tools.read_sql_pair import read_sql_pair
from seeknal.ask.agents.tools.search_project_files import search_project_files
from seeknal.ask.agents.tools.write_project_file import write_project_file
from seeknal.ask.agents.tools.write_seeknal_project_asset import (
    write_seeknal_project_asset,
)
from seeknal.ask.modules.artifact_discovery.service import ArtifactDiscovery


def test_general_tools_reserve_raw_ontology_files(tmp_path: Path):
    directory = tmp_path / "context" / "ontology"
    directory.mkdir(parents=True)
    doc = directory / "private.yml"
    contents = "description: restricted-term-marker"
    doc.write_text(contents)
    alias = tmp_path / "context/sql_pairs/alias.yml"
    alias.parent.mkdir()
    alias.symlink_to(doc)
    hardlink = tmp_path / "context/hardlink.yml"
    hardlink.hardlink_to(doc)
    discovery = ArtifactDiscovery(tmp_path)
    set_tool_context(
        ToolContext(project_path=tmp_path, artifact_discovery=discovery, repl=Mock())
    )

    assert "private.yml" not in list_context_files()
    assert "alias.yml" not in list_sql_pairs()
    assert "No matches found" in search_project_files("restricted-term-marker")
    for path in (doc, alias, hardlink):
        relative = str(path.relative_to(tmp_path))
        assert "restricted-term-marker" not in read_project_file(relative)
        assert "restricted-term-marker" not in read_sql_pair(relative)
        assert "restricted-term-marker" not in read_ask_test(relative)
        assert discovery.get_pipeline_content(relative) is None
    assert "Error:" in write_project_file("ontology/private.yml", "replacement")
    assert "Error:" in write_project_file("hardlink.yml", "replacement")
    assert "Error:" in write_seeknal_project_asset(
        "context/ontology/private.yml", "replacement", overwrite=True
    )
    assert "Error:" in write_seeknal_project_asset(
        "context/hardlink.yml", "replacement", overwrite=True
    )
    assert doc.read_text() == contents


@pytest.mark.parametrize("linked_parent", ["context", "ontology"])
def test_general_tools_block_ontology_behind_linked_parents(
    tmp_path: Path, linked_parent: str
):
    contents = "description: linked-restricted-marker"
    if linked_parent == "context":
        actual_context = tmp_path / "actual-context"
        ontology = actual_context / "ontology"
        ontology.mkdir(parents=True)
        (tmp_path / "context").symlink_to(actual_context, target_is_directory=True)
    else:
        context = tmp_path / "context"
        context.mkdir()
        ontology = tmp_path / "actual-ontology"
        ontology.mkdir()
        (context / "ontology").symlink_to(ontology, target_is_directory=True)
    document = ontology / "private.yml"
    document.write_text(contents, encoding="utf-8")
    discovery = ArtifactDiscovery(tmp_path)
    set_tool_context(
        ToolContext(project_path=tmp_path, artifact_discovery=discovery, repl=Mock())
    )
    relative = "context/ontology/private.yml"

    assert "linked-restricted-marker" not in read_project_file(relative)
    assert "linked-restricted-marker" not in read_sql_pair(relative)
    assert "linked-restricted-marker" not in read_ask_test(relative)
    assert discovery.get_pipeline_content(relative) is None
    assert "private.yml" not in list_context_files()
    assert "No matches found" in search_project_files("linked-restricted-marker")
    assert "Error:" in write_project_file("ontology/private.yml", "replacement")
    assert "Error:" in write_seeknal_project_asset(
        relative, "replacement", overwrite=True
    )
    assert document.read_text(encoding="utf-8") == contents
