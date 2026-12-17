"""A description may hold any text; the draft must stay valid."""

import ast

import pytest
import yaml
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.workflow.draft import PYTHON_TEMPLATE_FILES, TEMPLATE_FILES

DESCRIPTION = 'Orders with "big" values, C:\\new, it\'s 100% é\nsecond line\x7f\x85\x9b'


def draft(tmp_path, monkeypatch, *args):
    monkeypatch.chdir(tmp_path)
    result = CliRunner().invoke(app, ["draft", *args, "--description", DESCRIPTION])
    assert result.exit_code == 0, result.output
    return next(tmp_path.glob("draft_*")).read_text()


# The common_* templates have no description.
@pytest.mark.parametrize("kind", sorted(kind for kind in TEMPLATE_FILES if not kind.startswith("common_")))
def test_yaml_draft(tmp_path, monkeypatch, kind):
    content = draft(tmp_path, monkeypatch, kind.replace("_", "-"), "quoted")

    assert yaml.safe_load(content)["description"] == DESCRIPTION


@pytest.mark.parametrize("kind", sorted(PYTHON_TEMPLATE_FILES))
def test_python_draft(tmp_path, monkeypatch, kind):
    content = draft(tmp_path, monkeypatch, kind.replace("_", "-"), "quoted", "--python")

    values = [
        ast.literal_eval(keyword.value)
        for node in ast.walk(ast.parse(content)) if isinstance(node, ast.Call)
        for keyword in node.keywords if keyword.arg == "description"
    ]
    assert values == [DESCRIPTION]


@pytest.mark.parametrize("value", ['"{{ description | replace(\'"\', \'\\\\"\') }}"', "{{ description | tojson }}", "'{{ description }}'"])
def test_a_project_template_gets_the_text_as_typed(tmp_path, monkeypatch, value):
    templates = tmp_path / "seeknal" / "templates"
    templates.mkdir(parents=True)
    (templates / "transform.yml.j2").write_text(f"name: {{{{ name }}}}\ndescription: {value}\n")
    monkeypatch.chdir(tmp_path)

    result = CliRunner().invoke(app, ["draft", "transform", "own", "--description", 'Orders with "big" values'])

    assert result.exit_code == 0, result.output
    content = next(tmp_path.glob("draft_*")).read_text()
    assert yaml.safe_load(content)["description"] == 'Orders with "big" values'
