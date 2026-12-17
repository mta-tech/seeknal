"""A step that runs alone reads the stored results of the steps before it."""

import duckdb
import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app

TOTALS = """kind: transform
name: totals
inputs:
  - ref: transform.clean
transform: |
  SELECT customer_id, SUM(amount) AS amount FROM {table} GROUP BY customer_id
"""


def invoke(*args):
    return CliRunner().invoke(app, list(args))


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/transforms"):
        (tmp_path / folder).mkdir(parents=True)
    (tmp_path / "data" / "orders.csv").write_text("customer_id,amount\nC1,10\nC1,5\nC2,-1\n")
    (tmp_path / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
    )
    (tmp_path / "seeknal" / "transforms" / "clean.yml").write_text(
        "kind: transform\nname: clean\ninputs:\n  - ref: source.orders\n"
        "transform: |\n  SELECT * FROM source.orders WHERE amount > 0\n"
    )
    (tmp_path / "seeknal" / "transforms" / "totals.yml").write_text(TOTALS.format(table="transform.clean"))
    return tmp_path


def totals(project):
    path = project / "target" / "intermediate" / "transform_totals.parquet"
    return duckdb.sql(f"SELECT customer_id, amount FROM '{path}' ORDER BY 1").fetchall()


@pytest.mark.parametrize("table", ["transform.clean", "ref('transform.clean')", "input_0"])
def test_one_step_runs_with_a_stored_transform_as_input(project, table):
    (project / "seeknal" / "transforms" / "totals.yml").write_text(TOTALS.format(table=table))
    assert invoke("run").exit_code == 0
    (project / "target" / "intermediate" / "transform_totals.parquet").unlink()

    result = invoke("run", "--nodes", "transform.totals")

    assert result.exit_code == 0, result.output
    assert totals(project) == [("C1", 15)]


def test_a_changed_step_runs_with_an_unchanged_transform_as_input(project):
    assert invoke("run").exit_code == 0
    step = project / "seeknal" / "transforms" / "totals.yml"
    step.write_text(step.read_text().replace("SUM(amount)", "SUM(amount) * 2"))

    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert totals(project) == [("C1", 30)]


def test_an_older_result_in_the_cache_folder_is_not_used(project):
    assert invoke("run").exit_code == 0
    old = project / "target" / "cache" / "transform"
    old.mkdir(parents=True, exist_ok=True)
    duckdb.sql("SELECT 'OLD' AS customer_id, 1 AS amount").write_parquet(str(old / "clean.parquet"))

    result = invoke("run", "--nodes", "transform.totals")

    assert result.exit_code == 0, result.output
    assert totals(project) == [("C1", 15)]
