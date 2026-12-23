"""`seeknal run` checks each step's `audits:` and reports rules that saw no rows."""

import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app


def invoke(*args):
    return CliRunner().invoke(app, list(args))


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/transforms", "seeknal/rules"):
        (tmp_path / folder).mkdir(parents=True)
    (tmp_path / "data" / "orders.csv").write_text("customer_id,amount\nC1,10\nC1,5\nC2,-1\n")
    (tmp_path / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
    )
    return tmp_path


def write_clean(project, audits="", where="amount > 0"):
    (project / "seeknal" / "transforms" / "clean.yml").write_text(
        "kind: transform\nname: clean\ninputs:\n  - ref: source.orders\n"
        f"transform: |\n  SELECT * FROM source.orders WHERE {where}\n{audits}"
    )


MIN_FIVE_ROWS = "audits:\n  - type: row_count\n    min: 5\n    severity: {severity}\n"


@pytest.mark.parametrize("flags", [[], ["--parallel"]])
def test_a_failing_error_audit_fails_the_run(project, flags):
    write_clean(project, MIN_FIVE_ROWS.format(severity="error"))

    result = invoke("run", *flags)

    assert result.exit_code != 0, result.output
    assert "count 2 < min 5" in result.output


def test_a_failing_warn_audit_only_warns(project):
    write_clean(project, MIN_FIVE_ROWS.format(severity="warn"))

    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert "Audit warning" in result.output
    assert "count 2 < min 5" in result.output


def test_passing_audits_let_the_run_finish(project):
    write_clean(
        project,
        "audits:\n  - type: not_null\n    columns: [amount]\n"
        "  - type: row_count\n    min: 1\n    max: 2\n"
        "  - type: accepted_values\n    columns: [customer_id]\n    values: [C1]\n",
    )

    result = invoke("run")

    assert result.exit_code == 0, result.output


def test_audits_on_a_source_are_checked(project):
    (project / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
        "audits:\n  - type: row_count\n    max: 1\n"
    )

    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert "count 3 > max 1" in result.output


def test_audits_on_an_aggregation_are_checked(project):
    write_clean(project)
    (project / "seeknal" / "aggregations").mkdir()
    (project / "seeknal" / "aggregations" / "spend.yml").write_text(
        "kind: aggregation\nname: spend\nid_col: customer_id\n"
        "feature_date_col: day\napplication_date_col: day\n"
        "features:\n  - name: amount\n    basic: [sum]\n"
        "inputs:\n  - ref: transform.dated\n"
        "audits:\n  - type: row_count\n    min: 100\n"
    )
    (project / "seeknal" / "transforms" / "dated.yml").write_text(
        "kind: transform\nname: dated\ninputs:\n  - ref: transform.clean\n"
        "transform: |\n  SELECT *, DATE '2026-01-01' AS day FROM transform.clean\n"
    )

    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert "< min 100" in result.output


@pytest.mark.parametrize("severity", ["error", "warn"])
def test_an_audit_that_cannot_run_fails_the_step(project, severity):
    write_clean(
        project,
        f"audits:\n  - type: not_null\n    columns: [no_such_column]\n    severity: {severity}\n",
    )

    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert "no_such_column" in result.output


def test_a_failing_error_audit_stops_the_writes_after_the_step(project, monkeypatch):
    from seeknal.workflow.executors.transform_executor import TransformExecutor

    written = []
    original = TransformExecutor.post_execute

    def post_execute(self, result):
        # post_execute writes to PostgreSQL and Iceberg when the step succeeded.
        written.append(result.status.value)
        return original(self, result)

    monkeypatch.setattr(TransformExecutor, "post_execute", post_execute)
    write_clean(project, MIN_FIVE_ROWS.format(severity="error"))

    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert written == ["failed"]


def test_audits_check_the_data_of_this_run(project):
    (project / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
        "audits:\n  - type: row_count\n    min: 2\n"
    )
    assert invoke("run").exit_code == 0
    (project / "data" / "orders.csv").write_text("customer_id,amount\nC1,10\n")

    result = invoke("run", "--full")

    assert result.exit_code != 0, result.output
    assert "count 1 < min 2" in result.output


def test_a_rule_on_an_input_without_rows_warns(project):
    write_clean(project, where="amount > 100")
    (project / "seeknal" / "rules" / "amount_present.yml").write_text(
        "kind: rule\nname: amount_present\n"
        "rule:\n  type: \"null\"\n  columns: [amount]\n  params:\n    max_null_percentage: 0.0\n"
        "inputs:\n  - ref: transform.clean\n"
    )

    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert "no rows" in result.output
