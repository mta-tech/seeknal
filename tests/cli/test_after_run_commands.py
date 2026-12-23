"""audit, consolidate, dry-run and run say what really happened."""

import duckdb
import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app

runner = CliRunner()


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A project with a source, an audited transform and a feature group."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "orders.csv").write_text(
        "customer_id,amount,event_time\nC1,10,2026-01-01\nC2,20,2026-01-02\n"
    )
    steps = {
        "sources/orders.yml": "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n",
        "transforms/totals.yml": (
            "kind: transform\nname: totals\n"
            "transform: SELECT * FROM ref('source.orders')\n"
            "inputs:\n  - ref: source.orders\n"
            "audits:\n  - type: not_null\n    columns: [customer_id]\n"
        ),
        "feature_groups/spend.yml": (
            "kind: feature_group\nname: spend\n"
            "entity:\n  name: customer\n  join_keys: [customer_id]\n"
            "materialization:\n  event_time_col: event_time\n"
            "features:\n  amount:\n    dtype: float\n"
            "inputs:\n  - ref: transform.totals\n"
        ),
    }
    for name, text in steps.items():
        path = tmp_path / "seeknal" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return tmp_path


def invoke(*args):
    result = runner.invoke(app, list(args))
    if result.exception and not isinstance(result.exception, SystemExit):
        raise result.exception
    return result


def test_audit_reads_the_results_of_the_last_run(project):
    assert invoke("run").exit_code == 0

    result = invoke("audit")

    assert result.exit_code == 0, result.output
    assert "1 passed, 0 failed" in result.output
    assert invoke("audit", "transform.totals").exit_code == 0


def test_audit_still_finds_bad_data(project):
    invoke("run")
    result_file = project / "target" / "intermediate" / "transform_totals.parquet"
    duckdb.sql("SELECT NULL::VARCHAR AS customer_id, 1 AS amount").write_parquet(str(result_file))

    result = invoke("audit")

    assert result.exit_code == 1
    assert "0 passed, 1 failed" in result.output


def test_audit_names_a_missing_result_and_an_unknown_step(project):
    invoke("run")
    (project / "target" / "intermediate" / "transform_totals.parquet").unlink()

    missing = invoke("audit")
    unknown = invoke("audit", "totals")

    assert missing.exit_code == unknown.exit_code == 1
    assert "seeknal run --nodes transform.totals" in missing.output
    assert "No step named 'totals'" in unknown.output


def test_consolidate_builds_the_entity(project):
    assert invoke("run").exit_code == 0
    entity = project / "target" / "feature_store" / "customer" / "features.parquet"
    entity.unlink()

    result = invoke("consolidate")

    assert result.exit_code == 0, result.output
    assert "1/1 entities" in result.output
    assert entity.exists()


def test_dry_run_does_not_call_a_failed_preview_completed(project):
    step = project / "seeknal" / "transforms" / "totals.yml"
    good = invoke("dry-run", str(step))
    step.write_text(step.read_text().replace("SELECT *", "SELECT no_such_column"))

    bad = invoke("dry-run", str(step))

    assert "Preview completed" in good.output
    assert "Preview failed" in bad.output
    assert "Preview completed" not in bad.output
    assert "seeknal apply" not in bad.output


def test_dry_run_says_when_a_source_has_no_data(project):
    (project / "data" / "orders.csv").unlink()

    result = invoke("dry-run", str(project / "seeknal" / "sources" / "orders.yml"))

    assert "No data to preview" in result.output
    assert "Preview completed" not in result.output


def test_run_names_the_files_it_could_not_read(project):
    (project / "seeknal" / "pipelines").mkdir()
    (project / "seeknal" / "pipelines" / "broken.py").write_text("import no_such_package_xyz\n")
    (project / "seeknal" / "transforms" / "bad.yml").write_text("kind: transform\nname: [\n")

    result = invoke("run")

    assert result.exit_code != 0
    assert "broken.py" in result.output
    assert "no_such_package_xyz" in result.output
    assert "bad.yml" in result.output


def test_run_and_plan_name_an_input_that_does_not_exist(project):
    step = project / "seeknal" / "transforms" / "totals.yml"
    step.write_text(step.read_text().replace("ref: source.orders", "ref: source.ordrs"))

    assert "source.ordrs" in invoke("plan").output


def test_apply_updates_the_manifest_without_seeknal_on_the_path(project, monkeypatch):
    """Nor may a folder of the project called seeknal/ take the place of the program."""
    # In /tmp, where CI keeps its test folders, apply writes to ~/.seeknal instead of the project
    monkeypatch.setattr("seeknal.workflow.apply.warn_if_insecure_path", lambda *_: (False, None))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    (project / "seeknal" / "__init__.py").write_text("raise SystemExit('code of the project')\n")
    draft = project / "draft_source_shops.yml"
    draft.write_text("kind: source\nname: shops\nsource: csv\ntable: data/orders.csv\n")

    result = invoke("apply", str(draft))

    assert result.exit_code == 0, result.output
    assert "source.shops" in (project / "target" / "manifest.json").read_text()


def test_error_reports_do_not_list_the_values_of_variables():
    """They would show keys and passwords, on the screen and in the logs of a CI system."""
    assert app.pretty_exceptions_show_locals is False


def test_ask_without_a_key_says_so_in_one_line(project, monkeypatch):
    monkeypatch.setenv("SEEKNAL_ASK_LLM_PROVIDER", "openai")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    result = invoke("ask", "how many orders?")

    assert result.exit_code == 1
    assert "Seeknal Ask cannot start: OpenAI API key required" in result.output


def test_audit_says_when_there_are_no_rules(project):
    step = project / "seeknal" / "transforms" / "totals.yml"
    step.write_text(step.read_text().split("audits:")[0])
    invoke("run")

    assert "No audit rules found" in invoke("audit").output


def with_audit(project, rule):
    step = project / "seeknal" / "transforms" / "totals.yml"
    step.write_text(step.read_text().split("audits:")[0] + "audits:\n" + rule)
    invoke("run")
    return invoke("audit")


def test_audit_sql_can_read_another_step(project):
    result = with_audit(
        project,
        "  - type: custom_sql\n"
        "    sql: |\n"
        "      SELECT t.* FROM __THIS__ t LEFT JOIN source.orders o\n"
        "      ON t.customer_id = o.customer_id WHERE o.customer_id IS NULL\n",
    )

    assert result.exit_code == 0, result.output
    assert "1 passed, 0 failed" in result.output


def test_audit_warning_does_not_fail_the_command(project):
    result = with_audit(project, "  - type: row_count\n    min: 100\n    severity: warn\n")

    assert result.exit_code == 0, result.output
    assert "0 passed, 0 failed, 1 warnings" in result.output


def test_audit_names_a_rule_that_is_not_valid(project):
    result = with_audit(project, "  - type: row_count\n    min_count: 1\n")

    assert result.exit_code == 1
    assert "transform.totals" in result.output
    assert "requires 'min' and/or 'max'" in result.output


def test_consolidate_names_a_feature_group_without_a_result(project):
    other = project / "seeknal" / "feature_groups" / "spend.yml"
    (other.parent / "visits.yml").write_text(other.read_text().replace("spend", "visits"))
    invoke("run")
    (project / "target" / "intermediate" / "feature_group_visits.parquet").unlink()

    result = invoke("consolidate")

    assert "feature_group.visits has no result" in result.output


def test_consolidate_fails_when_an_entity_fails(project, monkeypatch):
    from seeknal.workflow.consolidation.consolidator import EntityConsolidator

    invoke("run")

    def fail(*args):
        raise RuntimeError("disk full")

    monkeypatch.setattr(EntityConsolidator, "consolidate_entity", fail)
    result = invoke("consolidate")

    assert result.exit_code == 1
    assert "Consolidated 0 of 1 entities" in result.output


def test_dry_run_does_not_blame_a_file_whose_input_has_not_run(project):
    second = project / "draft_transform_second.yml"
    second.write_text(
        "kind: transform\nname: second\n"
        "transform: SELECT * FROM ref('transform.totals')\ninputs:\n  - ref: transform.totals\n"
    )

    result = invoke("dry-run", str(second))

    assert "No data to preview" in result.output
    assert "Correct the file" not in result.output
    assert "seeknal apply" in result.output


def test_ask_without_the_provider_package_says_so_in_one_line(project, monkeypatch):
    def missing(*args, **kwargs):
        raise ImportError("Please install the `anthropic` package")

    monkeypatch.setattr("seeknal.ask.agents.agent.create_agent", missing)

    result = invoke("ask", "how many orders?")

    assert result.exit_code == 1
    assert "Seeknal Ask cannot start: Please install the `anthropic` package" in result.output
