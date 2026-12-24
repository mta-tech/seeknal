"""A step that runs alone reads the stored results of the steps before it."""

import shutil
from pathlib import Path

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


def read(sql):
    # A new connection each time: DuckDB 1.4 can mix up the contents of a file that is replaced within one second.
    with duckdb.connect() as con:
        return con.execute(sql).fetchall()


def totals(project):
    path = project / "target" / "intermediate" / "transform_totals.parquet"
    return read(f"SELECT customer_id, amount FROM '{path}' ORDER BY 1")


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


FEATURE_GROUP = """kind: feature_group
name: spend
entity:
  name: customer
  join_keys: [customer_id]
materialization:
  event_time_col: event_time
transform: |
  SELECT customer_id, event_time, amount * 1 AS amount FROM {table}
inputs:
  - ref: transform.clean
"""


@pytest.fixture
def feature_project(project):
    """orders -> clean -> feature group spend -> totals"""
    (project / "data" / "orders.csv").write_text(
        "customer_id,amount,event_time\nC1,10,2026-01-01\nC2,20,2026-01-02\n"
    )
    (project / "seeknal" / "feature_groups").mkdir()
    (project / "seeknal" / "feature_groups" / "spend.yml").write_text(FEATURE_GROUP.format(table="source"))
    (project / "seeknal" / "transforms" / "totals.yml").write_text(
        TOTALS.format(table="feature_group.spend").replace("ref: transform.clean", "ref: feature_group.spend")
    )
    return project


@pytest.mark.parametrize("table", ["source", "transform.clean"])
def test_a_changed_feature_group_reads_the_stored_result_of_its_input(feature_project, table):
    step = feature_project / "seeknal" / "feature_groups" / "spend.yml"
    step.write_text(FEATURE_GROUP.format(table=table))
    first = invoke("run")
    assert first.exit_code == 0, first.output
    assert totals(feature_project) == [("C1", 10), ("C2", 20)]
    step.write_text(step.read_text().replace("amount * 1", "amount * 100"))

    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert totals(feature_project) == [("C1", 1000), ("C2", 2000)]


def test_a_feature_group_named_alone_builds_its_missing_input_first(feature_project):
    result = invoke("run", "--nodes", "feature_group.spend")

    assert result.exit_code == 0, result.output
    assert (feature_project / "target" / "intermediate" / "transform_clean.parquet").exists()


def test_a_feature_group_without_the_result_of_its_input_fails(feature_project):
    step = feature_project / "seeknal" / "transforms" / "clean.yml"
    step.write_text(step.read_text() + "tags: [later]\n")

    result = invoke("run", "--nodes", "feature_group.spend", "--exclude-tags", "later")

    assert result.exit_code == 1
    assert "transform.clean" in result.output
    assert "seeknal run" in result.output


def test_a_step_after_a_failed_step_does_not_run_on_old_data(project):
    (project / "seeknal" / "transforms" / "last.yml").write_text(
        "kind: transform\nname: last\ninputs:\n  - ref: transform.totals\n"
        "transform: |\n  SELECT * FROM transform.totals\n"
    )
    assert invoke("run").exit_code == 0
    step = project / "seeknal" / "transforms" / "clean.yml"
    good = step.read_text()
    step.write_text(good.replace("amount > 0", "no_such_column > 0"))
    stored = project / "target" / "intermediate" / "transform_totals.parquet"
    before = stored.stat().st_mtime_ns

    result = invoke("run", "--continue-on-error")

    assert result.exit_code == 1
    assert result.output.count("SKIPPED") == 2
    assert stored.stat().st_mtime_ns == before

    step.write_text(good.replace("amount > 0", "amount > 5"))
    fixed = invoke("run")
    assert fixed.exit_code == 0, fixed.output
    assert totals(project) == [("C1", 10)]


def test_an_environment_uses_the_newest_production_result(project):
    def change_totals(factor):
        step = project / "seeknal" / "transforms" / "totals.yml"
        step.write_text(TOTALS.format(table="transform.clean").replace("SUM(amount)", f"SUM(amount) * {factor}"))
        for command in ("plan", "apply"):
            result = invoke("env", command, "dev")
            assert result.exit_code == 0, result.output
        path = project / "target" / "environments" / "dev" / "intermediate" / "transform_totals.parquet"
        return read(f"SELECT amount FROM '{path}'")

    assert invoke("run").exit_code == 0
    assert change_totals(2) == [(30,)]
    (project / "data" / "orders.csv").write_text("customer_id,amount\nC1,1000\n")
    assert invoke("run", "--full").exit_code == 0

    assert change_totals(3) == [(3000,)]


def test_an_environment_skips_the_steps_after_a_failed_step(project):
    assert invoke("run").exit_code == 0
    assert invoke("env", "plan", "dev").exit_code == 0
    step = project / "seeknal" / "transforms" / "clean.yml"
    step.write_text(step.read_text().replace("amount > 0", "no_such_column > 0"))
    assert invoke("env", "plan", "dev").exit_code == 0

    result = invoke("env", "apply", "dev", "--continue-on-error")

    assert "Skipping totals (upstream failed)" in result.output


def production_file(project, project_name=None):
    store = project / "target" / "offline_store" / (project_name or project.name)
    return store / "customer" / "spend" / "data.parquet"


def feature_store(project):
    return read(f"SELECT amount FROM '{production_file(project)}' ORDER BY 1")


def environment_store(project, environment):
    path = project / "target" / "environments" / environment / "offline_store" / project.name / "customer" / "spend" / "data.parquet"
    return read(f"SELECT amount FROM '{path}' ORDER BY 1")


@pytest.mark.parametrize("environment", ["dev", "feature/login"])
def test_an_environment_does_not_change_the_production_features(feature_project, environment):
    assert invoke("run").exit_code == 0
    step = feature_project / "seeknal" / "feature_groups" / "spend.yml"
    step.write_text(step.read_text().replace("amount * 1", "amount * 100"))

    for command in ("plan", "apply"):
        result = invoke("env", command, environment)
        assert result.exit_code == 0, result.output

    assert feature_store(feature_project) == [(10,), (20,)]
    assert environment_store(feature_project, environment) == [(1000,), (2000,)]

    promoted = CliRunner().invoke(app, ["env", "promote", environment], input="y\n")
    assert promoted.exit_code == 0, promoted.output
    assert invoke("run").exit_code == 0
    assert feature_store(feature_project) == [(1000,), (2000,)]


def test_an_environment_does_not_touch_a_project_with_a_similar_name(feature_project):
    other = production_file(feature_project, f"dev_{feature_project.name}")
    other.parent.mkdir(parents=True)
    duckdb.sql("SELECT 'C9' AS customer_id, 7 AS amount, DATE '2026-01-01' AS event_time").write_parquet(str(other))
    before = other.read_bytes()

    for command in ("plan", "apply"):
        assert invoke("env", command, "dev").exit_code == 0

    assert other.read_bytes() == before
    assert list(other.parent.iterdir()) == [other]
    assert environment_store(feature_project, "dev") == [(10,), (20,)]


def test_environments_with_similar_names_stay_apart(feature_project, monkeypatch):
    first = feature_project / f"b_{feature_project.name}"  # environment a
    second = feature_project / "copy" / feature_project.name  # environment a_b
    for folder, factor in ((first, 2), (second, 3)):
        for name in ("seeknal", "data", "seeknal_project.yml"):
            source = feature_project / name
            folder.mkdir(parents=True, exist_ok=True)
            (shutil.copytree if source.is_dir() else shutil.copy)(source, folder / name)
        step = folder / "seeknal" / "feature_groups" / "spend.yml"
        step.write_text(step.read_text().replace("amount * 1", f"amount * {factor}"))

    for folder, environment in ((first, "a"), (second, "a_b")):
        monkeypatch.chdir(folder)
        for command in ("plan", "apply"):
            assert invoke("env", command, environment).exit_code == 0

    assert environment_store(first, "a") == [(20,), (40,)]
    assert environment_store(second, "a_b") == [(30,), (60,)]


@pytest.fixture
def old_store(feature_project, monkeypatch, tmp_path_factory):
    """Features a run before 2.16 kept in /tmp/feature_store/<project>"""
    from seeknal.workflow.executors import feature_group_executor

    store = tmp_path_factory.mktemp("old_store")
    monkeypatch.setattr(feature_group_executor, "OLD_OFFLINE_STORE", store)
    kept = store / feature_project.name / "customer" / "visits" / "data.parquet"
    kept.parent.mkdir(parents=True)
    duckdb.sql("SELECT 'C1' AS customer_id, 3 AS visits").write_parquet(str(kept))
    return kept


def test_a_new_project_does_not_take_old_features_of_the_same_name(feature_project, old_store):
    assert invoke("run").exit_code == 0

    assert not (feature_project / "target" / "offline_store" / feature_project.name / "customer" / "visits").exists()


def test_a_run_copies_the_features_of_the_old_store_once(feature_project, old_store):
    kept = old_store
    # A project that 2.15 ran: its run state lists the feature group, its features are in /tmp
    assert invoke("run").exit_code == 0
    shutil.rmtree(feature_project / "target" / "offline_store")

    assert invoke("run", "--full").exit_code == 0

    assert feature_store(feature_project) == [(10,), (20,)]
    copied = feature_project / "target" / "offline_store" / feature_project.name / "customer" / "visits"
    assert read(f"SELECT visits FROM '{copied / 'data.parquet'}'") == [(3,)]
    assert kept.exists()  # the old folder is left in place

    duckdb.sql("SELECT 'C1' AS customer_id, 99 AS visits").write_parquet(str(kept))
    assert invoke("run", "--full").exit_code == 0
    assert read(f"SELECT visits FROM '{copied / 'data.parquet'}'") == [(3,)]  # copied once


def test_a_deleted_target_folder_does_not_bring_old_features_back(feature_project, old_store):
    assert invoke("run").exit_code == 0
    shutil.rmtree(feature_project / "target" / "offline_store")
    assert invoke("run", "--full").exit_code == 0  # copies
    shutil.rmtree(feature_project / "target")

    assert invoke("run").exit_code == 0

    assert not (feature_project / "target" / "offline_store" / feature_project.name / "customer" / "visits").exists()


def test_rematerialize_is_refused_for_another_environment(feature_project):
    assert invoke("run").exit_code == 0
    step = feature_project / "seeknal" / "feature_groups" / "spend.yml"
    original = step.read_text()
    for environment, factor in (("staging", 3), ("dev", 100)):
        step.write_text(original.replace("amount * 1", f"amount * {factor}"))
        for command in ("plan", "apply"):
            assert invoke("env", command, environment).exit_code == 0

    def files():
        # The production features are in target/offline_store
        return {f: f.read_bytes() for f in (feature_project / "target").rglob("*") if f.is_file()}

    before = files()
    for extra in ([], ["--dry-run"]):
        result = CliRunner().invoke(app, ["env", "promote", "dev", "staging", "--rematerialize", *extra], input="y\n")
        assert result.exit_code == 1, result.output
        assert "only for production" in result.output
        assert "preview" not in result.output
    assert files() == before


def test_an_input_without_rows_gives_the_next_steps_no_rows(feature_project):
    assert invoke("run").exit_code == 0
    step = feature_project / "seeknal" / "transforms" / "clean.yml"
    step.write_text(step.read_text().replace("amount > 0", "amount > 1000"))

    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert totals(feature_project) == []


def test_an_input_written_as_plain_text_fails(feature_project):
    step = feature_project / "seeknal" / "feature_groups" / "spend.yml"
    step.write_text(step.read_text().replace("- ref: transform.clean", "- transform.clean"))

    result = invoke("run")

    assert result.exit_code == 1
    assert "- ref: transform.clean" in result.output


def test_an_input_without_rows_keeps_text_columns(feature_project):
    (feature_project / "seeknal" / "transforms" / "clean.yml").write_text(
        "kind: transform\nname: clean\ninputs:\n  - ref: source.orders\n"
        "transform: |\n  SELECT * FROM source.orders WHERE amount > 1000\n"
    )
    step = feature_project / "seeknal" / "feature_groups" / "spend.yml"
    step.write_text(step.read_text().replace("SELECT customer_id", "SELECT upper(customer_id) AS customer_id"))
    step = feature_project / "seeknal" / "transforms" / "totals.yml"
    step.write_text(step.read_text().replace("SELECT customer_id", "SELECT upper(customer_id) AS customer_id"))

    for command in (["run"], ["run", "--nodes", "transform.totals"]):
        result = invoke(*command)
        assert result.exit_code == 0, result.output
        assert totals(feature_project) == []


def test_a_feature_group_without_rows_does_not_empty_the_entity(feature_project):
    (feature_project / "seeknal" / "transforms" / "few.yml").write_text(
        "kind: transform\nname: few\ninputs:\n  - ref: source.orders\n"
        "transform: |\n  SELECT * FROM source.orders WHERE amount > 1000\n"
    )
    (feature_project / "seeknal" / "feature_groups" / "aaa.yml").write_text(
        FEATURE_GROUP.format(table="source").replace("name: spend", "name: aaa").replace("transform.clean", "transform.few")
    )

    result = invoke("run")

    assert result.exit_code == 0, result.output
    path = feature_project / "target" / "feature_store" / "customer" / "features.parquet"
    assert read(f"SELECT customer_id, spend.amount FROM '{path}' ORDER BY 1") == [("C1", 10), ("C2", 20)]


@pytest.fixture
def aggregation_project(feature_project):
    """orders -> clean -> aggregation daily -> feature group spend, and -> totals"""
    (feature_project / "seeknal" / "aggregations").mkdir()
    (feature_project / "seeknal" / "aggregations" / "daily.yml").write_text(
        "kind: aggregation\nname: daily\nid_col: customer_id\n"
        "feature_date_col: event_time\napplication_date_col: event_time\n"
        "features:\n  - name: amount\n    basic: [sum]\ninputs:\n  - ref: transform.clean\n"
    )
    (feature_project / "seeknal" / "feature_groups" / "spend.yml").write_text(
        FEATURE_GROUP.format(table="source")
        .replace("ref: transform.clean", "ref: aggregation.daily")
        .replace("amount * 1", "amount_sum")
    )
    (feature_project / "seeknal" / "transforms" / "totals.yml").write_text(
        "kind: transform\nname: totals\ninputs:\n  - ref: aggregation.daily\n"
        "transform: |\n  SELECT customer_id, amount_sum AS amount FROM aggregation.daily\n"
    )
    return feature_project


@pytest.mark.parametrize("command", [["run"], ["run", "--nodes", "feature_group.spend", "--nodes", "transform.totals"]])
def test_steps_after_an_aggregation_read_its_result(aggregation_project, command):
    assert invoke("run").exit_code == 0

    result = invoke(*command)

    assert result.exit_code == 0, result.output
    assert totals(aggregation_project) == [("C1", 10), ("C2", 20)]
    assert feature_store(aggregation_project) == [(10,), (20,)]


def test_an_aggregation_reads_its_own_input(aggregation_project):
    (aggregation_project / "seeknal" / "transforms" / "times_ten.yml").write_text(
        "kind: transform\nname: times_ten\ninputs:\n  - ref: transform.clean\n"
        "transform: |\n  SELECT customer_id, event_time, amount * 10 AS amount FROM transform.clean\n"
    )
    assert invoke("run").exit_code == 0
    assert invoke("run", "--nodes", "transform.times_ten").exit_code == 0

    result = invoke("run", "--nodes", "aggregation.daily")

    assert result.exit_code == 0, result.output
    assert totals(aggregation_project) == [("C1", 10), ("C2", 20)]


@pytest.mark.parametrize(
    "inputs",
    [
        "inputs:\n  - transform.clean\n",
        "inputs:\n  - table: transform.clean\n",
        "inputs:\n  - ref: ''\n",
        "inputs:\n  data: transform.clean\n",
        "inputs: transform.clean\n",
        "inputs: []\n",
        "inputs: null\n",
        "inputs: {}\n",
        "inputs:\n  - ref: transform.missing\n",
    ],
)
def test_an_aggregation_never_guesses_its_input(aggregation_project, inputs):
    (aggregation_project / "seeknal" / "transforms" / "times_ten.yml").write_text(
        "kind: transform\nname: times_ten\ninputs:\n  - ref: transform.clean\n"
        "transform: |\n  SELECT customer_id, event_time, amount * 10 AS amount FROM transform.clean\n"
    )
    assert invoke("run").exit_code == 0
    assert invoke("run", "--nodes", "transform.times_ten").exit_code == 0
    result_file = aggregation_project / "target" / "aggregation" / "daily" / "result.parquet"
    before = result_file.read_bytes()
    step = aggregation_project / "seeknal" / "aggregations" / "daily.yml"
    step.write_text(step.read_text().replace("inputs:\n  - ref: transform.clean\n", inputs))

    result = invoke("run", "--nodes", "aggregation.daily")

    assert result.exit_code == 1, result.output
    assert result_file.read_bytes() == before


def add_monthly(project):
    """A second-order aggregation on the same aggregation as the feature group spend."""
    (project / "seeknal" / "second_order_aggregations").mkdir()
    step = project / "seeknal" / "second_order_aggregations" / "monthly.yml"
    step.write_text(
        "kind: second_order_aggregation\nname: monthly\nid_col: customer_id\nfeature_date_col: event_time\napplication_date_col: event_time\n"
        "source: aggregation.daily\ninputs:\n  - ref: aggregation.daily\n"
        "features:\n  total:\n    basic: [sum]\n    source_feature: amount_sum\n"
    )
    return step


def test_a_second_order_aggregation_runs_after_a_feature_group_on_the_same_aggregation(aggregation_project):
    add_monthly(aggregation_project)

    result = invoke("run")

    assert result.exit_code == 0, result.output
    path = aggregation_project / "target" / "second_order_aggregation" / "monthly" / "result.parquet"
    assert read(f"SELECT * FROM '{path}' ORDER BY 1") == [("C1", 10.0), ("C2", 20.0)]


def test_a_changed_second_order_aggregation_runs_in_an_environment(aggregation_project):
    step = add_monthly(aggregation_project)
    first = invoke("run")
    assert first.exit_code == 0, first.output
    step.write_text(step.read_text().replace("[sum]", "[sum, max]"))

    for command in ("plan", "apply"):
        result = invoke("env", command, "dev")
        assert result.exit_code == 0, result.output

    assert "applied successfully" in result.output


def test_a_changed_feature_group_on_an_aggregation_runs_in_an_environment(aggregation_project):
    assert invoke("run").exit_code == 0
    step = aggregation_project / "seeknal" / "feature_groups" / "spend.yml"
    step.write_text(step.read_text().replace("amount_sum", "amount_sum * 100"))

    for command in ("plan", "apply"):
        result = invoke("env", command, "dev")
        assert result.exit_code == 0, result.output

    assert "applied successfully" in result.output
    assert feature_store(aggregation_project) == [(10,), (20,)]
    assert environment_store(aggregation_project, "dev") == [(1000,), (2000,)]


def promote(*args):
    return CliRunner().invoke(app, ["env", "promote", *args], input="y\n")


@pytest.mark.parametrize("flags", [[], ["--parallel"], ["--continue-on-error"]])
def test_a_failed_apply_exits_with_an_error_and_cannot_be_promoted(project, flags):
    assert invoke("run").exit_code == 0
    step = project / "seeknal" / "transforms" / "totals.yml"
    original = step.read_text()
    step.write_text(original.replace("SUM(amount)", "SUM(amount) * 2"))
    for command in ("plan", "apply"):
        assert invoke("env", command, "dev").exit_code == 0
    # A later apply of the same environment fails: the results of the earlier one must not be promoted
    step.write_text(original.replace("SUM(amount)", "SUM(no_such_column)"))
    assert invoke("env", "plan", "dev").exit_code == 0

    applied = invoke("env", "apply", "dev", *flags)
    dry_run = invoke("env", "apply", "dev", "--dry-run")
    promoted = promote("dev")

    assert applied.exit_code == 1, applied.output
    assert "1 failure(s)" in applied.output
    assert dry_run.exit_code == 0, dry_run.output
    assert promoted.exit_code != 0, promoted.output
    assert "no finished apply" in " ".join(promoted.output.split())
    assert totals(project) == [("C1", 15)]

    step.write_text(original.replace("SUM(amount)", "SUM(amount) * 3"))
    for command in ("plan", "apply"):
        assert invoke("env", command, "dev").exit_code == 0
    assert promote("dev").exit_code == 0
    assert totals(project) == [("C1", 45)]


def test_a_new_plan_must_be_applied_before_it_is_promoted(project):
    assert invoke("run").exit_code == 0
    step = project / "seeknal" / "transforms" / "totals.yml"
    original = step.read_text()
    step.write_text(original.replace("SUM(amount)", "SUM(amount) * 2"))
    for command in ("plan", "apply"):
        assert invoke("env", command, "dev").exit_code == 0
    step.write_text(original.replace("SUM(amount)", "SUM(amount) * 3"))
    assert invoke("env", "plan", "dev").exit_code == 0

    promoted = promote("dev")

    assert promoted.exit_code != 0, promoted.output
    assert totals(project) == [("C1", 15)]


def test_a_changed_aggregation_is_promoted(aggregation_project):
    assert invoke("run").exit_code == 0
    step = aggregation_project / "seeknal" / "aggregations" / "daily.yml"
    step.write_text(step.read_text().replace("basic: [sum]", "basic: [sum, max]"))
    for command in ("plan", "apply"):
        result = invoke("env", command, "dev")
        assert result.exit_code == 0, result.output

    result = promote("dev")

    assert result.exit_code == 0, result.output
    stored = aggregation_project / "target" / "aggregation" / "daily" / "result.parquet"
    assert "amount_max" in [name for name, *_ in read(f"DESCRIBE SELECT * FROM '{stored}'")]


def test_promoting_through_another_environment_reaches_production(project):
    assert invoke("run").exit_code == 0
    step = project / "seeknal" / "transforms" / "totals.yml"
    step.write_text(step.read_text().replace("SUM(amount)", "SUM(amount) * 2"))
    for command in ("plan", "apply"):
        assert invoke("env", command, "dev").exit_code == 0

    to_staging = promote("dev", "staging")
    to_production = promote("staging")

    assert to_staging.exit_code == 0, to_staging.output
    assert to_production.exit_code == 0, to_production.output
    assert "(0 file(s) updated)" not in to_production.output
    assert totals(project) == [("C1", 30)]
