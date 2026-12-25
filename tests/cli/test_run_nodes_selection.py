"""`seeknal run --nodes` runs the named steps, plus inputs that were never built."""

import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app


def invoke(*args):
    return CliRunner().invoke(app, list(args))


@pytest.fixture
def project(tmp_path, monkeypatch):
    """orders -> a -> b -> c, with no earlier run."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/transforms"):
        (tmp_path / folder).mkdir(parents=True)
    (tmp_path / "data" / "orders.csv").write_text("id,amount\n1,10\n2,20\n")
    (tmp_path / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
    )
    for name, ref in (("a", "source.orders"), ("b", "transform.a"), ("c", "transform.b")):
        (tmp_path / "seeknal" / "transforms" / f"{name}.yml").write_text(
            f"kind: transform\nname: {name}\ninputs:\n  - ref: {ref}\ntransform: SELECT * FROM {ref}\n"
        )
    return tmp_path


def built(project):
    folder = project / "target" / "intermediate"
    return sorted(p.stem for p in folder.glob("*.parquet")) if folder.exists() else []


def test_named_step_builds_its_missing_inputs_but_not_later_steps(project):
    result = invoke("run", "--nodes", "transform.b")

    assert result.exit_code == 0, result.output
    assert built(project) == ["source_orders", "transform_a", "transform_b"]
    assert "--nodes also runs 2 upstream node(s)" in " ".join(result.output.split())


def test_named_step_reuses_stored_inputs(project):
    assert invoke("run").exit_code == 0
    stored_a = project / "target" / "intermediate" / "transform_a.parquet"
    stored_c = project / "target" / "intermediate" / "transform_c.parquet"
    a_before, c_before = stored_a.stat().st_mtime_ns, stored_c.stat().st_mtime_ns

    result = invoke("run", "--nodes", "transform.b")

    assert result.exit_code == 0, result.output
    assert stored_a.stat().st_mtime_ns == a_before
    assert stored_c.stat().st_mtime_ns == c_before
    assert "upstream node(s) that have no stored result" not in result.output


def test_with_downstream_also_runs_later_steps(project):
    result = invoke("run", "--nodes", "transform.b", "--with-downstream")

    assert result.exit_code == 0, result.output
    assert built(project) == ["source_orders", "transform_a", "transform_b", "transform_c"]


def test_with_downstream_needs_nodes(project):
    result = invoke("run", "--with-downstream")

    assert result.exit_code == 1
    assert "--with-downstream needs --nodes" in result.output
    assert built(project) == []


def plan(*args):
    result = invoke("run", "--show-plan", *args)
    assert result.exit_code == 0, result.output
    return " ".join(result.output.split())


def add_rule(project, name, ref):
    (project / "seeknal" / "rules").mkdir(exist_ok=True)
    (project / "seeknal" / "rules" / f"{name}.yml").write_text(
        f"kind: rule\nname: {name}\ninputs:\n  - ref: {ref}\n"
        'rule:\n  type: "null"\n  columns: [id]\nparams:\n  severity: error\n'
    )


def test_rules_on_the_nodes_of_the_run_also_run(project):
    add_rule(project, "b_has_ids", "transform.b")
    add_rule(project, "c_has_ids", "transform.c")

    out = plan("--nodes", "transform.b")

    assert "RUN b_has_ids" in out
    assert "RUN c_has_ids" not in out


def test_an_input_that_names_no_step_does_not_crash_the_selection(project):
    (project / "seeknal" / "transforms" / "b.yml").write_text(
        "kind: transform\nname: b\ninputs:\n  - ref: transform.a\n  - ref: transform.typo\n"
        "transform: SELECT * FROM transform.a\n"
    )

    result = invoke("run", "--show-plan", "--nodes", "transform.b")

    assert not isinstance(result.exception, KeyError), result.output
    assert "RUN b" in " ".join(result.output.split())


def test_the_upstream_notice_leaves_out_excluded_nodes(project):
    step = project / "seeknal" / "transforms" / "a.yml"
    step.write_text(step.read_text() + "tags: [later]\n")

    out = plan("--nodes", "transform.b", "--exclude-tags", "later")

    assert "SKIP a" in out
    assert "--nodes also runs 1 upstream node(s) that have no stored result yet: source.orders" in out


def test_include_missing_upstream_stops_at_built_nodes():
    from seeknal.workflow.state import include_missing_upstream

    upstream = {"c": {"b"}, "b": {"a"}, "a": {"s"}, "s": set()}

    assert include_missing_upstream({"c"}, upstream, lambda n: False) == {"c", "b", "a", "s"}
    assert include_missing_upstream({"c"}, upstream, lambda n: n == "a") == {"c", "b"}
    assert include_missing_upstream({"c"}, upstream, lambda n: True) == {"c"}


def test_a_trained_model_counts_as_built(tmp_path):
    from seeknal.workflow.executors.base import has_stored_result

    from seeknal.workflow.executors.model_executor import ALGORITHM_REGISTRY

    algorithm = next(iter(ALGORITHM_REGISTRY))
    assert not has_stored_result(tmp_path, "model", "churn")
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / f"churn_v2_{algorithm}_1700000000.pkl").write_bytes(b"")

    assert not has_stored_result(tmp_path, "model", "churn")  # that is model churn_v2
    assert has_stored_result(tmp_path, "model", "churn_v2")

    (tmp_path / "models" / f"churn_{algorithm}_1700000000.pkl").write_bytes(b"")

    assert has_stored_result(tmp_path, "model", "churn")
