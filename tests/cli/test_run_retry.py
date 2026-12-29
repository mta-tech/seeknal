"""Tests for retry behaviour in `seeknal run --retry` and `DAGRunner.run(retry=...)`."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.dag.manifest import Manifest, Node, NodeType
from seeknal.workflow.executors.base import ExecutionStatus, ExecutorExecutionError, ExecutorResult
from seeknal.workflow.materialization.dispatcher import MaterializationDispatcher
from seeknal.workflow.materialization.operations import WriteResult
from seeknal.workflow.runner import DAGRunner

runner = CliRunner()


@pytest.fixture
def sql_project(tmp_path: Path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: retry_demo\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/transforms"):
        (tmp_path / folder).mkdir(parents=True)

    (tmp_path / "data" / "orders.csv").write_text("id,amount\n1,10\n2,20\n")
    (tmp_path / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
    )
    (tmp_path / "seeknal" / "transforms" / "broken.yml").write_text(
        "kind: transform\n"
        "name: broken\n"
        "inputs:\n"
        "  - ref: source.orders\n"
        "transform: SELECT missing_column FROM source.orders\n"
    )
    (tmp_path / "seeknal" / "transforms" / "downstream.yml").write_text(
        "kind: transform\n"
        "name: downstream\n"
        "inputs:\n"
        "  - ref: transform.broken\n"
        "transform: SELECT * FROM transform.broken\n"
    )
    return tmp_path


def test_retry_retries_failing_sql_transform_and_fails_run(sql_project: Path):
    result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code != 0
    assert "missing_column" in result.output
    assert "Retry 1/2..." in result.output
    assert "Retry 2/2..." in result.output
    assert "Retry 3/2..." not in result.output
    assert "downstream [RUNNING]" not in result.output
    assert not (sql_project / "target" / "intermediate" / "transform_downstream.parquet").exists()


def test_retry_retries_exception_then_succeeds_and_continues(sql_project: Path):
    calls = {"broken": 0}

    def fake_get_executor(node, ctx):
        mock_exec = MagicMock()
        if node.id == "transform.broken":
            def flaky_run():
                calls["broken"] += 1
                if calls["broken"] <= 2:
                    raise ExecutorExecutionError(node.id, "transient SQL failure")
                return ExecutorResult(
                    node_id=node.id,
                    status=ExecutionStatus.SUCCESS,
                    duration_seconds=0.01,
                    row_count=2,
                    metadata={},
                )

            mock_exec.run.side_effect = flaky_run
        else:
            mock_exec.run.return_value = ExecutorResult(
                node_id=node.id,
                status=ExecutionStatus.SUCCESS,
                duration_seconds=0.01,
                row_count=2,
                metadata={},
            )
        return mock_exec

    with patch("seeknal.workflow.executors.get_executor", side_effect=fake_get_executor):
        result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code == 0, result.output
    assert calls["broken"] == 3
    assert "Retry 1/2..." in result.output
    assert "Retry 2/2..." in result.output
    assert "on retry 2" in result.output


def test_retry_retries_failed_result_without_continue_on_error(sql_project: Path):
    calls = {"broken": 0}

    def fake_get_executor(node, ctx):
        mock_exec = MagicMock()
        if node.id == "transform.broken":
            def fail_once():
                calls["broken"] += 1
                if calls["broken"] == 1:
                    return ExecutorResult(
                        node_id=node.id,
                        status=ExecutionStatus.FAILED,
                        error_message="audit failed temporarily",
                        metadata={},
                    )
                return ExecutorResult(
                    node_id=node.id,
                    status=ExecutionStatus.SUCCESS,
                    row_count=2,
                    metadata={},
                )

            mock_exec.run.side_effect = fail_once
        else:
            mock_exec.run.return_value = ExecutorResult(
                node_id=node.id,
                status=ExecutionStatus.SUCCESS,
                row_count=2,
                metadata={},
            )
        return mock_exec

    with patch("seeknal.workflow.executors.get_executor", side_effect=fake_get_executor):
        result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code == 0, result.output
    assert calls["broken"] == 2
    assert "Retry 1/2..." in result.output
    assert "Retry 2/2..." not in result.output
    assert "on retry 1" in result.output


def test_retry_retries_exception_with_continue_on_error(sql_project: Path):
    calls = {"broken": 0}

    def fake_get_executor(node, ctx):
        mock_exec = MagicMock()
        if node.id == "transform.broken":
            def always_raise():
                calls["broken"] += 1
                raise ExecutorExecutionError(node.id, "still broken")

            mock_exec.run.side_effect = always_raise
        else:
            mock_exec.run.return_value = ExecutorResult(
                node_id=node.id,
                status=ExecutionStatus.SUCCESS,
                row_count=2,
                metadata={},
            )
        return mock_exec

    with patch("seeknal.workflow.executors.get_executor", side_effect=fake_get_executor):
        result = runner.invoke(app, ["run", "--retry", "2", "--continue-on-error"])

    assert result.exit_code != 0
    assert calls["broken"] == 3
    assert "Retry 1/2..." in result.output
    assert "Retry 2/2..." in result.output


def test_retry_suppressed_when_iceberg_commit_requires_reconciliation(sql_project: Path):
    calls = {"broken": 0}

    def fake_get_executor(node, ctx):
        mock_exec = MagicMock()
        if node.id == "transform.broken":
            def fail_reconcile():
                calls["broken"] += 1
                return ExecutorResult(
                    node_id=node.id,
                    status=ExecutionStatus.FAILED,
                    error_message="commit outcome unknown",
                    metadata={"failure_category": "commit_unknown"},
                )

            mock_exec.run.side_effect = fail_reconcile
        else:
            mock_exec.run.return_value = ExecutorResult(
                node_id=node.id,
                status=ExecutionStatus.SUCCESS,
                row_count=2,
                metadata={},
            )
        return mock_exec

    with patch("seeknal.workflow.executors.get_executor", side_effect=fake_get_executor):
        result = runner.invoke(app, ["run", "--retry", "2", "--continue-on-error"])

    assert result.exit_code != 0
    assert calls["broken"] == 1
    assert "reconciliation" in result.output.lower()
    assert "Retry 1/2..." not in result.output


def _two_iceberg_targets(project: Path, first_mode: str):
    (project / "seeknal" / "transforms" / "broken.yml").write_text(
        "kind: transform\nname: broken\ninputs:\n  - ref: source.orders\n"
        "transform: SELECT * FROM source.orders\n"
        "materializations:\n"
        f"  - {{type: iceberg, table: lake.sales.first, mode: {first_mode}}}\n"
        "  - {type: iceberg, table: lake.sales.second, mode: append}\n"
    )
    writes = []

    def write(self, con, view_name, target):
        writes.append(target["table"])
        if target["table"].endswith("second"):
            raise RuntimeError("catalog unreachable")
        return WriteResult(success=True, row_count=2)

    return writes, patch.object(MaterializationDispatcher, "_materialize_iceberg", write)


def test_retry_does_not_append_rows_a_second_time(sql_project: Path):
    writes, patched = _two_iceberg_targets(sql_project, "append")
    with patched:
        result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code != 0
    assert writes == ["lake.sales.first", "lake.sales.second"]
    assert "appended" in result.output


def test_retry_repeats_a_step_that_replaces_its_rows(sql_project: Path):
    writes, patched = _two_iceberg_targets(sql_project, "overwrite")
    with patched:
        result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code != 0
    assert writes.count("lake.sales.first") == 3


def test_dag_runner_retries_without_continue_on_error(tmp_path: Path):
    manifest = Manifest(project="retry_demo")
    manifest.add_node(
        Node(id="transform.flaky", name="flaky", node_type=NodeType.TRANSFORM, config={})
    )

    dag_runner = DAGRunner(manifest, target_path=tmp_path / "target")
    calls = {"n": 0}

    def flaky_exec(node):
        calls["n"] += 1
        if calls["n"] < 3:
            raise ExecutorExecutionError("transform.flaky", "boom")
        return {"status": "success", "row_count": 1}

    with patch.object(dag_runner, "_execute_by_type", side_effect=flaky_exec):
        summary = dag_runner.run(full=True, retry=2, continue_on_error=False)

    assert calls["n"] == 3
    assert summary.successful_nodes == 1
    assert summary.failed_nodes == 0


def test_dag_runner_retry_fails_after_exhausting_retries(tmp_path: Path):
    manifest = Manifest(project="retry_demo")
    manifest.add_node(
        Node(id="transform.broken", name="broken", node_type=NodeType.TRANSFORM, config={})
    )
    manifest.add_node(
        Node(id="transform.after", name="after", node_type=NodeType.TRANSFORM, config={})
    )

    dag_runner = DAGRunner(manifest, target_path=tmp_path / "target")
    calls = []

    def always_fail(node):
        calls.append(node.id)
        raise ExecutorExecutionError(node.id, "boom")

    with patch.object(dag_runner, "_execute_by_type", side_effect=always_fail):
        summary = dag_runner.run(full=True, retry=2, continue_on_error=False)

    assert calls == ["transform.broken", "transform.broken", "transform.broken"]
    assert summary.failed_nodes == 1
    assert summary.successful_nodes == 0


def test_retry_success_preserves_state_and_iceberg_metadata(tmp_path: Path, monkeypatch):
    import json

    def run_iceberg_project(subdir: str, fail_once: bool) -> dict:
        proj = tmp_path / subdir
        (proj / "seeknal" / "sources").mkdir(parents=True)
        (proj / "seeknal_project.yml").write_text(f"name: {subdir}\nversion: 1.0.0\n")
        (proj / "seeknal" / "sources" / "events.yml").write_text(
            "kind: source\nname: events\nsource: iceberg\ntable: cat.ns.events\n"
        )
        monkeypatch.chdir(proj)
        calls = {"n": 0}
        meta = {
            "iceberg_snapshot_id": "snap-1",
            "iceberg_table_ref": "cat.ns.events",
            "last_watermark": "2026-01-02T00:00:00",
        }

        def fake_get_executor(node, ctx):
            mock_exec = MagicMock()

            def run_fn():
                calls["n"] += 1
                if fail_once and calls["n"] == 1:
                    raise ExecutorExecutionError(node.id, "transient failure")
                return ExecutorResult(
                    node_id=node.id,
                    status=ExecutionStatus.SUCCESS,
                    row_count=5,
                    metadata=dict(meta),
                )

            mock_exec.run.side_effect = run_fn
            return mock_exec

        with patch("seeknal.workflow.executors.get_executor", side_effect=fake_get_executor):
            res = runner.invoke(app, ["run", "--retry", "2"])
        assert res.exit_code == 0, res.output
        state = json.loads((proj / "target" / "run_state.json").read_text())
        return state["nodes"]["source.events"]

    first_try = run_iceberg_project("first_try", fail_once=False)
    retried = run_iceberg_project("retried", fail_once=True)

    for key in ("status", "row_count", "hash", "metadata", "iceberg_snapshot_id", "iceberg_table_ref", "last_watermark"):
        assert retried[key] == first_try[key], f"mismatch for {key}: {retried} vs {first_try}"


def test_dag_runner_retry_success_preserves_state_metadata_and_watermarks(tmp_path: Path):
    def run_once(subdir: str, fail_once: bool):
        manifest = Manifest(project="retry_demo")
        manifest.add_node(
            Node(
                id="source.events",
                name="events",
                node_type=NodeType.SOURCE,
                config={"source": "iceberg", "table": "cat.ns.events"},
            )
        )
        dag_runner = DAGRunner(manifest, target_path=tmp_path / subdir / "target")
        calls = {"n": 0}
        meta = {
            "status": "success",
            "row_count": 7,
            "iceberg_snapshot_id": "snap-9",
            "iceberg_snapshot_timestamp": "2026-01-02T00:00:00",
            "iceberg_table_ref": "cat.ns.events",
            "last_watermark": "2026-01-02T00:00:00",
            "pg_last_watermark": "2026-01-03T00:00:00",
            "pg_time_column": "updated_at",
        }

        def exec_fn(node):
            calls["n"] += 1
            if fail_once and calls["n"] == 1:
                raise ExecutorExecutionError(node.id, "transient failure")
            return dict(meta)

        with patch.object(dag_runner, "_execute_by_type", side_effect=exec_fn):
            summary = dag_runner.run(full=True, retry=2, continue_on_error=False)
        assert summary.successful_nodes == 1
        assert summary.failed_nodes == 0
        return dag_runner.run_state.nodes["source.events"]

    first_try = run_once("first_try", fail_once=False)
    retried = run_once("retried", fail_once=True)

    assert retried.status == first_try.status == "success"
    assert retried.row_count == first_try.row_count == 7
    assert retried.fingerprint is not None
    assert retried.fingerprint == first_try.fingerprint
    assert retried.metadata == first_try.metadata
    assert "error" not in retried.metadata
    assert retried.iceberg_snapshot_id == first_try.iceberg_snapshot_id == "snap-9"
    assert retried.iceberg_snapshot_timestamp == first_try.iceberg_snapshot_timestamp == "2026-01-02T00:00:00"
    assert retried.iceberg_table_ref == first_try.iceberg_table_ref == "cat.ns.events"
    assert retried.last_watermark == first_try.last_watermark == "2026-01-02T00:00:00"
    assert retried.pg_last_watermark == first_try.pg_last_watermark == "2026-01-03T00:00:00"
    assert retried.pg_time_column == first_try.pg_time_column == "updated_at"


def test_retry_failed_result_prints_message(sql_project: Path):
    calls = {"broken": 0}

    def fake_get_executor(node, ctx):
        mock_exec = MagicMock()
        if node.id == "transform.broken":
            def fail_twice():
                calls["broken"] += 1
                if calls["broken"] <= 2:
                    return ExecutorResult(
                        node_id=node.id,
                        status=ExecutionStatus.FAILED,
                        error_message=f"bad attempt {calls['broken']}",
                        metadata={},
                    )
                return ExecutorResult(
                    node_id=node.id,
                    status=ExecutionStatus.SUCCESS,
                    row_count=1,
                    metadata={},
                )

            mock_exec.run.side_effect = fail_twice
        else:
            mock_exec.run.return_value = ExecutorResult(
                node_id=node.id,
                status=ExecutionStatus.SUCCESS,
                row_count=1,
                metadata={},
            )
        return mock_exec

    with patch("seeknal.workflow.executors.get_executor", side_effect=fake_get_executor):
        result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code == 0, result.output
    assert "Retry 1 failed: bad attempt 2" in result.output


def test_retry_logs_initial_failure_once(sql_project: Path):
    result = runner.invoke(app, ["run", "--retry", "2"])

    assert result.exit_code != 0
    log_files = list((sql_project / "target" / "logs").glob("run_*.log"))
    assert len(log_files) == 1
    content = log_files[0].read_text()
    broken_failed_lines = [
        line for line in content.splitlines()
        if "transform.broken" in line and "FAILED" in line
    ]
    assert len(broken_failed_lines) == 3, content
    assert "(attempt 1/3)" in content
    assert "(attempt 2/3)" in content
    assert "(attempt 3/3)" in content
