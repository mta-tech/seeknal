"""A Python step's time limit: its run_timeout, else SEEKNAL_PYTHON_TIMEOUT, else 1800 seconds."""

import subprocess
from unittest.mock import patch

import pytest

from seeknal.dag.manifest import Node, NodeType
from seeknal.pipeline.decorators import transform
from seeknal.workflow.executors.base import ExecutionContext, ExecutionStatus
from seeknal.workflow.executors.python_executor import PythonExecutor


def executor(tmp_path, **config):
    pipeline = tmp_path / "slow.py"
    pipeline.write_text(
        "from seeknal.pipeline import transform\n\n"
        "@transform(name='slow')\ndef slow(ctx):\n    return None\n"
    )
    node = Node(
        id="transform.slow",
        name="slow",
        node_type=NodeType.TRANSFORM,
        config=config,
        file_path=str(pipeline),
    )
    context = ExecutionContext(
        project_name="shop", workspace_path=tmp_path, target_path=tmp_path / "target"
    )
    return PythonExecutor(node, context)


def run_with_timeout_seen(step):
    """Run the step with `uv run` replaced; return (result, timeout passed to it)."""
    seen = {}

    def fake_run(cmd, **kwargs):
        seen["timeout"] = kwargs.get("timeout")
        raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout"))

    with patch("seeknal.workflow.executors.python_executor.subprocess.run", fake_run):
        result = step.execute()
    return result, seen.get("timeout")


@pytest.mark.parametrize(
    "config, env, expected",
    [
        ({"run_timeout": 5}, "60", 5),
        ({}, "60", 60),
        ({}, "", 1800),
        ({}, None, 1800),
    ],
)
def test_the_step_setting_comes_first_then_the_project_setting(
    tmp_path, monkeypatch, config, env, expected
):
    monkeypatch.delenv("SEEKNAL_PYTHON_TIMEOUT", raising=False)
    if env is not None:
        monkeypatch.setenv("SEEKNAL_PYTHON_TIMEOUT", env)

    result, timeout = run_with_timeout_seen(executor(tmp_path, **config))

    assert timeout == expected
    assert result.status == ExecutionStatus.FAILED
    assert f"timed out after {expected} seconds" in result.error_message
    assert "run_timeout" in result.error_message
    assert "SEEKNAL_PYTHON_TIMEOUT" in result.error_message


@pytest.mark.parametrize("env", ["ten", "0", "-5", "1.5", "\u00b2"])
def test_a_bad_project_setting_fails_the_step_before_it_starts(tmp_path, monkeypatch, env):
    monkeypatch.setenv("SEEKNAL_PYTHON_TIMEOUT", env)

    result, timeout = run_with_timeout_seen(executor(tmp_path))

    assert timeout is None  # `uv run` was not started
    assert result.status == ExecutionStatus.FAILED
    assert "SEEKNAL_PYTHON_TIMEOUT must be a positive whole number" in result.error_message


@pytest.mark.parametrize("value", [0, -1, 1.5, "60", True])
def test_the_decorator_refuses_a_bad_run_timeout(value):
    with pytest.raises(ValueError, match="run_timeout must be a positive whole number"):
        transform(name="slow", run_timeout=value)


STEPS = {
    "transform": "@transform(name='slow', run_timeout=7200, timeout=15)",
    "feature_group": "@feature_group(name='slow', entity='user', run_timeout=7200, timeout=15)",
    "second_order_aggregation": (
        "@second_order_aggregation(name='slow', id_col='user_id', feature_date_col='day', "
        "features={'amount': {'basic': ['sum']}}, run_timeout=7200, timeout=15)"
    ),
}


@pytest.mark.parametrize("kind", sorted(STEPS))
def test_run_timeout_reaches_the_step_and_leaves_params_alone(tmp_path, kind):
    from seeknal.workflow.dag import DAGBuilder

    pipelines = tmp_path / "seeknal" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "slow.py").write_text(
        f"from seeknal.pipeline.decorators import {kind}\n"
        f"{STEPS[kind]}\ndef slow(ctx):\n    return None\n"
    )
    builder = DAGBuilder(project_path=tmp_path)
    builder.build()
    yaml_data = builder.get_node(f"{kind}.slow").yaml_data

    assert yaml_data["run_timeout"] == 7200
    assert yaml_data["params"]["timeout"] == 15  # a step's own `timeout` param is untouched


def test_run_timeout_does_not_change_the_step_hash(tmp_path):
    from seeknal.workflow.state import calculate_node_hash

    path = tmp_path / "slow.py"
    path.write_text("x = 1\n")
    plain = {"kind": "transform", "name": "slow", "params": {}}

    assert calculate_node_hash({**plain, "run_timeout": 60}, path) == calculate_node_hash(plain, path)


def test_a_second_order_aggregation_shows_the_time_out_message(tmp_path):
    from seeknal.workflow.executors.base import ExecutorExecutionError
    from seeknal.workflow.executors.second_order_aggregation_executor import (
        SecondOrderAggregationExecutor,
    )

    step = executor(tmp_path, run_timeout=5)
    step.node.node_type = NodeType.SECOND_ORDER_AGGREGATION

    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout"))

    soa = SecondOrderAggregationExecutor(step.node, step.context)
    with patch("seeknal.workflow.executors.python_executor.subprocess.run", fake_run):
        with pytest.raises(ExecutorExecutionError, match="timed out after 5 seconds.*run_timeout"):
            soa._execute_python_preprocessing()
