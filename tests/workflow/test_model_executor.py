"""Tests for ModelExecutor loading training data from stored step results."""

from pathlib import Path

import pandas as pd
import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.dag.manifest import Node, NodeType
from seeknal.workflow.executors.base import ExecutionContext, ExecutorExecutionError
from seeknal.workflow.executors.model_executor import ModelExecutor


def _make_model_node(input_ref: str, name: str = "churn_model") -> Node:
    return Node(
        id=f"model.{name}",
        name=name,
        node_type=NodeType.MODEL,
        config={
            "output_columns": ["prediction"],
            "inputs": [{"ref": input_ref}],
            "training": {
                "label_source": input_ref,
                "label_column": "target",
                "algorithm": "logistic_regression",
                "params": {"max_iter": 100, "random_state": 42},
            },
        },
    )


def _sample_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "x1": [0.0, 0.2, 0.1, 1.0, 0.9, 1.1],
            "x2": [0.1, 0.0, 0.2, 0.9, 1.1, 1.0],
            "target": [0, 0, 0, 1, 1, 1],
        }
    )


def test_model_executor_loads_transform_intermediate_parquet(tmp_path: Path):
    target_path = tmp_path / "target"
    inter_dir = target_path / "intermediate"
    inter_dir.mkdir(parents=True)
    _sample_df().to_parquet(inter_dir / "transform_features.parquet", index=False)

    node = _make_model_node("transform.features")
    ctx = ExecutionContext(
        project_name="demo",
        workspace_path=tmp_path,
        target_path=target_path,
    )
    result = ModelExecutor(node, ctx).run()

    assert result.is_success()
    assert result.row_count == 6
    assert result.output_path is not None and result.output_path.exists()
    assert result.metadata["feature_count"] == 2
    assert result.metadata["training_samples"] == 6


def test_model_executor_loads_ref_prefixed_and_cache_and_aggregation(tmp_path: Path):
    target_path = tmp_path / "target"

    cache_dir = target_path / "cache" / "source"
    cache_dir.mkdir(parents=True)
    _sample_df().to_parquet(cache_dir / "raw_features.parquet", index=False)

    agg_dir = target_path / "aggregation" / "daily_stats"
    agg_dir.mkdir(parents=True)
    _sample_df().to_parquet(agg_dir / "result.parquet", index=False)

    ctx = ExecutionContext(
        project_name="demo",
        workspace_path=tmp_path,
        target_path=target_path,
    )

    res_cache = ModelExecutor(_make_model_node("ref:source.raw_features", "m_cache"), ctx).run()
    assert res_cache.is_success()
    assert res_cache.row_count == 6

    res_agg = ModelExecutor(_make_model_node("aggregation.daily_stats", "m_agg"), ctx).run()
    assert res_agg.is_success()
    assert res_agg.row_count == 6


def test_model_executor_missing_input_reports_checked_paths(tmp_path: Path):
    target_path = tmp_path / "target"
    node = _make_model_node("transform.missing_features")
    ctx = ExecutionContext(
        project_name="demo",
        workspace_path=tmp_path,
        target_path=target_path,
    )

    with pytest.raises(ExecutorExecutionError) as exc_info:
        ModelExecutor(node, ctx).run()

    message = str(exc_info.value)
    assert "transform.missing_features" in message
    assert "transform_missing_features.parquet" in message


def test_model_executor_invalid_ref_raises_clear_error(tmp_path: Path):
    target_path = tmp_path / "target"
    node = _make_model_node("features_only")
    ctx = ExecutionContext(
        project_name="demo",
        workspace_path=tmp_path,
        target_path=target_path,
    )

    with pytest.raises(ExecutorExecutionError, match="expected '<kind>.<name>'"):
        ModelExecutor(node, ctx).run()


def test_model_executor_loads_plain_string_input(tmp_path: Path):
    target_path = tmp_path / "target"
    inter_dir = target_path / "intermediate"
    inter_dir.mkdir(parents=True)
    _sample_df().to_parquet(inter_dir / "transform_features.parquet", index=False)

    node = Node(
        id="model.plain_input",
        name="plain_input",
        node_type=NodeType.MODEL,
        config={
            "output_columns": ["prediction"],
            "inputs": ["transform.features"],
            "training": {
                "label_source": "transform.features",
                "label_column": "target",
                "algorithm": "logistic_regression",
                "params": {"max_iter": 100, "random_state": 42},
            },
        },
    )
    ctx = ExecutionContext(
        project_name="demo",
        workspace_path=tmp_path,
        target_path=target_path,
    )
    result = ModelExecutor(node, ctx).run()

    assert result.is_success()
    assert result.row_count == 6


def test_seeknal_run_source_transform_model(tmp_path: Path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: ml_demo\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/transforms", "seeknal/models"):
        (tmp_path / folder).mkdir(parents=True)

    (tmp_path / "data" / "samples.csv").write_text(
        "x1,x2,target\n"
        "0.0,0.1,0\n"
        "0.2,0.0,0\n"
        "0.1,0.2,0\n"
        "1.0,0.9,1\n"
        "0.9,1.1,1\n"
        "1.1,1.0,1\n"
    )
    (tmp_path / "seeknal" / "sources" / "samples.yml").write_text(
        "kind: source\n"
        "name: samples\n"
        "source: csv\n"
        "table: data/samples.csv\n"
    )
    (tmp_path / "seeknal" / "transforms" / "features.yml").write_text(
        "kind: transform\n"
        "name: features\n"
        "inputs:\n"
        "  - ref: source.samples\n"
        "transform: |\n"
        "  SELECT x1, x2, target FROM source.samples\n"
    )
    (tmp_path / "seeknal" / "models" / "classifier.yml").write_text(
        "kind: model\n"
        "name: classifier\n"
        "output_columns:\n"
        "  - prediction\n"
        "inputs:\n"
        "  - ref: transform.features\n"
        "training:\n"
        "  label_source: transform.features\n"
        "  label_column: target\n"
        "  algorithm: logistic_regression\n"
        "  params:\n"
        "    max_iter: 100\n"
        "    random_state: 42\n"
    )

    result = CliRunner().invoke(app, ["run"])

    assert result.exit_code == 0, result.output
    models_dir = tmp_path / "target" / "models"
    saved = list(models_dir.glob("classifier_logistic_regression_*.pkl"))
    assert len(saved) == 1
