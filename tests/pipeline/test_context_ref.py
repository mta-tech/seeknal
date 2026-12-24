"""ctx.ref reads every step that stores a table, and says so for steps that store none."""

import pandas as pd
import pytest

from seeknal.pipeline.context import PipelineContext


@pytest.fixture
def ctx(tmp_path):
    return PipelineContext(project_path=tmp_path, target_dir=tmp_path / "target", config={})


def store(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"id": rows}).to_parquet(path)


@pytest.mark.parametrize(
    "node_id", ["rule.no_null_names", "exposure.report", "semantic_model.s", "metric.m"]
)
def test_ref_on_a_step_without_a_table_says_so(ctx, node_id):
    with pytest.raises(ValueError, match="stores no result to read.*reads sources, transforms"):
        ctx.ref(node_id)


def test_ref_on_a_model_says_it_stores_a_model_file(ctx):
    with pytest.raises(ValueError, match="stores a trained model file, not a table"):
        ctx.ref("model.churn")


def test_ref_on_a_missing_transform_still_says_not_found(ctx):
    with pytest.raises(ValueError, match="not found"):
        ctx.ref("transform.missing")


def test_ref_reads_an_aggregation_from_where_it_is_stored(ctx, tmp_path):
    store(tmp_path / "target" / "aggregation" / "daily" / "result.parquet", [1, 2])

    assert ctx.ref("aggregation.daily")["id"].tolist() == [1, 2]


def test_a_stored_file_is_read_before_the_message(ctx, tmp_path):
    store(tmp_path / "target" / "intermediate" / "rule_x.parquet", [7])

    assert ctx.ref("rule.x")["id"].tolist() == [7]
