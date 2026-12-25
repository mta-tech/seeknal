"""DuckDB 1.4.x / 2.x differences that Seeknal works around."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import pytest

from seeknal.dag.manifest import Node, NodeType
from seeknal.utils.duckdb_compat import avoid_stale_file_reads, finish_pending_result
from seeknal.workflow.executors.base import ExecutionContext

OLD_DUCKDB = int(duckdb.__version__.split(".")[0]) < 2


def _unread(con) -> None:
    con.execute("SELECT * FROM range(100)").fetchone()  # one row read, the rest left open


def test_register_works_after_an_unread_result():
    con = duckdb.connect()
    _unread(con)

    finish_pending_result(con)
    con.register("t", pd.DataFrame({"a": [1, 2]}))

    assert con.sql("SELECT count(*) FROM t").fetchall() == [(2,)]


def _rewrite_and_reread(con, path: Path) -> list:
    pd.DataFrame({"customer_id": ["C1", "C2"], "amount": [232, 464]}).to_parquet(path, index=False)
    con.execute(f"SELECT amount FROM '{path}'").fetchall()
    # Same size, same second: DuckDB 1.4.x served the old rows from its file cache.
    pd.DataFrame({"customer_id": ["C1", "C2"], "amount": [1000, 2000]}).to_parquet(path, index=False)
    return con.execute(f"SELECT amount FROM '{path}' ORDER BY 1").fetchall()


def test_a_rewritten_parquet_file_is_read_again(tmp_path):
    for attempt in range(20):
        con = duckdb.connect()
        avoid_stale_file_reads(con)
        assert _rewrite_and_reread(con, tmp_path / f"x{attempt}.parquet") == [(1000,), (2000,)]


def _context(tmp_path: Path) -> ExecutionContext:
    return ExecutionContext(project_name="p", workspace_path=tmp_path, target_path=tmp_path / "target")


def _file_cache(con) -> bool:
    return bool(con.execute("SELECT current_setting('enable_external_file_cache')").fetchone()[0])


def test_run_and_repl_connections_avoid_stale_reads(tmp_path):
    from seeknal.cli.repl import REPL

    run_con = _context(tmp_path).get_duckdb_connection()
    repl_con = REPL(skip_history=True).conn

    for con in (run_con, repl_con):
        assert _file_cache(con) is (not OLD_DUCKDB)


def test_a_feature_group_transform_follows_an_unread_result(tmp_path):
    from seeknal.workflow.executors.feature_group_executor import FeatureGroupExecutor

    ctx = _context(tmp_path)
    _unread(ctx.get_duckdb_connection())
    node = Node(id="feature_group.fg", name="fg", node_type=NodeType.FEATURE_GROUP, config={})

    out = FeatureGroupExecutor(node, ctx)._apply_transform_duckdb(
        pd.DataFrame({"a": [1, 2, 3]}), "SELECT a * 2 AS b FROM source"
    )

    assert out["b"].tolist() == [2, 4, 6]


def test_agent_sql_follows_an_unread_result():
    from seeknal.ask.agents.tools._safe_connection import SafeConnection

    safe = SafeConnection(duckdb.connect())
    safe.execute("SELECT * FROM range(100)").fetchone()

    assert safe.sql("SELECT 42").fetchall() == [(42,)]
    safe.execute("SELECT * FROM range(100)").fetchone()
    safe.register("t", pd.DataFrame({"a": [1]}))
    assert safe.sql("SELECT count(*) FROM t").fetchall() == [(1,)]



def test_parallel_node_connections_avoid_stale_reads(tmp_path):
    from seeknal.workflow.parallel import _connect_node_database

    con = _connect_node_database(str(tmp_path), 2)
    setting = con.execute("SELECT current_setting('enable_external_file_cache')").fetchone()[0]
    assert setting is (not OLD_DUCKDB)
