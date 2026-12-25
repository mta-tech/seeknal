"""SafeConnection checks SQL on every path execute_python code can reach."""

import duckdb
import pandas as pd
import pytest

from seeknal.ask.agents.tools._safe_connection import SafeConnection


@pytest.fixture
def conn():
    raw = duckdb.connect()
    raw.execute("CREATE TABLE sales AS SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) t(id, amount)")
    safe = SafeConnection(raw)
    yield safe
    raw.close()


# --- Normal analysis code keeps working ---------------------------------------------


def test_sql_relation_to_dataframe(conn):
    df = conn.sql("SELECT id, amount FROM sales ORDER BY id").df()
    assert list(df["amount"]) == [10, 20, 30]


def test_execute_then_fetch(conn):
    assert conn.execute("SELECT count(*) FROM sales").fetchone() == (3,)
    assert len(conn.execute("SELECT * FROM sales").df()) == 3


def test_query_is_checked_and_works(conn):
    assert conn.query("SELECT max(amount) FROM sales").fetchall() == [(30,)]


def test_relation_builders(conn):
    rel = conn.table("sales").filter("amount > 10").project("id, amount * 2 AS doubled").order("id")
    assert rel.fetchall() == [(2, 40), (3, 60)]
    assert rel.columns == ["id", "doubled"]
    assert rel.shape == (2, 2)
    assert "doubled" in repr(rel)


def test_relation_aggregate_and_join(conn):
    left = conn.sql("SELECT id, amount FROM sales")
    right = conn.sql("SELECT id, amount * 10 AS big FROM sales")
    joined = left.join(right, "id")
    assert len(joined.fetchall()) == 3
    assert conn.table("sales").aggregate("sum(amount) AS total").fetchall() == [(60,)]


def test_relation_query_with_select(conn):
    rel = conn.sql("SELECT * FROM sales")
    assert rel.query("s", "SELECT sum(amount) FROM s").fetchall() == [(60,)]


def test_register_dataframe_and_from_df(conn):
    conn.register("extra", pd.DataFrame({"x": [1, 2]}))
    assert conn.sql("SELECT sum(x) FROM extra").fetchall() == [(3,)]
    assert conn.from_df(pd.DataFrame({"y": [5]})).fetchall() == [(5,)]


# --- Every SQL-taking path goes through the same check ------------------------------


def test_query_refuses_write(conn):
    with pytest.raises(ValueError):
        conn.query("CREATE TABLE t (i INT)")


def test_query_refuses_file_function(conn):
    with pytest.raises(ValueError, match="read_csv"):
        conn.query("SELECT * FROM read_csv('data.csv')")


def test_execute_result_is_still_checked(conn):
    result = conn.execute("SELECT 1")
    with pytest.raises(ValueError):
        result.execute("CREATE TABLE t (i INT)")


def test_relation_query_refuses_write(conn):
    rel = conn.sql("SELECT * FROM sales")
    with pytest.raises(ValueError):
        rel.query("s", "CREATE TABLE copy AS SELECT * FROM s")


def test_relation_query_refuses_file_function(conn):
    rel = conn.sql("SELECT * FROM sales")
    with pytest.raises(ValueError, match="read_csv"):
        rel.query("s", "SELECT * FROM read_csv('data.csv')")


@pytest.mark.parametrize(
    "build",
    [
        lambda r: r.filter("id IN (SELECT 1 FROM read_csv('data.csv'))"),
        lambda r: r.project("(SELECT count(*) FROM read_parquet('x.parquet'))"),
        lambda r: r.aggregate("count(*)", "(SELECT 1 FROM glob('*'))"),
        lambda r: r.order("(SELECT 1 FROM read_text('x'))"),
    ],
)
def test_relation_expressions_are_checked(conn, build):
    with pytest.raises(ValueError):
        build(conn.table("sales"))


@pytest.mark.parametrize(
    "method",
    ["to_csv", "write_csv", "to_parquet", "write_parquet", "to_table", "to_view",
     "create", "create_view", "insert", "insert_into", "update"],
)
def test_relation_write_methods_are_refused(conn, method):
    rel = conn.table("sales")
    with pytest.raises(AttributeError, match=method):
        getattr(rel, method)


@pytest.mark.parametrize(
    "method",
    ["from_query", "read_csv", "read_parquet", "read_json", "from_csv_auto", "from_parquet",
     "install_extension", "load_extension", "cursor", "duplicate", "executemany",
     "create_function", "register_filesystem", "append"],
)
def test_connection_methods_outside_the_checked_set_are_refused(conn, method):
    with pytest.raises(AttributeError, match=method):
        getattr(conn, method)


def test_refusal_names_the_checked_methods(conn):
    with pytest.raises(AttributeError, match=r"conn\.sql"):
        conn.read_csv


# --- Review round 1 -----------------------------------------------------------------

DUCKDB_2 = int(duckdb.__version__.split(".")[0]) >= 2


@pytest.mark.skipif(not DUCKDB_2, reason="group_by() is new in DuckDB 2")
def test_group_by_result_is_checked(conn):
    grouped = conn.table("sales").group_by("id")
    assert sorted(grouped.agg("sum(amount) AS total").fetchall()) == [(1, 10), (2, 20), (3, 30)]
    with pytest.raises(ValueError, match="read_text"):
        grouped.agg("max((SELECT content FROM read_text('x'))) AS leaked")
    with pytest.raises(AttributeError, match="to_parquet"):
        grouped.agg("count(*)").to_parquet


@pytest.mark.parametrize("name", ["_con", "_write", "_submit"])
def test_relation_private_attributes_are_refused(conn, name):
    with pytest.raises(AttributeError):
        getattr(conn.table("sales"), name)


def test_relation_can_be_copied(conn):
    import copy

    rel = conn.table("sales")
    assert copy.copy(rel) is not None


@pytest.mark.parametrize("name", ["sales", "SALES"])
def test_relation_query_cannot_replace_a_table_or_view(conn, name):
    rel = conn.sql("SELECT 42 AS id, 0 AS amount")
    with pytest.raises(ValueError, match="already"):
        rel.query(name, f"SELECT * FROM {name}")
    assert conn.sql("SELECT count(*) FROM sales").fetchall() == [(3,)]


@pytest.mark.parametrize("value", [b"(SELECT 1 FROM read_text('x'))", bytearray(b"id")])
def test_bytes_arguments_are_refused(conn, value):
    with pytest.raises(TypeError):
        conn.table("sales").order(value)


def test_str_subclass_cannot_hide_sql(conn):
    class Sneaky(str):
        def strip(self, *a):
            return str("SELECT 1")

        def lower(self):
            return str("select 1")

        def upper(self):
            return str("SELECT 1")

    with pytest.raises(ValueError, match="read_text"):
        conn.sql(Sneaky("SELECT content FROM read_text('x')"))
    with pytest.raises(ValueError, match="read_text"):
        conn.table("sales").project(Sneaky("(SELECT content FROM read_text('x'))"))


def test_arrow_result_and_close(conn):
    pytest.importorskip("pyarrow")
    method = "to_arrow_table" if DUCKDB_2 else "fetch_arrow_table"
    assert getattr(conn.execute("SELECT * FROM sales"), method)().num_rows == 3
    conn.close()  # a no-op: the connection belongs to the session
    assert conn.sql("SELECT count(*) FROM sales").fetchall() == [(3,)]


# --- Review round 2 -----------------------------------------------------------------


def test_relation_query_name_can_be_used_again(conn):
    for _ in range(2):
        assert conn.table("sales").query("s", "SELECT count(*) FROM s").fetchall() == [(3,)]
    assert conn.sql("SELECT * FROM sales").query("s", "SELECT sum(amount) FROM s").fetchall() == [(60,)]


def test_relation_query_name_can_be_used_again_in_a_later_turn():
    raw = duckdb.connect()
    raw.execute("CREATE TABLE sales AS SELECT 1 AS amount")
    first, later = SafeConnection(raw), SafeConnection(raw)
    assert first.table("sales").query("s", "SELECT count(*) FROM s").fetchall() == [(1,)]
    assert later.table("sales").query("s", "SELECT sum(amount) FROM s").fetchall() == [(1,)]
    raw.close()


def test_relation_query_may_use_a_builtin_view_name(conn):
    assert conn.sql("SELECT 7 AS n").query("tables", "SELECT n FROM tables").fetchall() == [(7,)]
