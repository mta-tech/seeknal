"""SafeConnection wrapper for DuckDB connections used by execute_python.

Routes all SQL through validate_sql_for_agent() so that Python code cannot
bypass the SQL security blocklist: the connection's SQL methods, the
relations they return, and the SQL text given to relation builders.
"""

import weakref
from typing import Any

import duckdb

from seeknal.utils.duckdb_compat import finish_pending_result

# Connection methods that only read the result of a checked statement.
_CONNECTION_RESULT_METHODS = frozenset({
    "arrow", "description", "df", "fetch_arrow_table", "fetch_df", "fetch_df_chunk",
    "fetch_record_batch", "fetchall", "fetchdf", "fetchmany", "fetchnumpy", "fetchone",
    "pl", "rowcount", "to_arrow_reader", "to_arrow_table", "unregister",
    # DuckDB 2's own advice for a result that was left unread.
    "abort", "complete",
})

# Connection methods that build a relation from a name or a DataFrame.
_CONNECTION_RELATION_METHODS = frozenset({"from_arrow", "from_df", "table", "view"})

# Relation methods that write files or change the database.
_RELATION_WRITE_METHODS = frozenset({
    "create", "create_view", "insert", "insert_into", "to_csv", "to_parquet", "to_table",
    "to_view", "update", "write_csv", "write_parquet",
})


def _exact_str(value: Any) -> str:
    """Return *value* as a plain str, so a str subclass cannot change what is checked."""
    if not isinstance(value, str):
        raise TypeError(f"Pass SQL text as str, not {type(value).__name__}.")
    return str.__str__(value)


def _validate(query: Any) -> str:
    """Check *query* and return the plain str that was checked."""
    from seeknal.ask.security import validate_sql_for_agent

    query = _exact_str(query)
    # Block multi-statement queries (semicolons)
    stripped = query.strip().rstrip(";")
    if ";" in stripped:
        raise ValueError(
            "Multi-statement queries are not allowed. "
            "Execute one statement at a time."
        )
    validate_sql_for_agent(query)
    return query


def _validate_fragment(text: Any) -> str:
    """Check SQL text given to a relation builder (an expression, a name or a query)."""
    text = _exact_str(text)
    try:
        _validate(text)
    except ValueError:
        # Not a whole statement: check it as the expression it is.
        _validate(f"SELECT {text}")
    return text


def _check_args(args: tuple, kwargs: dict) -> tuple[list, dict]:
    """Check every text argument and unwrap SafeRelation arguments."""

    def check(value: Any) -> Any:
        if isinstance(value, (str, bytes, bytearray, memoryview)):
            return _validate_fragment(value)
        if isinstance(value, SafeRelation):
            return value._SafeRelation__rel
        if isinstance(value, (list, tuple)):
            return type(value)(check(item) for item in value)
        return value

    return [check(a) for a in args], {k: check(v) for k, v in kwargs.items()}


def _wrap(result: Any, conn: Any) -> Any:
    """Wrap DuckDB objects (relations, DuckDB 2's grouped relations, connections)."""
    if isinstance(result, duckdb.DuckDBPyConnection):
        return SafeConnection(result)
    if isinstance(result, duckdb.DuckDBPyRelation) or type(result).__module__.startswith(
        ("duckdb", "_duckdb")
    ):
        return SafeRelation(result, conn)
    return result


# Per connection: the view names that SafeRelation.query() made, which it may reuse.
_QUERY_VIEW_NAMES: "weakref.WeakKeyDictionary[Any, set[str]]" = weakref.WeakKeyDictionary()


def _names_table_or_view(conn: Any, name: str) -> bool:
    finish_pending_result(conn)
    rows = conn.sql(
        "SELECT 1 FROM (SELECT view_name AS n FROM duckdb_views() WHERE NOT internal "
        "UNION ALL SELECT table_name FROM duckdb_tables()) WHERE lower(n) = lower($name)",
        params={"name": name},
    ).fetchall()
    return bool(rows)


class SafeRelation:
    """DuckDB relation wrapper: builders check their SQL text, writes are refused."""

    def __init__(self, rel: Any, conn: Any) -> None:
        self.__rel = rel
        self.__conn = conn

    def query(self, view_name: str, sql_query: str) -> Any:
        """Run a checked query over this relation, as view *view_name*."""
        view_name = _validate_fragment(view_name)
        sql_query = _validate(sql_query)
        # DuckDB 1.4 keeps this view: it must not replace a project table or view,
        # but a name an earlier .query() made may be used again.
        made = _QUERY_VIEW_NAMES.setdefault(self.__conn, set())
        if view_name.lower() not in made and _names_table_or_view(self.__conn, view_name):
            raise ValueError(
                f"'{view_name}' already names a table or view. "
                "Give the relation a new name in .query(name, sql)."
            )
        made.add(view_name.lower())
        return _wrap(self.__rel.query(view_name, sql_query), self.__conn)

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        if name in _RELATION_WRITE_METHODS:
            raise AttributeError(
                f"Relation.{name} is not available in execute_python: it writes files or "
                "changes the database. Return the result as a DataFrame with .df() instead."
            )
        attr = getattr(self.__rel, name)
        if not callable(attr):
            return _wrap(attr, self.__conn)

        def checked(*args: Any, **kwargs: Any) -> Any:
            args, kwargs = _check_args(args, kwargs)
            return _wrap(attr(*args, **kwargs), self.__conn)

        return checked

    def __getitem__(self, key: Any) -> Any:
        args, _ = _check_args((key,), {})
        return _wrap(self.__rel[args[0]], self.__conn)

    def __len__(self) -> int:
        return len(self.__rel)

    def __repr__(self) -> str:
        return repr(self.__rel)

    def __str__(self) -> str:
        return str(self.__rel)


class SafeConnection:
    """DuckDB connection wrapper that validates all SQL before execution.

    Uses name-mangling (__conn) to prevent LLM-generated code from
    accessing the underlying connection directly via conn._conn.
    """

    def __init__(self, conn: Any) -> None:
        self.__conn = conn

    def _validate(self, query: str) -> str:
        return _validate(query)

    def sql(self, query: str, *args: Any, **kwargs: Any) -> Any:
        """Execute SQL after validation."""
        query = self._validate(query)
        finish_pending_result(self.__conn)
        return _wrap(self.__conn.sql(query, *args, **kwargs), self.__conn)

    def query(self, query: str, *args: Any, **kwargs: Any) -> Any:
        """Same as sql()."""
        return self.sql(query, *args, **kwargs)

    def register(self, name: str, data: Any) -> "SafeConnection":
        """Register a DataFrame, after any result an earlier execute() left unread."""
        finish_pending_result(self.__conn)
        self.__conn.register(name, data)
        return self

    def execute(self, query: str, *args: Any, **kwargs: Any) -> "SafeConnection":
        """Execute SQL after validation; fetch the result from the returned connection."""
        query = self._validate(query)
        self.__conn.execute(query, *args, **kwargs)
        return self

    def close(self) -> None:
        """Do nothing: the connection belongs to the Ask session, not to this code."""

    def __getattr__(self, name: str) -> Any:
        """Delegate result reads and relation builders to the underlying connection."""
        if name.startswith("_"):
            raise AttributeError(name)
        if name in _CONNECTION_RESULT_METHODS:
            return getattr(self.__conn, name)
        if name in _CONNECTION_RELATION_METHODS:
            method = getattr(self.__conn, name)

            def checked(*args: Any, **kwargs: Any) -> Any:
                args, kwargs = _check_args(args, kwargs)
                finish_pending_result(self.__conn)
                return _wrap(method(*args, **kwargs), self.__conn)

            return checked
        raise AttributeError(
            f"conn.{name} is not available in execute_python. Query the project's "
            "registered views with conn.sql(...), conn.query(...) or conn.execute(...)."
        )
