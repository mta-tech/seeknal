"""Regression tests for #145: Postgres passwords must never reach logs or errors.

DuckDB embeds the full libpq connection string -- password included -- in the
error it raises when a Postgres ATTACH fails. Every ATTACH site must therefore
go through ``attach_postgres`` (which masks the error and detaches the original
exception), and ``mask_password`` must cover quoted values, any case and raw
``@`` inside URL passwords.
"""

from __future__ import annotations

import logging
import re
import traceback
from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import pytest

from seeknal.connections.postgresql import (
    PostgreSQLConfig,
    attach_postgres,
    check_postgresql_connection,
    libpq_quote,
    mask_password,
)

# Hard password: spaces, single and double quotes, '@', backslash.
SECRET = "S3cr3t pw'x\"@\\z"
SECRET_MARKER = "S3cr3t"
# Ordinary password, as in the #145 report; used for the per-site tests.
PLAIN = "S3cr3tPlainPw0rd"


def _all_text(exc: BaseException) -> str:
    """Everything a traceback/log of ``exc`` would print, including its chain."""
    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


class FakeDuckDB:
    """DuckDB stand-in whose Postgres ATTACH fails exactly like DuckDB does."""

    def __init__(self) -> None:
        self.sql: list[str] = []

    def execute(self, sql: str, *args, **kwargs):
        self.sql.append(sql)
        if "ATTACH" in sql and "POSTGRES" in sql.upper():
            m = re.search(r"ATTACH '((?:[^']|'')*)'", sql, re.S)
            dsn = m.group(1).replace("''", "'") if m else "?"
            raise duckdb.IOException(
                f'IO Error: Unable to connect to Postgres at "{dsn}": '
                "connection to server failed: Connection refused"
            )
        return MagicMock()

    def close(self) -> None:
        pass


def _plain_cfg() -> PostgreSQLConfig:
    return PostgreSQLConfig(
        host="db.internal", port=5432, database="sales", user="svc", password=PLAIN
    )


def _cfg() -> PostgreSQLConfig:
    return PostgreSQLConfig(
        host="db.internal", port=5432, database="sales", user="svc", password=SECRET
    )


# ── mask_password ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "text",
    [
        "host=h port=5432 dbname=d user=u password=S3cr3tpw sslmode=prefer",
        "host=h user=u password='S3cr3t with spaces' sslmode=prefer",
        "host=h password='S3cr3t it\\'s' sslmode=prefer",
        "host=h user=u PASSWORD=S3cr3tUP sslmode=prefer",
        "host=h Password = S3cr3tSpaced next=1",
        "postgresql://u:S3cr3tpw@h:5432/d",
        "postgresql://u:S3cr3t@with:at@h/d",
        'IO Error: Unable to connect to Postgres at "host=h password=S3cr3tpw": refused',
        'IO Error: Unable to connect to Postgres at "host=h password=S3cr3tpw sslmode=x"',
    ],
)
def test_mask_password_masks_every_form(text: str) -> None:
    masked = mask_password(text)
    assert SECRET_MARKER not in masked
    assert "***" in masked


def test_mask_password_leaves_other_fields() -> None:
    masked = mask_password("host=h port=5432 dbname=d user=u password=x sslmode=prefer")
    assert masked == "host=h port=5432 dbname=d user=u password=*** sslmode=prefer"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("plain", "plain"),
        ("with space", "'with space'"),
        ("it's", "'it\\'s'"),
        ("back\\slash", "'back\\\\slash'"),
        ('dq"x', "'dq\"x'"),
        ("", "''"),
    ],
)
def test_libpq_quote(value: str, expected: str) -> None:
    assert libpq_quote(value) == expected


def test_to_libpq_string_quotes_password_so_masking_covers_it() -> None:
    dsn = _cfg().to_libpq_string()
    assert "password='S3cr3t pw\\'x\"@\\\\z'" in dsn
    assert SECRET_MARKER not in mask_password(dsn)


# ── attach_postgres ────────────────────────────────────────────────────────


def test_attach_postgres_masks_error_and_detaches_original() -> None:
    con = FakeDuckDB()
    with pytest.raises(duckdb.IOException) as excinfo:
        attach_postgres(con, _cfg().to_libpq_string(), "pg_db", read_only=True)

    exc = excinfo.value
    assert SECRET_MARKER not in str(exc)
    assert "password=***" in str(exc)
    assert exc.__cause__ is None and exc.__suppress_context__ is True
    assert SECRET_MARKER not in _all_text(exc)


def test_attach_postgres_escapes_quotes_for_sql() -> None:
    con = FakeDuckDB()
    with pytest.raises(duckdb.IOException):
        attach_postgres(con, _cfg().to_libpq_string(), '"pg db"')
    sql = con.sql[-1]
    assert sql.startswith("ATTACH '") and sql.endswith('AS "pg db" (TYPE POSTGRES)')
    assert "\\''x" in sql  # the password's ' is doubled inside the SQL literal


def test_attach_postgres_real_duckdb_failure_is_masked() -> None:
    con = duckdb.connect()
    try:
        con.execute("LOAD postgres")
    except Exception:
        try:
            con.execute("INSTALL postgres; LOAD postgres;")
        except Exception:
            pytest.skip("duckdb postgres extension unavailable")
    dsn = (
        "host=127.0.0.1 port=9 dbname=d user=u "
        f"password={libpq_quote(SECRET)} sslmode=disable connect_timeout=2"
    )
    with pytest.raises(Exception) as excinfo:
        attach_postgres(con, dsn, "pg_db")
    assert "Parser Error" not in str(excinfo.value)  # quoting kept the SQL valid
    assert SECRET_MARKER not in _all_text(excinfo.value)


# ── every ATTACH site ──────────────────────────────────────────────────────


def test_check_postgresql_connection_message_is_masked(monkeypatch) -> None:
    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: FakeDuckDB())
    ok, message = check_postgresql_connection(_plain_cfg())
    assert ok is False
    assert SECRET_MARKER not in message


def test_materialization_schema_warning_is_masked(caplog) -> None:
    from seeknal.workflow.materialization.dispatcher import MaterializationDispatcher

    with caplog.at_level(logging.DEBUG):
        MaterializationDispatcher._ensure_pg_schema(FakeDuckDB(), _plain_cfg(), "analytics")
    assert "Could not ensure schema" in caplog.text
    assert SECRET_MARKER not in caplog.text


def test_materialization_attach_error_is_masked() -> None:
    from seeknal.workflow.materialization.postgresql import PostgresMaterializationHelper

    helper = PostgresMaterializationHelper(_plain_cfg(), MagicMock())
    with pytest.raises(Exception) as excinfo:
        helper._attach(FakeDuckDB())
    assert SECRET_MARKER not in _all_text(excinfo.value)


def test_watermark_warning_is_masked(monkeypatch, caplog) -> None:
    from seeknal.workflow import postgresql_metadata

    monkeypatch.setattr(postgresql_metadata.duckdb, "connect", lambda *a, **k: FakeDuckDB())
    params = {"host": "db.internal", "port": 5432, "database": "sales",
              "user": "svc", "password": PLAIN}
    with caplog.at_level(logging.DEBUG):
        result = postgresql_metadata.get_max_watermark(params, "public", "orders", "ts")
    assert result is None
    assert SECRET_MARKER not in caplog.text


def test_source_executor_error_is_masked(tmp_path) -> None:
    from seeknal.dag.manifest import Node, NodeType
    from seeknal.workflow.executors.base import ExecutorExecutionError
    from seeknal.workflow.executors.source_executor import SourceExecutor

    params = {"host": "db.internal", "port": 5432, "database": "sales",
              "user": "svc", "password": PLAIN}
    node = Node(
        id="source.orders",
        name="orders",
        node_type=NodeType.SOURCE,
        config={"source": "postgresql", "table": "orders", "params": params},
    )
    context = SimpleNamespace(
        project_name="p", workspace_path=tmp_path, target_path=tmp_path / "target",
        dry_run=False, verbose=False, materialize_enabled=False, config={},
    )
    executor = SourceExecutor(node, context)
    with pytest.raises(ExecutorExecutionError) as excinfo:
        executor._load_postgresql(FakeDuckDB(), "orders", params)
    assert SECRET_MARKER not in _all_text(excinfo.value)


def test_dry_run_preview_warning_is_masked(monkeypatch, tmp_path, capsys) -> None:
    from seeknal.workflow import dry_run

    monkeypatch.setattr(duckdb, "connect", lambda *a, **k: FakeDuckDB())
    params = {"host": "db.internal", "port": 5432, "database": "sales",
              "user": "svc", "password": PLAIN}
    assert dry_run._load_postgresql_source("orders", params, tmp_path) is None
    captured = capsys.readouterr()
    assert "Could not load PostgreSQL source" in captured.out + captured.err
    assert SECRET_MARKER not in captured.out + captured.err


def test_repl_connect_error_is_masked(monkeypatch, capsys) -> None:
    from seeknal.cli.repl import REPL

    repl = REPL.__new__(REPL)
    repl.conn = FakeDuckDB()
    repl.attached = set()
    monkeypatch.setattr(repl, "_resolve_source", lambda name: name, raising=False)
    repl._connect("postgresql://svc:S3cr3tPlainPw0rd@db.internal:5432/sales")
    captured = capsys.readouterr()
    assert SECRET_MARKER not in captured.out + captured.err


def test_no_raw_postgres_attach_outside_helper() -> None:
    """Every Postgres ATTACH in src goes through attach_postgres (#145)."""
    from pathlib import Path

    import seeknal

    src = Path(seeknal.__file__).parent
    offenders = []
    for path in src.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        for m in re.finditer(r"ATTACH\s*'\{[^}]+\}'[^\n]*\n?[^\n]*TYPE\s+postgres", text, re.I):
            if path.name == "postgresql.py" and "def attach_postgres" in text:
                continue
            offenders.append(f"{path.relative_to(src)}: {m.group(0)[:60]}")
    assert offenders == []
