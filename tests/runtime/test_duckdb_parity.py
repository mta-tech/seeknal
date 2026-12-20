"""Synthetic connection and plan fixtures for the Serving DuckDB policy."""

import duckdb
import pytest

from seeknal.runtime.duckdb_hardening import (
    connect_hardened,
    harden_connection,
    plan_iceberg_direct,
)


def test_settings_applied_before_lock(tmp_path):
    db = str(tmp_path / "sample.duckdb")
    with duckdb.connect(db) as conn:
        conn.execute("CREATE TABLE users (id INT, name VARCHAR)")
        conn.execute("INSERT INTO users VALUES (1, 'Alice'), (2, 'Bob')")
    with connect_hardened(db, read_only=True) as conn:
        assert conn.execute("SELECT * FROM users ORDER BY id").fetchall() == [
            (1, "Alice"),
            (2, "Bob"),
        ]
        assert conn.execute(
            "SELECT current_setting('lock_configuration'), current_setting('disabled_optimizers')"
        ).fetchone() == (True, "statistics_propagation")
        assert conn.execute("SELECT list_transform([1, 2], x -> x + 1)").fetchone() == (
            [2, 3],
        )


@pytest.mark.parametrize(
    "directory",
    [
        "relative/path/",
        "/path/without/slash",
        "/path/../normalized/",
        "/path//double/slash/",
        "",
        123,
    ],
)
def test_refused_directories(directory):
    with duckdb.connect() as conn, pytest.raises(ValueError):
        harden_connection(conn, allowed_directories=[directory])


def test_iceberg_plan_orders_settings_before_lock(tmp_path):
    cfg = {
        "extension_directory": str(tmp_path),
        "allowed_s3_prefixes": ["s3://example/data/"],
        "iceberg_catalogs": {
            "demo": {
                "client_id_env": "ID",
                "client_secret_env": "SECRET",
                "s3": {"key_id_env": "ID", "secret_env": "SECRET"},
            }
        },
    }
    steps = plan_iceberg_direct(cfg, env={"ID": "sample", "SECRET": "sample"})
    assert [step.sql for step in steps[-3:]] == [
        "SET GLOBAL lambda_syntax = 'ENABLE_SINGLE_ARROW'",
        "SET disabled_optimizers = 'statistics_propagation'",
        "SET lock_configuration = true",
    ]
