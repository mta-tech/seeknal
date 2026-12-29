"""Storage settings reach DuckDB escaped, and their values stay out of errors."""

from unittest.mock import MagicMock, patch

import duckdb
import pytest

from seeknal.dag.manifest import Node, NodeType
from seeknal.tasks.duckdb.duckdb import DuckDBTask
from seeknal.workflow import dry_run
from seeknal.workflow.executors.base import ExecutionContext
from seeknal.workflow.executors.source_executor import SourceExecutor
from seeknal.workflow.materialization.dispatcher import scrub_secrets
from seeknal.workflow.materialization.operations import DuckDBIcebergExtension
from seeknal.workflow.materialization.yaml_integration import IcebergMaterializationHelper

SECRET = "synthetic'test;value"
KEY_ID = "synthetic'key"


class Connection:
    """Record statements; optionally reject one the way DuckDB does, quoting it."""

    def __init__(self, reject=None):
        self.reject = reject
        self.statements = []

    def execute(self, sql, *args):
        self.statements.append(sql)
        if self.reject and self.reject in sql:
            raise duckdb.ParserException(f"Parser Error: syntax error\n\nLINE 1: {sql}")
        result = MagicMock()
        result.fetchone.return_value = (1,)
        return result

    sql = execute

    def close(self):
        pass


@pytest.fixture(autouse=True)
def settings(monkeypatch):
    for name in ("KEYCLOAK_TOKEN_URL", "KEYCLOAK_CLIENT_ID", "KEYCLOAK_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "LAKEKEEPER_URI": "https://catalog.example.test",
        "LAKEKEEPER_WAREHOUSE": "sales",
        "AWS_ENDPOINT_URL": "http://storage.example.test:9000",
        "AWS_ACCESS_KEY_ID": KEY_ID,
        "AWS_SECRET_ACCESS_KEY": SECRET,
        "S3_ENDPOINT": "storage.example.test:9000",
        "S3_ACCESS_KEY_ID": KEY_ID,
        "S3_SECRET_ACCESS_KEY": SECRET,
    }.items():
        monkeypatch.setenv(name, value)


def _operations(con, tmp_path):
    DuckDBIcebergExtension.configure_s3(con)


def _source(con, tmp_path):
    node = Node(
        id="source.orders", name="orders", node_type=NodeType.SOURCE,
        config={"source": "iceberg", "table": "lake.sales.orders"},
    )
    context = ExecutionContext(
        project_name="sample", workspace_path=tmp_path, target_path=tmp_path / "target"
    )
    SourceExecutor(node, context)._load_iceberg(con, "lake.sales.orders", {})


def _helper(con, tmp_path):
    with patch("seeknal.workflow.materialization.yaml_integration.duckdb.connect", return_value=con):
        with IcebergMaterializationHelper.get_duckdb_connection():
            pass


def _task(con, tmp_path):
    with patch("seeknal.tasks.duckdb.duckdb.duckdb.connect", return_value=con):
        DuckDBTask(name="orders")


def _preview(con, tmp_path):
    with patch("duckdb.connect", return_value=con):
        dry_run._load_iceberg_source("lake.sales.orders", {})


PATHS = [_operations, _source, _helper, _task, _preview]


@pytest.mark.parametrize("configure", PATHS)
def test_values_with_quotes_stay_one_statement(tmp_path, configure):
    con = Connection()
    try:
        configure(con, tmp_path)
    except AttributeError:
        pass  # the stub has no data to return after the settings
    for name, value in (("s3_secret_access_key", SECRET), ("s3_access_key_id", KEY_ID)):
        [sql] = [s for s in con.statements if f"SET {name}" in s]
        assert len(duckdb.extract_statements(sql)) == 1
        assert "'" + value.replace("'", "''") + "'" in sql


@pytest.mark.parametrize("setting", ["s3_secret_access_key", "s3_access_key_id"])
@pytest.mark.parametrize("configure", PATHS)
def test_rejected_setting_is_named_without_its_value(
    tmp_path, caplog, capsys, configure, setting
):
    reported = ""
    try:
        configure(Connection(reject=setting), tmp_path)
    except Exception as exc:
        while exc is not None:
            reported += str(exc)
            exc = exc.__cause__ or exc.__context__
    output = capsys.readouterr()
    reported += output.out + output.err + caplog.text
    assert setting in reported
    assert "synthetic" not in reported


@pytest.mark.parametrize("text", [
    "SET s3_secret_access_key = 'synthetic'",
    "SET s3_secret_access_key='synthetic''synthetic'",
    "AWS_SECRET_ACCESS_KEY=synthetic",
    "KEYCLOAK_CLIENT_SECRET: synthetic",
])
def test_prefixed_secret_names_are_scrubbed(text):
    scrubbed = scrub_secrets(text)
    assert "synthetic" not in scrubbed
    assert "***" in scrubbed
