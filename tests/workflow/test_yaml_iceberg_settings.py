"""Iceberg settings are read when the catalog is used."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from seeknal.workflow.materialization import yaml_integration as yaml_io

Helper = yaml_io.IcebergMaterializationHelper
SETTINGS = {
    "LAKEKEEPER_URI": "https://catalog.example.test",
    "LAKEKEEPER_WAREHOUSE": "sales-warehouse",
    "KEYCLOAK_TOKEN_URL": "https://identity.example.test/token",
    "KEYCLOAK_CLIENT_ID": "sample-client",
    "KEYCLOAK_CLIENT_SECRET": "synthetic-test-value",
}


@pytest.fixture
def services(monkeypatch, tmp_path):
    from seeknal.workflow.materialization.profile_loader import ProfileLoader

    monkeypatch.setattr(ProfileLoader, "DEFAULT_PROFILE_PATH", tmp_path / "none.yml")
    monkeypatch.delenv("LAKEKEEPER_URL", raising=False)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://storage.example.test:9000")
    for name, value in SETTINGS.items():
        monkeypatch.setenv(name, value)
    post = MagicMock()
    post.return_value.json.return_value = {"access_token": "sample"}
    connect = MagicMock()
    monkeypatch.setattr(yaml_io.requests, "post", post)
    monkeypatch.setattr(yaml_io.duckdb, "connect", connect)
    return post, connect


@pytest.mark.parametrize("name", SETTINGS)
@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("value", [None, "  "])
def test_required_settings_before_setup(monkeypatch, services, name, existing, value):
    post, connect = services
    if value is None:
        monkeypatch.delenv(name)
    else:
        monkeypatch.setenv(name, value)
    source = MagicMock()
    with pytest.raises(yaml_io.IcebergMaterializationError, match=name):
        if existing:
            Helper.materialize_view("orders", "sales.orders", mode="append", source_con=source)
        else:
            with Helper.get_duckdb_connection():
                pytest.fail("setup requires a complete configuration")
    source.execute.assert_not_called()
    post.assert_not_called()
    connect.assert_not_called()


@pytest.mark.parametrize("catalog", ["LAKEKEEPER_URI", "LAKEKEEPER_URL", "explicit"])
def test_settings_supplied_after_import(monkeypatch, services, catalog):
    post, connect = services
    uri = SETTINGS["LAKEKEEPER_URI"]
    monkeypatch.delenv("LAKEKEEPER_URI")
    if catalog != "explicit":
        monkeypatch.setenv(catalog, uri)
    with Helper.get_duckdb_connection(uri if catalog == "explicit" else None) as conn:
        assert conn is connect.return_value
        statements = [call.args[0] for call in conn.execute.call_args_list]
        assert any("storage.example.test:9000" in sql for sql in statements)
        assert any(f"{uri}/catalog" in sql for sql in statements)
    conn.close.assert_called_once()
    post.assert_called_once_with(
        SETTINGS["KEYCLOAK_TOKEN_URL"],
        data={
            "grant_type": "client_credentials",
            "client_id": SETTINGS["KEYCLOAK_CLIENT_ID"],
            "client_secret": SETTINGS["KEYCLOAK_CLIENT_SECRET"],
        },
        timeout=30,
    )


def _statements(con):
    return [call.args[0] for call in con.execute.call_args_list]


def _attached(con):
    [sql] = [sql for sql in _statements(con) if "ATTACH" in sql]
    return sql


@pytest.mark.parametrize("mode", ["append", "overwrite"])
@pytest.mark.parametrize("argument", [None, "team's-warehouse"])
def test_configured_warehouse_is_attached(services, mode, argument):
    source = MagicMock()
    Helper.materialize_view(
        "orders", "lake.sales.orders", mode=mode, source_con=source, warehouse=argument
    )
    expected = "team''s-warehouse" if argument else "sales-warehouse"
    assert f"ATTACH '{expected}' AS atlas" in _attached(source)


@pytest.mark.parametrize("section", [
    "materialization:\n  catalog:\n    uri: {uri}\n    warehouse: profile-warehouse\n",
    "source_defaults:\n  iceberg:\n    catalog_uri: {uri}\n    warehouse: profile-warehouse\n",
])
def test_profile_settings_are_used(monkeypatch, services, tmp_path, section):
    monkeypatch.delenv("LAKEKEEPER_URI")
    monkeypatch.delenv("LAKEKEEPER_WAREHOUSE")
    profile = tmp_path / "profiles.yml"
    profile.write_text(section.format(uri="https://profile.example.test/catalog"))
    source = MagicMock()
    Helper.materialize_view(
        "orders", "lake.sales.orders", mode="append", source_con=source, profile_path=profile
    )
    assert "ATTACH 'profile-warehouse'" in _attached(source)
    assert "ENDPOINT 'https://profile.example.test/catalog'" in _attached(source)


def test_catalog_without_sign_in(monkeypatch, services):
    post, connect = services
    for name in ("KEYCLOAK_TOKEN_URL", "KEYCLOAK_CLIENT_ID", "KEYCLOAK_CLIENT_SECRET"):
        monkeypatch.delenv(name)
    with Helper.get_duckdb_connection() as con:
        assert "AUTHORIZATION_TYPE 'none'" in _attached(con)
    post.assert_not_called()


def test_storage_settings_come_only_from_the_environment(monkeypatch, services):
    with Helper.get_duckdb_connection() as con:
        assert "SET s3_access_key_id = ''" in _statements(con)
        con.execute.reset_mock()
    monkeypatch.delenv("AWS_ENDPOINT_URL")
    with Helper.get_duckdb_connection() as con:
        assert not any("s3_" in sql for sql in _statements(con))


def test_missing_settings_mark_the_step_failed(monkeypatch, services):
    monkeypatch.delenv("LAKEKEEPER_WAREHOUSE")
    node = SimpleNamespace(
        id="transform.orders", name="orders", node_type=SimpleNamespace(value="transform"),
        config={"materialization": {"enabled": True, "table": "lake.sales.orders"}},
    )
    with pytest.raises(yaml_io.IcebergMaterializationError, match="LAKEKEEPER_WAREHOUSE") as error:
        Helper.materialize_node(node, source_con=MagicMock())
    assert error.value.required_materialization is True
    assert error.value.failure_category == "preflight_failed"


def test_catalog_attached_to_another_warehouse_is_refused(services):
    source = MagicMock()

    def execute(sql, *args):
        if "ATTACH" in sql:
            raise RuntimeError("database with name atlas already exists")
        result = MagicMock()
        result.fetchone.return_value = (
            ("other-warehouse", "iceberg") if "duckdb_databases" in sql else (1,)
        )
        return result

    source.execute.side_effect = execute
    with pytest.raises(yaml_io.IcebergMaterializationError, match="other-warehouse"):
        Helper.materialize_view("orders", "lake.sales.orders", mode="append", source_con=source)
    assert not any("INSERT" in sql or "CREATE TABLE" in sql for sql in _statements(source))


@pytest.mark.parametrize("mode", [None, "append"])
def test_an_enabled_profile_may_refer_to_variables(monkeypatch, services, tmp_path, mode):
    profile = tmp_path / "profiles.yml"
    profile.write_text(
        "materialization:\n  enabled: true\n  catalog:\n    uri: $SALES_URI\n    warehouse: 12\n"
    )
    monkeypatch.setenv("SALES_URI", "https://profile.example.test")
    source = MagicMock()
    Helper.materialize_view(
        "orders", "atlas.sales.orders", mode=mode, source_con=source, profile_path=profile
    )
    statements = [call.args[0] for call in source.execute.call_args_list]
    assert any("https://profile.example.test/catalog" in sql and "'12'" in sql for sql in statements)
