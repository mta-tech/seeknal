"""Iceberg settings are read when the catalog is used."""

from unittest.mock import MagicMock

import pytest

from seeknal.workflow.materialization import yaml_integration as yaml_io

Helper = yaml_io.IcebergMaterializationHelper
SETTINGS = {
    "LAKEKEEPER_URI": "https://catalog.example.test",
    "AWS_ENDPOINT_URL": "http://storage.example.test:9000",
    "KEYCLOAK_TOKEN_URL": "https://identity.example.test/token",
    "KEYCLOAK_CLIENT_SECRET": "synthetic-test-value",
}


@pytest.fixture
def services(monkeypatch):
    monkeypatch.delenv("LAKEKEEPER_URL", raising=False)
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
            "client_id": Helper.KEYCLOAK_CLIENT_ID,
            "client_secret": SETTINGS["KEYCLOAK_CLIENT_SECRET"],
        },
        timeout=30,
    )
