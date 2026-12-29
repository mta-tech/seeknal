"""Iceberg materialization needs a complete configuration before it connects."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.workflow.materialization.config import ConfigurationError
from seeknal.workflow.materialization.dispatcher import MaterializationDispatcher
from seeknal.workflow.materialization.operations import DuckDBIcebergExtension, WriteResult
from seeknal.workflow.materialization.profile_loader import ProfileLoader

OPERATIONS = "seeknal.workflow.materialization.operations"
SIGN_IN = {
    "KEYCLOAK_TOKEN_URL": "https://identity.example.test/token",
    "KEYCLOAK_CLIENT_ID": "sample-client",
    "KEYCLOAK_CLIENT_SECRET": "synthetic-test-value",
}
CATALOG = "https://catalog.example.test"
ENABLED = "materialization:\n  enabled: true\n"


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for name in (
        "LAKEKEEPER_URI", "LAKEKEEPER_URL", "LAKEKEEPER_WAREHOUSE", "LAKEKEEPER_TOKEN",
        "ATLAS_API_URL", "ATLAS_PORTAL_URL", "KEYCLOAK_ISSUER", *SIGN_IN,
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def catalog():
    with (
        patch.object(DuckDBIcebergExtension, "load_extension") as load,
        patch.object(DuckDBIcebergExtension, "configure_s3"),
        patch.object(DuckDBIcebergExtension, "get_oauth2_token", return_value=None) as token,
        patch.object(DuckDBIcebergExtension, "attach_rest_catalog") as attach,
        patch(
            f"{OPERATIONS}.write_to_iceberg", return_value=WriteResult(success=True, row_count=1)
        ) as write,
    ):
        yield MagicMock(load=load, token=token, attach=attach, write=write)


def _dispatch(tmp_path: Path, profile: str = "", **target):
    path = tmp_path / "profiles.yml"
    path.write_text(profile)
    con = MagicMock()
    target = {"type": "iceberg", "table": "lake.sales.orders", "mode": "append", **target}
    result = MaterializationDispatcher(ProfileLoader(profile_path=path)).dispatch(
        con, "transform.orders", [target], node_id="transform.orders"
    )
    con.execute.assert_not_called()
    return result


def _assert_refused(result, catalog, *names):
    assert result.required_failed is True
    [item] = result.results
    assert item["required"] is True
    assert item["failure_category"] == "preflight_failed"
    for name in names:
        assert name in item["error"]
    catalog.token.assert_not_called()
    catalog.load.assert_not_called()
    catalog.attach.assert_not_called()
    catalog.write.assert_not_called()


@pytest.mark.parametrize("options", [
    {"mode": "append"},
    {"mode": "overwrite"},
    {"mode": "upsert", "unique_keys": ["id"]},
])
def test_every_missing_setting_is_named_before_connecting(tmp_path, catalog, monkeypatch, options):
    monkeypatch.setenv("KEYCLOAK_TOKEN_URL", SIGN_IN["KEYCLOAK_TOKEN_URL"])
    result = _dispatch(tmp_path, **options)
    _assert_refused(
        result, catalog, "LAKEKEEPER_URI", "LAKEKEEPER_URL", "LAKEKEEPER_WAREHOUSE",
        "KEYCLOAK_CLIENT_ID", "KEYCLOAK_CLIENT_SECRET",
    )


@pytest.mark.parametrize("missing", ["LAKEKEEPER_URI", "LAKEKEEPER_WAREHOUSE", *SIGN_IN])
@pytest.mark.parametrize("value", [None, "  "])
def test_one_missing_setting_is_named(tmp_path, catalog, monkeypatch, missing, value):
    settings = {"LAKEKEEPER_URI": CATALOG, "LAKEKEEPER_WAREHOUSE": "sales", **SIGN_IN}
    for name, setting in settings.items():
        monkeypatch.setenv(name, setting)
    monkeypatch.delenv(missing) if value is None else monkeypatch.setenv(missing, value)
    result = _dispatch(tmp_path)
    _assert_refused(result, catalog, missing)
    error = result.results[0]["error"]
    assert not any(setting in error for setting in settings.values())


@pytest.mark.parametrize("section", [
    "materialization:\n  catalog:\n    uri: ${LAKEKEEPER_URI}\n"
    "    warehouse: ${LAKEKEEPER_WAREHOUSE}\n",
    "source_defaults:\n  iceberg:\n    catalog_uri: ${LAKEKEEPER_URI}\n"
    "    warehouse: ${LAKEKEEPER_WAREHOUSE}\n",
])
def test_unset_profile_references_are_named(tmp_path, catalog, section):
    _assert_refused(
        _dispatch(tmp_path, section), catalog, "LAKEKEEPER_URI", "LAKEKEEPER_WAREHOUSE"
    )


def test_optional_profile_token_is_not_reported_missing(tmp_path, catalog):
    profile = (
        "materialization:\n  catalog:\n    uri: ${LAKEKEEPER_URI}\n    warehouse: sales\n"
        "    bearer_token: ${LAKEKEEPER_TOKEN}\n"
    )
    result = _dispatch(tmp_path, profile)
    _assert_refused(result, catalog, "LAKEKEEPER_URI")
    assert "LAKEKEEPER_TOKEN" not in result.results[0]["error"]


def test_unset_custom_profile_reference_is_named(tmp_path, catalog):
    profile = (
        f"materialization:\n  catalog:\n    uri: {CATALOG}\n    warehouse: ${{SALES_WAREHOUSE}}\n"
    )
    _assert_refused(_dispatch(tmp_path, profile), catalog, "SALES_WAREHOUSE")


@pytest.mark.parametrize(("environment", "profile", "target"), [
    ({"LAKEKEEPER_URI": CATALOG, "LAKEKEEPER_WAREHOUSE": "sales"}, "", {}),
    ({"LAKEKEEPER_URL": CATALOG, "LAKEKEEPER_WAREHOUSE": "sales"}, "", {}),
    ({}, "", {"catalog_uri": CATALOG, "warehouse": "sales"}),
    ({}, f"materialization:\n  catalog:\n    uri: {CATALOG}\n    warehouse: sales\n", {}),
    (
        {"LAKEKEEPER_URL": CATALOG, "LAKEKEEPER_WAREHOUSE": "sales"},
        "materialization:\n  catalog:\n    uri: ${LAKEKEEPER_URI}\n"
        "    warehouse: ${LAKEKEEPER_WAREHOUSE}\n",
        {},
    ),
    (
        {},
        f"source_defaults:\n  iceberg:\n    catalog_uri: {CATALOG}\n    warehouse: sales\n",
        {},
    ),
    (
        {"LAKEKEEPER_WAREHOUSE": "sales"},
        "source_defaults:\n  iceberg:\n    catalog_uri: ${SALES_CATALOG:" + CATALOG + "}\n",
        {},
    ),
])
def test_configuration_sources_without_sign_in(
    tmp_path, catalog, monkeypatch, environment, profile, target
):
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    result = _dispatch(tmp_path, profile, **target)
    assert result.all_succeeded, result.results
    kwargs = catalog.attach.call_args.kwargs
    assert (kwargs["uri"], kwargs["warehouse_path"]) == (CATALOG, "sales")
    assert kwargs["bearer_token"] is None


def _profile(section, uri, warehouse):
    if section == "source_defaults":
        return f"source_defaults:\n  iceberg:\n    catalog_uri: {uri}\n    warehouse: {warehouse}\n"
    return f"materialization:\n  catalog:\n    uri: {uri}\n    warehouse: {warehouse}\n"


REFERENCES = [
    ("${LAKEKEEPER_URI}", "${LAKEKEEPER_WAREHOUSE}"),
    ("$LAKEKEEPER_URI", "$LAKEKEEPER_WAREHOUSE"),
    ("$lake_uri", "${lake_wh}"),
]


@pytest.mark.parametrize(("uri", "warehouse"), REFERENCES)
@pytest.mark.parametrize("place", ["target", "materialization", "source_defaults"])
def test_unset_references_are_named_wherever_they_are(tmp_path, catalog, place, uri, warehouse):
    if place == "target":
        result = _dispatch(tmp_path, catalog_uri=uri, warehouse=warehouse)
    else:
        result = _dispatch(tmp_path, _profile(place, uri, warehouse))
    _assert_refused(result, catalog, uri.strip("${}"), warehouse.strip("${}"))


@pytest.mark.parametrize(("uri", "warehouse"), REFERENCES)
@pytest.mark.parametrize("place", ["target", "materialization", "source_defaults"])
def test_set_references_are_resolved_wherever_they_are(
    tmp_path, catalog, monkeypatch, place, uri, warehouse
):
    monkeypatch.setenv(uri.strip("${}"), CATALOG)
    monkeypatch.setenv(warehouse.strip("${}"), "sales")
    if place == "target":
        result = _dispatch(tmp_path, catalog_uri=uri, warehouse=warehouse)
    else:
        result = _dispatch(tmp_path, _profile(place, uri, warehouse))
    assert result.all_succeeded, result.results
    kwargs = catalog.attach.call_args.kwargs
    assert (kwargs["uri"], kwargs["warehouse_path"]) == (CATALOG, "sales")


@pytest.mark.parametrize("mode", [{}, {"mode": "upsert", "unique_keys": ["id"]}])
@pytest.mark.parametrize(("environment", "section", "uri", "warehouse"), [
    ({"SALES_URI": CATALOG, "SALES_WH": "12"}, "materialization", "$SALES_URI", "${SALES_WH}"),
    ({"LAKEKEEPER_URI": CATALOG}, "materialization", "${LAKEKEEPER_URI}", 12),
    ({}, "source_defaults", CATALOG, 12),
    ({"LAKEKEEPER_URI": CATALOG, "LAKEKEEPER_WAREHOUSE": "12"}, "", "", ""),
])
def test_an_enabled_profile_is_checked_after_its_settings_are_resolved(
    tmp_path, catalog, monkeypatch, environment, section, uri, warehouse, mode
):
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    profile = _profile(section, uri, warehouse) if section else ""
    if section == "materialization":
        profile = profile.replace("materialization:\n", ENABLED)
    else:
        profile += ENABLED
    result = _dispatch(tmp_path, profile, **mode)
    assert result.all_succeeded, result.results
    if mode.get("mode") == "upsert":
        config = catalog.write.call_args.kwargs["catalog_config"]
        assert (config.uri, config.warehouse) == (CATALOG, "12")
    else:
        kwargs = catalog.attach.call_args.kwargs
        assert (kwargs["uri"], kwargs["warehouse_path"]) == (CATALOG, "12")


@pytest.mark.parametrize(("uri", "warehouse", "message"), [
    ("$SALES_URI", "sales", "must start with http"),
    (CATALOG, "../sales", "cannot contain '..'"),
])
def test_an_enabled_profile_with_an_invalid_setting_is_refused(
    tmp_path, catalog, monkeypatch, uri, warehouse, message
):
    monkeypatch.setenv("SALES_URI", "catalog.example.test")
    profile = _profile("materialization", uri, warehouse)
    result = _dispatch(tmp_path, profile.replace("materialization:\n", ENABLED))
    _assert_refused(result, catalog, message)


def test_an_enabled_profile_without_settings_names_them(tmp_path, catalog):
    _assert_refused(
        _dispatch(tmp_path, ENABLED), catalog, "LAKEKEEPER_URI", "LAKEKEEPER_WAREHOUSE"
    )


def test_one_unset_reference_on_the_target_is_named(tmp_path, catalog):
    result = _dispatch(tmp_path, catalog_uri=CATALOG, warehouse="${SALES_WAREHOUSE}")
    _assert_refused(result, catalog, "SALES_WAREHOUSE")
    assert "catalog address" not in result.results[0]["error"]


def test_reference_that_cannot_be_read_is_a_missing_setting(tmp_path, catalog):
    result = _dispatch(tmp_path, catalog_uri=CATALOG, warehouse="${sales.warehouse}")
    _assert_refused(result, catalog, "the warehouse")


@pytest.mark.parametrize("reference", ["$SALES_TOKEN", "${sales_token}"])
def test_profile_token_reference(tmp_path, catalog, monkeypatch, reference):
    profile = _profile("materialization", CATALOG, "sales") + f"    bearer_token: {reference}\n"
    name = reference.strip("${}")
    _assert_refused(_dispatch(tmp_path, profile), catalog, name)
    monkeypatch.setenv(name, "sample")
    assert _dispatch(tmp_path, profile).all_succeeded
    assert catalog.attach.call_args.kwargs["bearer_token"] == "sample"


def test_dollar_sign_inside_a_token_is_kept(tmp_path, catalog, monkeypatch):
    monkeypatch.setenv("LAKEKEEPER_URI", CATALOG)
    monkeypatch.setenv("LAKEKEEPER_TOKEN", "sam$ple")
    assert _dispatch(
        tmp_path, _profile("materialization", "${LAKEKEEPER_URI}", "sales")
    ).all_succeeded
    assert catalog.attach.call_args.kwargs["bearer_token"] == "sam$ple"


@pytest.mark.parametrize("place", ["target", "materialization", "source_defaults"])
def test_numeric_warehouse_name(tmp_path, catalog, place):
    if place == "target":
        result = _dispatch(tmp_path, catalog_uri=CATALOG, warehouse=12)
    else:
        result = _dispatch(tmp_path, _profile(place, CATALOG, 12))
    assert result.all_succeeded, result.results
    assert catalog.attach.call_args.kwargs["warehouse_path"] == "12"


@pytest.mark.parametrize("profile", [
    "source_defaults: {iceberg: sample}\n",
    "source_defaults: [sample]\n",
])
def test_unreadable_profile_section_fails_the_step(tmp_path, catalog, profile):
    _assert_refused(_dispatch(tmp_path, profile), catalog, "Iceberg settings cannot be read")


def test_profile_address_reference_names_only_the_variables(tmp_path, catalog):
    profile = _profile("materialization", "${LAKEKEEPER_URI}", "sales")
    result = _dispatch(tmp_path, profile, catalog_uri=CATALOG)
    _assert_refused(result, catalog, "LAKEKEEPER_URI", "LAKEKEEPER_URL")
    assert "catalog_uri" not in result.results[0]["error"]


def test_profile_token_needs_no_other_sign_in_settings(tmp_path, catalog, monkeypatch):
    monkeypatch.setenv("KEYCLOAK_CLIENT_ID", "sample-client")
    result = _dispatch(
        tmp_path,
        f"materialization:\n  catalog:\n    uri: {CATALOG}\n    warehouse: sales\n"
        "    bearer_token: sample\n",
    )
    assert result.all_succeeded, result.results
    assert catalog.attach.call_args.kwargs["bearer_token"] == "sample"


def test_governed_catalog_brings_its_own_settings(tmp_path, catalog):
    with patch("seeknal.runtime.catalog_io.get_catalog_io", return_value=MagicMock()):
        assert _dispatch(tmp_path).all_succeeded
        assert _dispatch(tmp_path, warehouse="${SALES_WAREHOUSE}").all_succeeded
        profile = _profile("materialization", "$SALES_URI", "${sales_warehouse}")
        assert _dispatch(tmp_path, profile).all_succeeded


@pytest.mark.parametrize("target", [{}, {"mode": "append"}, {"mode": "overwrite"}])
def test_connection_failure_with_complete_settings_fails_the_step(
    tmp_path, catalog, monkeypatch, target
):
    monkeypatch.setenv("LAKEKEEPER_URI", CATALOG)
    monkeypatch.setenv("LAKEKEEPER_WAREHOUSE", "sales")
    catalog.attach.side_effect = RuntimeError("catalog unreachable")
    result = _dispatch(tmp_path, **target)
    assert result.failed == 1
    assert result.required_failed is True
    assert result.results[0]["required"] is True


@pytest.mark.parametrize("flags", [[], ["--parallel"]])
def test_run_fails_the_step_when_the_catalog_cannot_be_reached(
    tmp_path, catalog, monkeypatch, flags
):
    transforms = tmp_path / "seeknal" / "transforms"
    transforms.mkdir(parents=True)
    (transforms / "orders.yml").write_text(
        "kind: transform\nname: orders\ntransform: SELECT 1 AS id\n"
        "materialization: {enabled: true, table: lake.sales.orders, mode: append}\n"
    )
    monkeypatch.setenv("LAKEKEEPER_URI", CATALOG)
    monkeypatch.setenv("LAKEKEEPER_WAREHOUSE", "sales")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(ProfileLoader, "DEFAULT_PROFILE_PATH", tmp_path / "none.yml")
    catalog.attach.side_effect = RuntimeError("catalog unreachable")
    result = CliRunner().invoke(app, ["run", *flags])
    assert result.exit_code != 0, result.output
    assert "catalog unreachable" in " ".join(result.output.split())
    state = json.loads((tmp_path / "target" / "run_state.json").read_text())
    assert state["nodes"]["transform.orders"]["status"] == "failed"


@pytest.mark.parametrize("flags", [[], ["--parallel"]])
@pytest.mark.parametrize("settings", [
    "", ", catalog_uri: '${LAKEKEEPER_URI}', warehouse: '${LAKEKEEPER_WAREHOUSE}'",
])
def test_run_fails_the_step_and_names_the_settings(
    tmp_path, catalog, monkeypatch, flags, settings
):
    transforms = tmp_path / "seeknal" / "transforms"
    transforms.mkdir(parents=True)
    (transforms / "orders.yml").write_text(
        "kind: transform\nname: orders\ntransform: SELECT 1 AS id\n"
        "materialization: {enabled: true, table: lake.sales.orders, mode: append"
        f"{settings}}}\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(ProfileLoader, "DEFAULT_PROFILE_PATH", tmp_path / "none.yml")
    result = CliRunner().invoke(app, ["run", *flags])
    assert result.exit_code != 0, result.output
    for name in ("LAKEKEEPER_URI", "LAKEKEEPER_WAREHOUSE"):
        assert name in result.output
    state = json.loads((tmp_path / "target" / "run_state.json").read_text())
    assert state["nodes"]["transform.orders"]["status"] == "failed"
    catalog.attach.assert_not_called()



def test_run_uses_the_defaults_of_an_enabled_profile(tmp_path, catalog, monkeypatch):
    transforms = tmp_path / "seeknal" / "transforms"
    transforms.mkdir(parents=True)
    (transforms / "orders.yml").write_text(
        "kind: transform\nname: orders\ntransform: SELECT 1 AS id\n"
        "materialization: {enabled: true, table: lake.sales.orders}\n"
    )
    (tmp_path / "profiles.yml").write_text(ENABLED + _profile("source_defaults", "$SALES_URI", 12))
    monkeypatch.setenv("SALES_URI", CATALOG)
    monkeypatch.chdir(tmp_path)
    result = CliRunner().invoke(app, ["run", "--profile", "profiles.yml"])
    assert result.exit_code == 0, result.output
    kwargs = catalog.attach.call_args.kwargs
    assert (kwargs["uri"], kwargs["warehouse_path"]) == (CATALOG, "12")


def test_the_iceberg_commands_read_an_enabled_profile_with_references(tmp_path, monkeypatch):
    profile = tmp_path / "profiles.yml"
    profile.write_text(
        _profile("materialization", "$SALES_URI", 12).replace("materialization:\n", ENABLED)
    )
    monkeypatch.setenv("SALES_URI", CATALOG)
    shown = CliRunner().invoke(app, ["iceberg", "profile-show", "--profile", str(profile)])
    assert shown.exit_code == 0, shown.output
    assert "$SALES_URI" in shown.output
    with patch.object(ProfileLoader, "_validate_catalog_connection") as connection:
        assert ProfileLoader(profile_path=profile).validate_materialization() is True
    connection.assert_called_once()


def test_a_catalog_that_does_not_answer_is_named(tmp_path):
    profile = tmp_path / "profiles.yml"
    profile.write_text(
        _profile("materialization", "http://127.0.0.1:9", 12).replace("materialization:\n", ENABLED)
    )
    with pytest.raises(ConfigurationError, match="Cannot connect to Lakekeeper catalog"):
        ProfileLoader(profile_path=profile).validate_materialization()


@pytest.mark.parametrize("block", [
    "{}", "{format: parquet}", "{offline: {enabled: true}}", "{enabled: true}",
    "{enabled: false, table: lake.sales.orders}",
])
def test_run_without_an_iceberg_table_needs_no_settings(tmp_path, catalog, monkeypatch, block):
    (tmp_path / "orders.csv").write_text("id\n1\n")
    for folder, text in (
        ("sources", "kind: source\nname: orders\nsource: csv\ntable: orders.csv\n"),
        ("transforms", "kind: transform\nname: totals\ninputs: [{ref: source.orders}]\n"
                       "transform: SELECT count(*) AS n FROM source.orders\n"),
    ):
        (tmp_path / "seeknal" / folder).mkdir(parents=True)
        (tmp_path / "seeknal" / folder / "step.yml").write_text(
            f"{text}materialization: {block}\n"
        )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(ProfileLoader, "DEFAULT_PROFILE_PATH", tmp_path / "none.yml")
    result = CliRunner().invoke(app, ["run"])
    assert result.exit_code == 0, result.output
    catalog.attach.assert_not_called()


@pytest.mark.parametrize("block", ["{type: iceberg}", "{table: lake.sales.orders}"])
def test_run_fails_for_an_incomplete_iceberg_target(tmp_path, catalog, monkeypatch, block):
    transforms = tmp_path / "seeknal" / "transforms"
    transforms.mkdir(parents=True)
    (transforms / "orders.yml").write_text(
        f"kind: transform\nname: orders\ntransform: SELECT 1 AS id\nmaterialization: {block}\n"
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(ProfileLoader, "DEFAULT_PROFILE_PATH", tmp_path / "none.yml")
    assert CliRunner().invoke(app, ["run"]).exit_code != 0
