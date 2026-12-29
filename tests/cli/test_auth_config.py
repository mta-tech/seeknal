"""Tests for `seeknal auth config` set/show and `auth login --host` one-step setup."""

from __future__ import annotations

import json

import httpx
import pytest
from typer.testing import CliRunner

import seeknal.cli.auth as auth_mod
from seeknal.cli.auth import auth_app

runner = CliRunner()


_ATLAS_ENV_VARS = (
    "ATLAS_API_URL", "ATLAS_PORTAL_URL", "ATLAS_API_TOKEN", "ATLAS_ENVIRONMENT",
    "KEYCLOAK_ISSUER", "KEYCLOAK_URL", "KEYCLOAK_CLIENT_ID", "ATLAS_GOVERNANCE",
    "SEEKNAL_OWN_ICEBERG_CATALOGS",
)


def _isolate_config(monkeypatch, tmp_path):
    """Use a temp config file and ignore the developer's own Atlas env vars."""
    for name in _ATLAS_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    path = tmp_path / "atlas.json"
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(path))
    return path


def test_config_set_host_derives_and_persists(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    result = runner.invoke(auth_app, ["config", "set", "--host", "myhost"])
    assert result.exit_code == 0
    assert "http://myhost:8000" in result.output
    assert "http://myhost:4200" in result.output
    assert "http://myhost:8080/realms/atlas" in result.output
    assert path.exists()


def test_config_set_requires_host_or_api_url(monkeypatch, tmp_path):
    _isolate_config(monkeypatch, tmp_path)
    result = runner.invoke(auth_app, ["config", "set"])
    assert result.exit_code == 1
    assert "Provide --host" in result.output


def test_config_show_marks_env_override(monkeypatch, tmp_path):
    _isolate_config(monkeypatch, tmp_path)
    runner.invoke(auth_app, ["config", "set", "--host", "fhost"])
    monkeypatch.setenv("ATLAS_API_URL", "http://envhost:8000")
    result = runner.invoke(auth_app, ["config", "show"])
    assert result.exit_code == 0
    assert "http://envhost:8000  [env]" in result.output
    assert "http://fhost:4200  [config]" in result.output


def test_login_host_persists_config_before_auth(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)

    def _boom(*args, **kwargs):
        raise httpx.HTTPError("discovery offline in test")

    # Fail OIDC discovery fast so the test never reaches a real Keycloak.
    monkeypatch.setattr(auth_mod, "_discover_endpoints", _boom)
    result = runner.invoke(auth_app, ["login", "--host", "lhost", "--no-browser"])
    assert path.exists()  # config persisted before the (failed) login
    assert result.exit_code == 1


def test_config_set_governance_defaults_off(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    result = runner.invoke(auth_app, ["config", "set", "--host", "ghost"])
    assert result.exit_code == 0
    assert "governance     : off" in result.output
    assert json.loads(path.read_text())["governance"] is False


def test_config_set_governance_opt_in_is_kept_on_later_set_and_login(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    runner.invoke(auth_app, ["config", "set", "--host", "ghost", "--governance"])
    assert json.loads(path.read_text())["governance"] is True

    # A later config set without the flag keeps the opt-in.
    runner.invoke(auth_app, ["config", "set", "--host", "ghost2"])
    assert json.loads(path.read_text())["governance"] is True

    # So does `login --host`, which rewrites the connection config.
    def _boom(*args, **kwargs):
        raise httpx.HTTPError("discovery offline in test")

    monkeypatch.setattr(auth_mod, "_discover_endpoints", _boom)
    runner.invoke(auth_app, ["login", "--host", "lhost", "--no-browser"])
    assert json.loads(path.read_text())["governance"] is True

    runner.invoke(auth_app, ["config", "set", "--host", "ghost", "--no-governance"])
    assert json.loads(path.read_text())["governance"] is False


def test_config_show_reports_governance_source(monkeypatch, tmp_path):
    _isolate_config(monkeypatch, tmp_path)
    runner.invoke(auth_app, ["config", "set", "--host", "ghost", "--governance"])
    result = runner.invoke(auth_app, ["config", "show"])
    assert "governance      : enforce  [config]" in result.output
    monkeypatch.setenv("ATLAS_GOVERNANCE", "off")
    result = runner.invoke(auth_app, ["config", "show"])
    assert "governance      : off  [env]" in result.output


def test_own_iceberg_catalogs_are_saved_kept_and_cleared(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    result = runner.invoke(auth_app, ["config", "set", "--host", "ghost",
                                      "--own-iceberg-catalog", "http://lake.mine.test:8181",
                                      "--own-iceberg-catalog", "lake2.mine.test"])
    assert result.exit_code == 0, result.output
    assert json.loads(path.read_text())["own_iceberg_catalogs"] == [
        "http://lake.mine.test:8181", "lake2.mine.test"]
    assert "own_iceberg_catalogs: http://lake.mine.test:8181, lake2.mine.test" in result.output

    # A later config set or login without the option keeps the list.
    runner.invoke(auth_app, ["config", "set", "--host", "ghost2"])
    assert len(json.loads(path.read_text())["own_iceberg_catalogs"]) == 2

    def _boom(*args, **kwargs):
        raise httpx.HTTPError("discovery offline in test")

    monkeypatch.setattr(auth_mod, "_discover_endpoints", _boom)
    runner.invoke(auth_app, ["login", "--host", "lhost", "--no-browser"])
    assert len(json.loads(path.read_text())["own_iceberg_catalogs"]) == 2

    shown = runner.invoke(auth_app, ["config", "show"])
    assert "own_iceberg_catalogs: http://lake.mine.test:8181, lake2.mine.test  [config]" in shown.output

    runner.invoke(auth_app, ["config", "set", "--host", "ghost", "--clear-own-iceberg-catalogs"])
    assert json.loads(path.read_text())["own_iceberg_catalogs"] == []


def test_own_iceberg_catalogs_can_change_alone_and_keep_the_rest(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    runner.invoke(auth_app, ["config", "set", "--host", "ghost",
                             "--keycloak-issuer", "https://sso.example.test/realms/x"])

    result = runner.invoke(auth_app, ["config", "set", "--own-iceberg-catalog", "lake.mine.test"])

    assert result.exit_code == 0, result.output
    saved = json.loads(path.read_text())
    assert saved["own_iceberg_catalogs"] == ["lake.mine.test"]
    assert saved["keycloak_issuer"] == "https://sso.example.test/realms/x"
    assert saved["api_url"] == "http://ghost:8000"


def test_unusable_own_iceberg_catalogs_are_refused(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    for bad in ("http://[typo", "lake.mine.test:x", "::1"):
        result = runner.invoke(auth_app, ["config", "set", "--own-iceberg-catalog", bad])
        assert result.exit_code == 1, bad
        assert "not a catalog address" in result.output
    both = runner.invoke(auth_app, ["config", "set", "--own-iceberg-catalog", "lake.mine.test",
                                    "--clear-own-iceberg-catalogs"])
    assert both.exit_code == 1
    assert not path.exists()


def test_config_show_reports_own_catalogs_from_the_shell(monkeypatch, tmp_path):
    _isolate_config(monkeypatch, tmp_path)
    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", "lake.mine.test")
    result = runner.invoke(auth_app, ["config", "show"])
    assert "own_iceberg_catalogs: lake.mine.test  [env]" in result.output


def test_other_options_still_need_a_host_when_the_list_changes(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    for extra in (["--governance"], ["--no-governance"], ["--portal-url", "http://p.test"],
                  ["--keycloak-issuer", "http://k.test/realms/x"], ["--client-id", "c"],
                  ["--realm", "other"]):
        result = runner.invoke(auth_app, ["config", "set", *extra,
                                          "--own-iceberg-catalog", "lake.mine.test"])
        assert result.exit_code == 1, extra
        assert "--host" in result.output
    blank = runner.invoke(auth_app, ["config", "set", "--own-iceberg-catalog", " "])
    assert blank.exit_code == 1
    assert not path.exists()


def test_an_address_with_a_password_is_refused_without_printing_it(monkeypatch, tmp_path):
    path = _isolate_config(monkeypatch, tmp_path)
    address = "https://bob:not-a-real-password@atlas.example.test"
    for args in (["config", "set", "--host", address],
                 ["config", "set", "--api-url", address],
                 ["config", "set", "--host", "h", "--portal-url", address],
                 ["config", "set", "--host", "h", "--keycloak-issuer", address],
                 ["login", "--no-browser", "--host", address],
                 ["login", "--no-browser", "--api-url", address]):
        result = runner.invoke(auth_app, args)
        assert result.exit_code == 1, args
        assert "user name or password" in " ".join(result.output.split())
        assert "not-a-real-password" not in result.output
    assert not path.exists()

    monkeypatch.setenv("ATLAS_PORTAL_URL", address)
    shown = runner.invoke(auth_app, ["config", "show"])
    assert "not-a-real-password" not in shown.output


@pytest.mark.parametrize("saved", [False, True])
def test_login_refuses_a_sign_in_address_with_a_password(monkeypatch, tmp_path, saved):
    path = _isolate_config(monkeypatch, tmp_path)
    address = "https://bob:not-a-real-password@127.0.0.1:9/realms/x"
    if saved:
        path.write_text(json.dumps({"keycloak_issuer": address}))
    else:
        monkeypatch.setenv("KEYCLOAK_ISSUER", address)

    def no_request(*_args, **_kwargs):
        raise AssertionError("no request may be sent")

    monkeypatch.setattr(auth_mod.httpx, "get", no_request)

    result = runner.invoke(auth_app, ["login", "--no-browser"])

    assert result.exit_code == 1
    assert "user name or password" in " ".join(result.output.split())
    assert "not-a-real-password" not in result.output
