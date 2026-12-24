"""The `seeknal atlas governance` list commands and both `request-access` commands sign in to Atlas."""

from __future__ import annotations

from typing import Any

import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli import dataset as dataset_mod
from seeknal.cli import gov as gov_mod
from seeknal.cli.main import app
from seeknal.integrations import atlas_governance

runner = CliRunner()

LIST_COMMANDS = {
    "stats": "/governance/stats",
    "policies": "/governance/policies",
    "violations": "/governance/violations",
    "access-requests": "/governance/access-requests",
    "audit-logs": "/governance/audit-logs",
}


@pytest.fixture
def atlas(monkeypatch, tmp_path):
    """No Atlas address, token or login unless a test sets one; records each GET."""
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "atlas.json"))
    for name in ("ATLAS_API_URL", "ATLAS_API_TOKEN", "SEEKNAL_API_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(atlas_governance, "user_token_from_credentials", lambda: None)
    monkeypatch.setattr(atlas_governance, "refresh_access_token", lambda **_: None)
    state: dict[str, Any] = {"calls": [], "answers": []}

    def fake_get(url, *, params=None, headers=None, timeout=None):
        state["calls"].append({"url": url, "headers": dict(headers or {}), "params": params})
        status = state["answers"].pop(0) if state["answers"] else 200
        return httpx.Response(status, json={}, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx, "get", fake_get)
    return state


def governance(*args):
    return runner.invoke(app, ["atlas", "governance", *args])


@pytest.mark.parametrize("command", sorted(LIST_COMMANDS))
def test_list_commands_send_the_token_to_the_configured_atlas(atlas, monkeypatch, command):
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas.example.test/")
    monkeypatch.setenv("ATLAS_API_TOKEN", "service-token")

    result = governance(command)

    assert result.exit_code == 0, result.output
    assert [c["url"] for c in atlas["calls"]] == [
        f"https://atlas.example.test{LIST_COMMANDS[command]}"
    ]
    assert atlas["calls"][0]["headers"]["Authorization"] == "Bearer service-token"


@pytest.mark.parametrize(
    "args, params",
    [
        (["audit-logs", "--category", "access", "--limit", "5"], {"limit": 5, "category": "access"}),
        (["access-requests", "--status", "pending"], {"status": "pending"}),
    ],
)
def test_filters_are_sent(atlas, monkeypatch, args, params):
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas.example.test")

    result = governance(*args)

    assert result.exit_code == 0, result.output
    assert atlas["calls"][0]["params"] == params


def test_the_stored_login_is_used_and_renewed_once_after_401(atlas, monkeypatch):
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas.example.test")
    monkeypatch.setattr(atlas_governance, "user_token_from_credentials", lambda: "old")
    monkeypatch.setattr(atlas_governance, "refresh_access_token", lambda **_: "new")
    atlas["answers"] = [401, 200]

    result = governance("stats")

    assert result.exit_code == 0, result.output
    assert [c["headers"]["Authorization"] for c in atlas["calls"]] == ["Bearer old", "Bearer new"]


def test_an_address_given_only_as_options_gets_no_token(atlas, monkeypatch):
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas.example.test")
    monkeypatch.setenv("ATLAS_API_TOKEN", "service-token")

    result = governance("policies", "--host", "elsewhere.test", "--port", "9000")

    assert result.exit_code == 0, result.output
    assert atlas["calls"][0]["url"] == "http://elsewhere.test:9000/governance/policies"
    assert "Authorization" not in atlas["calls"][0]["headers"]


@pytest.mark.parametrize(
    "status, token, expected",
    [
        (401, None, "seeknal auth login"),
        (401, "service-token", "rejected ATLAS_API_TOKEN"),
        (403, "service-token", "administrator"),
        (503, "service-token", "try again later"),
    ],
)
def test_refusals_say_what_to_do(atlas, monkeypatch, status, token, expected):
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas.example.test")
    if token:
        monkeypatch.setenv("ATLAS_API_TOKEN", token)
    atlas["answers"] = [status, status]

    result = governance("access-requests")

    assert result.exit_code == 1
    assert expected in " ".join(result.output.split())
    assert "No access requests found" not in result.output


def test_a_401_from_an_options_address_does_not_suggest_a_login(atlas):
    atlas["answers"] = [401]

    result = governance("stats", "--host", "elsewhere.test")

    assert result.exit_code == 1
    assert "--host/--port" in " ".join(result.output.split())


def test_no_atlas_address_is_an_error(atlas):
    result = governance("audit-logs")

    assert result.exit_code == 1
    assert "seeknal auth config set" in " ".join(result.output.split())
    assert atlas["calls"] == []


@pytest.fixture
def no_post(monkeypatch):
    posts: list[str] = []
    monkeypatch.setattr(httpx, "post", lambda url, **_: posts.append(url))
    return posts


def test_gov_request_access_needs_a_login(monkeypatch, no_post):
    monkeypatch.setenv("SEEKNAL_API_URL", "https://atlas.example.test")
    monkeypatch.setattr(gov_mod, "user_token_from_credentials", lambda: None)

    result = runner.invoke(app, ["gov", "request-access", "wh.ns.table", "--reason", "x"])

    assert result.exit_code == 1
    assert "seeknal auth login" in result.output
    assert no_post == []


def test_gov_request_access_renews_the_login_once_after_401(monkeypatch):
    monkeypatch.setenv("SEEKNAL_API_URL", "https://atlas.example.test")
    monkeypatch.setattr(gov_mod, "user_email_from_credentials", lambda: "user@example.test")
    monkeypatch.setattr(gov_mod, "user_token_from_credentials", lambda: "old")
    monkeypatch.setattr(gov_mod, "refresh_access_token", lambda: "new")
    sent: list[str] = []

    def fake_post(url, *, json, headers, timeout):
        sent.append(headers["Authorization"])
        status = 401 if len(sent) == 1 else 201
        return httpx.Response(status, json={"id": "AR-1"}, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx, "post", fake_post)

    result = runner.invoke(app, ["gov", "request-access", "wh.ns.table", "--reason", "x"])

    assert result.exit_code == 0, result.output
    assert sent == ["Bearer old", "Bearer new"]


def test_dataset_request_access_needs_a_login(monkeypatch, no_post):
    monkeypatch.setattr(dataset_mod, "user_token_from_credentials", lambda: None)
    monkeypatch.setattr(
        dataset_mod, "_require_catalog", lambda: pytest.fail("Atlas was asked before the login check")
    )

    result = runner.invoke(app, ["dataset", "request-access", "sales", "--reason", "x"])

    assert result.exit_code == 1
    assert "seeknal auth login" in result.output
    assert no_post == []
