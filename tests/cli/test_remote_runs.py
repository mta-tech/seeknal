"""Synthetic contract tests for ``seeknal runs status/cancel``."""

from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli import runs as runs_module
from seeknal.cli.main import app
from seeknal.integrations import atlas_runs as runs_client_module
from seeknal.integrations.atlas_client import AtlasContractConfig
from seeknal.integrations.atlas_runs import AtlasRunsClient, RunClientError


RUN_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
TOKEN = "secret-bearer-token"
runner = CliRunner()


@pytest.fixture(autouse=True)
def _isolate_atlas_credentials(monkeypatch, tmp_path):
    monkeypatch.setenv("SEEKNAL_EXPERIMENTAL_REMOTE_RUN", "1")
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "atlas.json"))
    for name in (
        "ATLAS_API_TOKEN",
        "ATLAS_API_URL",
        "ATLAS_PORTAL_URL",
        "KEYCLOAK_ISSUER",
    ):
        monkeypatch.delenv(name, raising=False)


def _client(
    handler,
    *,
    refresher=None,
    token=TOKEN,
    allow_refresh: bool = False,
) -> AtlasRunsClient:
    transport = httpx.MockTransport(handler)
    http = httpx.Client(transport=transport)
    return AtlasRunsClient(
        AtlasContractConfig(
            base_url="https://portal.internal",
            token=token,
            timeout_seconds=1.0,
        ),
        client=http,
        token_refresher=refresher,
        allow_refresh=allow_refresh,
    )


def test_transport_uses_exact_public_run_id_routes_and_bearer() -> None:
    calls: list[tuple[str, str, dict[str, object] | None, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append(
            (
                request.method,
                request.url.path,
                body,
                request.headers.get("authorization"),
            )
        )
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "run_id": RUN_ID,
                    "status": "running",
                    "grant_jti": "must-not-be-returned",
                    "image": "must-not-be-returned",
                },
            )
        return httpx.Response(
            200,
            json={"run_id": RUN_ID, "status": "cancelled", "changed": True},
        )

    client = _client(handler)
    assert client.get_status(RUN_ID) == {"run_id": RUN_ID, "status": "running"}
    assert client.cancel(RUN_ID, "operator request") == {
        "run_id": RUN_ID,
        "status": "cancelled",
        "changed": True,
    }
    assert calls == [
        (
            "GET",
            f"/api/runtime/v1/runs/{RUN_ID}",
            None,
            f"Bearer {TOKEN}",
        ),
        (
            "POST",
            f"/api/runtime/v1/runs/{RUN_ID}/cancel",
            {"reason": "operator request"},
            f"Bearer {TOKEN}",
        ),
    ]


@pytest.mark.parametrize(
    ("method", "payload"),
    [
        ("get_status", None),
        ("cancel", "why"),
    ],
)
def test_client_rejects_invalid_run_id_before_transport(method: str, payload: str | None) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    client = _client(handler)
    with pytest.raises(RunClientError, match="valid uppercase ULID"):
        if method == "get_status":
            client.get_status("not-a-run")
        else:
            client.cancel("not-a-run", payload or "why")
    assert calls == 0


@pytest.mark.parametrize("reason", ["", "x" * 1025])
def test_cancel_validates_reason_before_transport(reason: str) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    client = _client(handler)
    with pytest.raises(RunClientError, match="reason"):
        client.cancel(RUN_ID, reason)
    assert calls == 0


@pytest.mark.parametrize(
    "portal_origin",
    [
        "not-a-url",
        "http://atlas.internal",
        "https://user:password@atlas.internal",
        "https://atlas.internal/runtime",
        "https://atlas.internal?debug=true",
        "https://atlas.internal#fragment",
        "https://[::1]garbage",
        " https://atlas.internal",
        "https://atlas.internal:99999",
    ],
)
def test_client_rejects_unsafe_origin_before_sending_token(portal_origin: str) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"run_id": RUN_ID, "status": "running"})

    http = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RunClientError, match="Atlas portal") as caught:
        AtlasRunsClient(
            AtlasContractConfig(base_url=portal_origin, token=TOKEN, timeout_seconds=1.0),
            client=http,
        )
    assert calls == 0
    assert TOKEN not in str(caught.value)
    assert portal_origin not in str(caught.value)


@pytest.mark.parametrize(
    "portal_origin",
    ["http://localhost:3000", "http://127.0.0.1:3000", "http://[::1]:3000"],
)
def test_client_allows_http_only_for_loopback(portal_origin: str) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, json={"run_id": RUN_ID, "status": "running"})

    http = httpx.Client(transport=httpx.MockTransport(handler))
    client = AtlasRunsClient(
        AtlasContractConfig(base_url=portal_origin, token=TOKEN, timeout_seconds=1.0),
        client=http,
    )
    assert client.get_status(RUN_ID)["status"] == "running"
    assert seen == [f"{portal_origin}/api/runtime/v1/runs/{RUN_ID}"]


@pytest.mark.parametrize(
    ("portal_origin", "trust_env"),
    [("http://localhost:3000", False), ("https://portal.internal", True)],
)
def test_one_shot_proxy_configuration(monkeypatch, portal_origin, trust_env) -> None:
    captured = []

    def request(method, url, **kwargs):
        captured.append((method, url, kwargs))
        return httpx.Response(200, json={"run_id": RUN_ID, "status": "running"})

    monkeypatch.setattr(runs_client_module.httpx, "request", request)
    client = AtlasRunsClient(AtlasContractConfig(base_url=portal_origin, token=TOKEN))
    assert client.get_status(RUN_ID)["status"] == "running"
    assert captured[0][2]["trust_env"] is trust_env
    assert captured[0][2]["follow_redirects"] is False


@pytest.mark.parametrize(
    ("status_code", "error"),
    [
        (403, "forbidden"),
        (503, "store_unavailable"),
    ],
)
def test_client_maps_denial_and_unavailable_without_transport_details(
    status_code: int,
    error: str,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, json={"error": error, "detail": TOKEN})

    client = _client(handler)
    with pytest.raises(RunClientError) as caught:
        client.get_status(RUN_ID)
    message = str(caught.value)
    assert TOKEN not in message
    assert "portal.internal" not in message
    assert "httpx" not in message.lower()


def test_unauthorized_refreshes_once_and_does_not_expose_tokens() -> None:
    auth_headers: list[str | None] = []
    refresh_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        auth_headers.append(request.headers.get("authorization"))
        return httpx.Response(401, json={"error": "unauthorized", "token": TOKEN})

    def refresher() -> str:
        nonlocal refresh_calls
        refresh_calls += 1
        return "fresh-secret-token"

    client = _client(handler, refresher=refresher, allow_refresh=True)
    with pytest.raises(RunClientError) as caught:
        client.get_status(RUN_ID)
    assert refresh_calls == 1
    assert auth_headers == [f"Bearer {TOKEN}", "Bearer fresh-secret-token"]
    assert TOKEN not in str(caught.value)
    assert "fresh-secret-token" not in str(caught.value)


def test_cancel_unauthorized_refreshes_exactly_once() -> None:
    auth_headers: list[str | None] = []
    refresh_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        auth_headers.append(request.headers.get("authorization"))
        return httpx.Response(401, json={"error": "unauthorized", "token": TOKEN})

    def refresher() -> str:
        nonlocal refresh_calls
        refresh_calls += 1
        return "fresh-secret-token"

    client = _client(handler, refresher=refresher, allow_refresh=True)
    with pytest.raises(RunClientError) as caught:
        client.cancel(RUN_ID, "operator request")
    assert refresh_calls == 1
    assert auth_headers == [f"Bearer {TOKEN}", "Bearer fresh-secret-token"]
    assert TOKEN not in str(caught.value)
    assert "fresh-secret-token" not in str(caught.value)


def test_network_failure_is_not_retried_or_exposed() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError(f"cannot reach {request.url} with {TOKEN}", request=request)

    client = _client(handler)
    with pytest.raises(RunClientError) as caught:
        client.get_status(RUN_ID)
    assert calls == 1
    message = str(caught.value)
    assert TOKEN not in message
    assert "portal.internal" not in message
    assert "connect" not in message.lower()


@pytest.mark.parametrize("status_code", [None, 302, 408, 429, 503])
def test_cancel_failure_has_unknown_outcome_and_is_never_retried(
    status_code: int | None,
) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if status_code is None:
            raise httpx.ReadError(f"lost response {TOKEN}", request=request)
        return httpx.Response(
            status_code,
            headers={"Location": "https://redirect.internal/cancel"},
            json={"error": "store_unavailable", "secret": TOKEN},
        )

    client = _client(handler)
    with pytest.raises(RunClientError) as caught:
        client.cancel(RUN_ID, "operator request")
    assert calls == 1
    message = str(caught.value)
    assert "outcome is unknown" in message
    assert "Check status before retrying" in message
    assert TOKEN not in message


def test_client_rejects_invalid_success_envelopes() -> None:
    responses = iter(
        [
            {"run_id": "01BX5ZZKBKACTAV9WEVGEMMVRZ", "status": "running"},
            {"run_id": RUN_ID, "status": "unknown-state"},
            {"run_id": RUN_ID, "status": "cancelled", "changed": "yes"},
        ]
    )

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=next(responses))

    client = _client(handler)
    with pytest.raises(RunClientError, match="invalid run response"):
        client.get_status(RUN_ID)
    with pytest.raises(RunClientError, match="invalid run response"):
        client.get_status(RUN_ID)
    with pytest.raises(RunClientError) as caught:
        client.cancel(RUN_ID, "why")
    assert "invalid cancellation response" in str(caught.value)
    assert "outcome is unknown" in str(caught.value)
    assert "Check status before retrying" in str(caught.value)


def test_factory_requires_portal_and_ignores_api_only_configuration(monkeypatch) -> None:
    monkeypatch.setenv("ATLAS_API_URL", "https://api.internal")
    monkeypatch.delenv("ATLAS_PORTAL_URL", raising=False)
    monkeypatch.setattr(
        runs_client_module,
        "atlas_config",
        lambda: SimpleNamespace(portal_url=None),
    )
    monkeypatch.setattr(
        runs_client_module,
        "user_token_from_credentials",
        lambda: (_ for _ in ()).throw(AssertionError("credentials must not be read")),
    )
    assert runs_client_module.create_runs_client_from_env() is None


def test_factory_portal_precedence_and_token_sources(monkeypatch) -> None:
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://env-portal.internal/")
    monkeypatch.setenv("ATLAS_API_TOKEN", "explicit-token")
    monkeypatch.setattr(
        runs_client_module,
        "atlas_config",
        lambda: SimpleNamespace(portal_url="https://persisted-portal.internal"),
    )
    credentials_calls = 0

    def credentials_token() -> str:
        nonlocal credentials_calls
        credentials_calls += 1
        return "stored-token"

    monkeypatch.setattr(runs_client_module, "user_token_from_credentials", credentials_token)
    refresh_calls = 0

    def refresh_token() -> str:
        nonlocal refresh_calls
        refresh_calls += 1
        return "refreshed-token"

    monkeypatch.setattr(runs_client_module, "refresh_access_token", refresh_token)
    client = runs_client_module.create_runs_client_from_env()
    assert client is not None
    assert client._config.base_url == "https://env-portal.internal"
    assert client._token == "explicit-token"
    assert credentials_calls == 0
    explicit_requests = 0

    def explicit_unauthorized(_request: httpx.Request) -> httpx.Response:
        nonlocal explicit_requests
        explicit_requests += 1
        return httpx.Response(401, json={"error": "unauthorized"})

    client._client = httpx.Client(transport=httpx.MockTransport(explicit_unauthorized))
    with pytest.raises(RunClientError, match="authentication expired"):
        client.get_status(RUN_ID)
    assert explicit_requests == 1
    assert refresh_calls == 0

    monkeypatch.delenv("ATLAS_PORTAL_URL")
    monkeypatch.delenv("ATLAS_API_TOKEN")
    client = runs_client_module.create_runs_client_from_env()
    assert client is not None
    assert client._config.base_url == "https://persisted-portal.internal"
    assert client._token == "stored-token"
    assert credentials_calls == 1
    managed_requests = 0

    def managed_refresh(request: httpx.Request) -> httpx.Response:
        nonlocal managed_requests
        managed_requests += 1
        if managed_requests == 1:
            return httpx.Response(401, json={"error": "unauthorized"})
        assert request.headers["Authorization"] == "Bearer refreshed-token"
        return httpx.Response(200, json={"run_id": RUN_ID, "status": "running"})

    client._client = httpx.Client(transport=httpx.MockTransport(managed_refresh))
    assert client.get_status(RUN_ID) == {"run_id": RUN_ID, "status": "running"}
    assert managed_requests == 2
    assert refresh_calls == 1


@pytest.mark.parametrize(
    "portal_url",
    ["http://atlas.internal", "https://user:password@atlas.internal", "https://atlas.internal/path"],
)
def test_factory_rejects_unsafe_portal_before_reading_credentials(monkeypatch, portal_url) -> None:
    monkeypatch.setenv("ATLAS_PORTAL_URL", portal_url)
    monkeypatch.setattr(
        runs_client_module,
        "atlas_config",
        lambda: SimpleNamespace(portal_url=None),
    )
    credential_calls = 0

    def credentials_token():
        nonlocal credential_calls
        credential_calls += 1
        return TOKEN

    monkeypatch.setattr(runs_client_module, "user_token_from_credentials", credentials_token)
    with pytest.raises(RunClientError, match="Atlas portal") as caught:
        runs_client_module.create_runs_client_from_env()
    assert credential_calls == 0
    assert TOKEN not in str(caught.value)
    assert portal_url not in str(caught.value)


def test_factory_empty_explicit_token_does_not_read_or_refresh_stored_login(monkeypatch) -> None:
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://portal.internal")
    monkeypatch.setenv("ATLAS_API_TOKEN", "")
    monkeypatch.setattr(
        runs_client_module,
        "atlas_config",
        lambda: SimpleNamespace(portal_url=None),
    )
    credential_calls = 0
    refresh_calls = 0

    def credentials_token():
        nonlocal credential_calls
        credential_calls += 1
        return "stored-token"

    def refresh_token():
        nonlocal refresh_calls
        refresh_calls += 1
        return "refreshed-token"

    monkeypatch.setattr(runs_client_module, "user_token_from_credentials", credentials_token)
    monkeypatch.setattr(runs_client_module, "refresh_access_token", refresh_token)
    client = runs_client_module.create_runs_client_from_env()
    assert client is not None
    with pytest.raises(RunClientError, match="authentication is required"):
        client.get_status(RUN_ID)
    assert credential_calls == 0
    assert refresh_calls == 0


def test_factory_invalid_timeout_is_sanitized(monkeypatch) -> None:
    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://portal.internal")
    monkeypatch.setenv("ATLAS_API_TIMEOUT_SECONDS", f"invalid-{TOKEN}")
    monkeypatch.setattr(
        runs_client_module,
        "atlas_config",
        lambda: SimpleNamespace(portal_url=None),
    )
    monkeypatch.setattr(runs_client_module, "user_token_from_credentials", lambda: "stored-token")
    with pytest.raises(RunClientError) as caught:
        runs_client_module.create_runs_client_from_env()
    assert str(caught.value) == "Atlas configuration is invalid."
    assert TOKEN not in str(caught.value)


class _FakeRunsClient:
    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def get_status(self, run_id: str):
        self.calls.append(("GET", run_id))
        return {"run_id": run_id, "status": "running"}

    def cancel(self, run_id: str, reason: str):
        self.calls.append(("POST", run_id, reason))
        return {"run_id": run_id, "status": "cancelled", "changed": True}


def test_cli_status_and_cancel_render_contract_and_are_registered(monkeypatch) -> None:
    client = _FakeRunsClient()
    monkeypatch.setattr(runs_module, "create_runs_client_from_env", lambda: client)

    status = runner.invoke(app, ["runs", "status", RUN_ID])
    assert status.exit_code == 0, status.output
    assert RUN_ID in status.output and "running" in status.output

    cancel = runner.invoke(
        app,
        ["runs", "cancel", RUN_ID, "--reason", "operator request"],
    )
    assert cancel.exit_code == 0, cancel.output
    assert RUN_ID in cancel.output and "cancelled" in cancel.output
    assert "changed" in cancel.output.lower()
    assert client.calls == [
        ("GET", RUN_ID),
        ("POST", RUN_ID, "operator request"),
    ]


def test_cli_not_configured_and_errors_are_safe(monkeypatch) -> None:
    monkeypatch.setattr(runs_module, "create_runs_client_from_env", lambda: None)
    missing = runner.invoke(app, ["runs", "status", RUN_ID])
    assert missing.exit_code == 2
    assert "not configured" in missing.output.lower()

    class FailingClient:
        def get_status(self, _run_id: str):
            raise RunClientError(f"transport failed at https://portal.internal with {TOKEN}")

    monkeypatch.setattr(runs_module, "create_runs_client_from_env", lambda: FailingClient())
    failed = runner.invoke(app, ["runs", "status", RUN_ID])
    assert failed.exit_code == 1
    assert TOKEN not in failed.output
    assert "portal.internal" not in failed.output
    assert "Atlas could not process the run request." in failed.output


def test_cli_cancel_requires_reason_and_invalid_run_id_makes_no_client_call(monkeypatch) -> None:
    client = _FakeRunsClient()
    monkeypatch.setattr(runs_module, "create_runs_client_from_env", lambda: client)

    missing_reason = runner.invoke(app, ["runs", "cancel", RUN_ID])
    assert missing_reason.exit_code != 0
    assert client.calls == []

    invalid = runner.invoke(app, ["runs", "status", "not-a-run"])
    assert invalid.exit_code != 0
    assert client.calls == []
