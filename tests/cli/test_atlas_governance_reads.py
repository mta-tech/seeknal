"""Atlas governance reads against a local fixture API."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli.atlas import atlas_app


@pytest.fixture
def api(tmp_path, monkeypatch):
    requests = []
    replies = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, status, body):
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_GET(self):
            requests.append((self.path, self.headers.get("Authorization")))
            status = replies.pop(0) if replies else 200
            self.reply(status, {"total": 0} if status == 200 else {"error": "fixture-detail"})

        def do_POST(self):
            requests.append((self.path, self.headers.get("Authorization")))
            self.reply(200, {"access_token": "renewed", "expires_in": 300})

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        base = f"http://127.0.0.1:{server.server_port}"
        config = tmp_path / "config.json"
        credentials = tmp_path / "credentials.json"
        monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(config))
        monkeypatch.setenv("SEEKNAL_CREDENTIALS_PATH", str(credentials))
        monkeypatch.setenv("ATLAS_API_TOKEN", "fixture-token")
        monkeypatch.setenv("ATLAS_API_URL", base)
        monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
        monkeypatch.setenv("KEYCLOAK_ISSUER", base + "/issuer")
        # No request may leave this fixture, even when an option is ignored.
        send = httpx.HTTPTransport.handle_request

        def local_only(self, request):
            assert request.url.host == "127.0.0.1" and request.url.port == server.server_port
            return send(self, request)

        monkeypatch.setattr(httpx.HTTPTransport, "handle_request", local_only)
        thread = Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield base, requests, replies, config, credentials
        finally:
            server.shutdown()
            thread.join()


def invoke(command, *args):
    return CliRunner().invoke(atlas_app, ["governance", command, "--format", "json", *args])


@pytest.mark.parametrize("command, options, query", [
    ("stats", [], ""),
    ("policies", ["--status", "active", "--type", "privacy"], "?status=active&type=privacy"),
    ("violations", ["--severity", "high"], "?severity=high"),
    ("access-requests", ["--status", "pending"], "?status=pending"),
    ("audit-logs", ["--limit", "3", "--category", "policy"], "?limit=3&category=policy"),
])
def test_configured_governance_reads(api, monkeypatch, command, options, query):
    base, requests, _, config, credentials = api
    config.write_text(json.dumps({"api_url": "http://other.invalid"}))
    credentials.write_text(json.dumps({"access_token": "saved"}))
    monkeypatch.setenv("ATLAS_API_URL", base + "/prefix/")
    result = invoke(command, *options)
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"total": 0}
    assert requests == [("/prefix/governance/" + command + query, "Bearer fixture-token")]


def test_saved_address_and_session_refresh_once(api, monkeypatch):
    base, requests, replies, config, credentials = api
    monkeypatch.delenv("ATLAS_API_URL")
    monkeypatch.delenv("ATLAS_API_TOKEN")
    config.write_text(json.dumps({"api_url": base + "/"}))
    credentials.write_text(json.dumps({"access_token": "old", "refresh_token": "rotate"}))
    replies.extend([401, 401])
    result = invoke("stats")
    assert requests == [("/governance/stats", "Bearer old"),
                        ("/issuer/protocol/openid-connect/token", None),
                        ("/governance/stats", "Bearer renewed")]
    assert result.exit_code == 1
    assert "seeknal auth login" in result.output
    assert "fixture-detail" not in result.output


@pytest.mark.parametrize("status, hint", [
    (401, "login needed"), (403, "administrator"), (503, "try again later"),
])
def test_governance_response_guidance(api, status, hint):
    _, requests, replies, _, _ = api
    replies.append(status)
    result = invoke("policies")
    assert result.exit_code == 1
    assert hint in result.output.lower()
    assert len(requests) == 1
    assert "fixture-detail" not in result.output
    assert "fixture-token" not in result.output


@pytest.mark.parametrize("origin", ["same", "different-port", "different-host", "different-scheme", "unset"])
def test_legacy_options_compare_the_whole_origin(api, monkeypatch, origin):
    base, requests, replies, _, credentials = api
    port = base.rsplit(":", 1)[1]
    if origin == "unset":
        monkeypatch.delenv("ATLAS_API_URL")
    else:
        monkeypatch.setenv("ATLAS_API_URL", {
            "same": base, "different-port": "http://127.0.0.1:1",
            "different-host": f"http://localhost:{port}", "different-scheme": f"https://127.0.0.1:{port}",
        }[origin])
    credentials.write_text(json.dumps({"access_token": "stored", "refresh_token": "rotate"}))
    if origin != "same":
        replies.append(401)
    result = invoke("stats", "--host", "127.0.0.1", "--port", port)
    assert requests == [("/governance/stats", "Bearer fixture-token" if origin == "same" else None)]
    assert "deprecated" in result.stderr.lower()
    assert "fixture-token" not in result.output
    if origin == "same":
        assert result.exit_code == 0
        assert json.loads(result.stdout) == {"total": 0}
    else:
        assert result.exit_code == 1
        assert "no token" in result.stderr.lower()
        assert "seeknal auth login" in result.output


def test_https_address_is_preserved(api, monkeypatch):
    seen = []

    def transport(self, request):
        seen.append((str(request.url), request.headers.get("Authorization")))
        return httpx.Response(200, json={"total": 0})

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", transport)
    monkeypatch.setenv("ATLAS_API_URL", "https://catalog.invalid/api")
    result = invoke("stats")
    assert result.exit_code == 0, result.output
    assert seen == [("https://catalog.invalid/api/governance/stats", "Bearer fixture-token")]


def test_saved_login_recovers_on_first_retry(api, monkeypatch):
    base, requests, replies, config, credentials = api
    monkeypatch.delenv("ATLAS_API_URL")
    monkeypatch.delenv("ATLAS_API_TOKEN")
    config.write_text(json.dumps({"api_url": base}))
    credentials.write_text(json.dumps({"access_token": "old", "refresh_token": "rotate"}))
    replies.append(401)
    result = invoke("access-requests", "--status", "pending")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"total": 0}
    path = "/governance/access-requests?status=pending"
    assert requests == [(path, "Bearer old"), ("/issuer/protocol/openid-connect/token", None),
                        (path, "Bearer renewed")]
    assert json.loads(credentials.read_text())["access_token"] == "renewed"


@pytest.mark.parametrize("command", ["stats", "policies", "violations", "access-requests", "audit-logs"])
def test_legacy_address_help(command):
    result = CliRunner().invoke(atlas_app, ["governance", command, "--help"])
    assert result.exit_code == 0
    assert result.stdout.lower().count("deprecated") >= 2
