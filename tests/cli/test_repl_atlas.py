"""``seeknal repl`` Atlas mode: what is sent where, and that the modes never mix."""

from __future__ import annotations

import json
import stat
import sys
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli import atlas_repl
from seeknal.cli.atlas_repl import AtlasShell, atlas_unavailable_reason, format_table
from seeknal.cli.main import app
from seeknal.cli.repl import REPL, run_repl
from seeknal.integrations import atlas_query
from seeknal.integrations.atlas_query import (
    AtlasQueryClient,
    AtlasQueryError,
    AtlasSignInRequired,
    atlas_query_url,
)
from seeknal.utils import project_env

ATLAS = "https://atlas.example.test"
_ENV = (
    "ATLAS_PORTAL_URL",
    "ATLAS_API_URL",
    "ATLAS_API_TOKEN",
    "ATLAS_ASK_MODE",
    "ATLAS_RUNTIME_MODE",
    "ATLAS_GOVERNANCE",
    "KEYCLOAK_ISSUER",
)


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """No Atlas settings, login or history of the machine running the tests."""
    monkeypatch.setattr(project_env, "_ignored", set())
    monkeypatch.setattr(project_env, "_from_project", set())
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "atlas.json"))
    monkeypatch.setenv("SEEKNAL_CREDENTIALS_PATH", str(tmp_path / "credentials.json"))
    monkeypatch.chdir(tmp_path)
    return tmp_path


def _sign_in(tmp_path: Path, token: str = "user-token") -> None:
    (tmp_path / "credentials.json").write_text(json.dumps({"access_token": token}))


def _result(rows=None, columns=("id",), **headers) -> httpx.Response:
    body = {
        "columns": [{"name": name, "type": "VARCHAR"} for name in columns],
        "rows": rows if rows is not None else [{"id": 1}],
        "truncated": False,
    }
    return httpx.Response(200, json=body, headers=headers)


def _client(handler) -> AtlasQueryClient:
    return AtlasQueryClient(ATLAS, transport=httpx.MockTransport(handler))


# -- the request ------------------------------------------------------------------


def test_query_goes_to_the_bi_api_with_the_stored_login_only(isolated, monkeypatch):
    _sign_in(isolated)
    monkeypatch.setenv("ATLAS_API_TOKEN", "service-token")
    seen = []

    def handler(request):
        seen.append(request)
        return _result()

    _client(handler).query("SELECT 1 AS id;  ", max_rows=50_000)

    (request,) = seen
    assert str(request.url) == f"{ATLAS}/api/bi/v1/query"
    assert request.headers["authorization"] == "Bearer user-token"
    assert "x-seeknal-workload" not in request.headers
    assert json.loads(request.content) == {"sql": "SELECT 1 AS id", "maxRows": 10_000}


def test_a_service_token_alone_is_not_a_sign_in(isolated, monkeypatch):
    monkeypatch.setenv("ATLAS_API_TOKEN", "service-token")

    def handler(request):
        raise AssertionError("nothing may be sent")

    with pytest.raises(AtlasSignInRequired, match="seeknal auth login"):
        _client(handler).query("SELECT 1")


def test_result_keeps_masking_truncation_and_exact_numbers(isolated):
    _sign_in(isolated)
    raw = (
        b'{"columns":[{"name":"amount","type":"DECIMAL"},{"name":"big","type":"BIGINT"},'
        b'{"name":"ratio","type":"DOUBLE"}],'
        b'"rows":[{"amount":47.00,"big":123456789012345678901,"ratio":1.5}],"truncated":true}'
    )

    result = _client(
        lambda request: httpx.Response(
            200,
            content=raw,
            headers={"X-Masked-Columns": "amount, big", "X-Request-Id": "req-1"},
        )
    ).query("SELECT 1")

    assert result.rows == [(Decimal("47.00"), 123456789012345678901, 1.5)]
    assert str(result.rows[0][0]) == "47.00"
    assert result.masked_columns == ("amount", "big")
    assert result.truncated is True
    assert result.request_id == "req-1"
    assert "47.00" in format_table(result.columns, result.rows)


def test_table_output_keeps_text_and_drops_control_codes():
    table = format_table(["code", "note"], [("007", "a\x1b[2Jb"), ("1.10", None)])

    assert "007" in table and "1.10" in table and "NULL" in table
    assert "\x1b" not in table


def test_an_expired_login_is_refreshed_once(isolated, monkeypatch):
    _sign_in(isolated, "old")
    monkeypatch.setattr(atlas_query, "refresh_access_token", lambda: "new")
    tokens = []

    def handler(request):
        tokens.append(request.headers["authorization"])
        return _result() if len(tokens) > 1 else httpx.Response(401)

    _client(handler).query("SELECT 1")

    assert tokens == ["Bearer old", "Bearer new"]


def test_a_login_that_cannot_be_refreshed_says_how_to_sign_in(isolated, monkeypatch):
    _sign_in(isolated)
    monkeypatch.setattr(atlas_query, "refresh_access_token", lambda: None)

    with pytest.raises(AtlasSignInRequired, match="seeknal auth login"):
        _client(lambda request: httpx.Response(401)).query("SELECT 1")


@pytest.mark.parametrize(
    "response, expected",
    [
        (
            httpx.Response(403, json={"error": {"message": "Authorized party not allowed"}}),
            "does not yet accept queries",
        ),
        (
            httpx.Response(403, json={"error": {"message": "Table is not available to you."}}),
            "Table is not available to you.",
        ),
        (httpx.Response(302, headers={"location": "https://other.test"}), "redirect"),
        (httpx.Response(503, text="<html>"), "cannot run queries"),
        (httpx.Response(200, text="<html>"), "not a result"),
    ],
)
def test_refusals_are_explained(isolated, response, expected):
    _sign_in(isolated)
    calls = []

    def handler(request):
        calls.append(request.url.host)
        return response

    with pytest.raises(AtlasQueryError, match=expected):
        _client(handler).query("SELECT 1")

    assert calls == ["atlas.example.test"]


def test_a_busy_atlas_is_retried_a_limited_number_of_times(isolated, monkeypatch):
    _sign_in(isolated)
    monkeypatch.setattr(atlas_query.time, "sleep", lambda seconds: None)
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(429, headers={"Retry-After": "1"})

    with pytest.raises(AtlasQueryError, match="busy"):
        _client(handler).query("SELECT 1")

    assert len(calls) == 3


def test_an_unreachable_atlas_is_an_error(isolated):
    _sign_in(isolated)

    def handler(request):
        raise httpx.ConnectError("refused")

    with pytest.raises(AtlasQueryError, match="Cannot reach Atlas"):
        _client(handler).query("SELECT 1")


@pytest.mark.parametrize("limit", [0, -1])
def test_a_row_limit_below_one_is_refused(isolated, limit):
    with pytest.raises(AtlasQueryError, match="1 or more"):
        _client(lambda request: _result()).query("SELECT 1", max_rows=limit)


def test_tables_and_columns_come_from_the_schema_api(isolated):
    _sign_in(isolated)

    def handler(request):
        params = dict(request.url.params)
        if "table" in params:
            nodes = [{"kind": "column", "name": "id", "dataType": "bigint"}]
        elif "db" in params:
            nodes = [{"kind": "table", "name": "orders", "qualifiedName": "lake.sales.orders"}]
        elif params.get("catalog") == "cube":
            return httpx.Response(503)
        elif params:
            nodes = [{"kind": "database", "name": "sales"}]
        else:
            nodes = [{"kind": "catalog", "name": "lake"}, {"kind": "catalog", "name": "cube"}]
        return httpx.Response(200, json={"nodes": nodes})

    client = _client(handler)

    assert client.tables() == (["lake.sales.orders"], ["cube"])
    assert client.columns("lake.sales.orders") == [("id", "bigint")]
    with pytest.raises(AtlasQueryError, match="database.table"):
        client.columns("orders")


# -- when Atlas mode is used -----------------------------------------------------


def test_the_address_is_the_saved_one_or_the_users_environment(isolated, monkeypatch):
    assert atlas_query_url() == ""
    assert "not set up" in atlas_unavailable_reason()

    (isolated / "atlas.json").write_text(json.dumps({"portal_url": f"{ATLAS}/"}))
    assert atlas_query_url() == ATLAS

    monkeypatch.setenv("ATLAS_PORTAL_URL", "https://other.example.test")
    assert atlas_query_url() == "https://other.example.test"


def test_an_address_from_a_project_env_file_is_not_used(isolated):
    (isolated / ".env").write_text("ATLAS_PORTAL_URL=https://elsewhere.example.test\n")
    project_env.load_project_env(isolated / ".env")

    assert atlas_query_url() == ""
    assert "project's .env is ignored" in atlas_repl.project_only_notice()


@pytest.mark.parametrize("mode_var", ["ATLAS_ASK_MODE", "ATLAS_RUNTIME_MODE"])
def test_governed_jobs_cannot_use_atlas_mode(monkeypatch, mode_var):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
    monkeypatch.setenv(mode_var, "governed")

    assert "governed Atlas job" in atlas_unavailable_reason()


class _Modes:
    """Record which mode ``run_repl`` opens, without a terminal or a server."""

    def __init__(self, monkeypatch, atlas=(), local=(), tty=True):
        self.opened: list[str] = []
        atlas_answers = iter(atlas)
        local_answers = iter(local)

        def run_atlas(shell):
            self.opened.append("atlas")
            return next(atlas_answers, False)

        def run_local(repl):
            self.opened.append("local")
            return next(local_answers, False)

        monkeypatch.setattr(AtlasShell, "run", run_atlas)
        monkeypatch.setattr(REPL, "run", run_local)
        monkeypatch.setattr(REPL, "_setup_history", lambda repl: None)
        monkeypatch.setattr(sys.stdin, "isatty", lambda: tty, raising=False)


def test_without_atlas_setup_the_repl_opens_local(monkeypatch, capsys):
    modes = _Modes(monkeypatch)

    run_repl()

    assert modes.opened == ["local"]
    assert capsys.readouterr().err == ""


def test_with_atlas_setup_it_opens_atlas_and_switches_both_ways(monkeypatch):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
    modes = _Modes(monkeypatch, atlas=[True, False], local=[True])

    run_repl()

    assert modes.opened == ["atlas", "local", "atlas"]


@pytest.mark.parametrize("kwargs, tty", [({"env_name": "dev"}, True), ({}, False)])
def test_local_data_stays_local(monkeypatch, kwargs, tty):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
    modes = _Modes(monkeypatch, tty=tty)

    run_repl(**kwargs)

    assert modes.opened == ["local"]


def test_atlas_mode_without_setup_is_an_error(monkeypatch):
    modes = _Modes(monkeypatch)

    with pytest.raises(ValueError, match="not set up"):
        run_repl(mode="atlas")

    assert modes.opened == []


# -- the two modes stay apart -----------------------------------------------------


def test_atlas_mode_holds_no_local_engine_and_never_falls_back(isolated, monkeypatch, capsys):
    _sign_in(isolated)

    def no_engine(*args, **kwargs):
        raise AssertionError("Atlas mode must not open a local engine")

    monkeypatch.setattr("duckdb.connect", no_engine)

    def handler(request):
        raise httpx.ConnectError("refused")

    shell = AtlasShell(_client(handler))
    shell.handle("SELECT 1")
    shell.handle(".connect postgres://somewhere")

    out = capsys.readouterr().out
    assert "Cannot reach Atlas" in out
    assert "Not available in Atlas mode: .connect" in out
    assert not hasattr(shell, "conn")


def test_the_shell_shows_rows_and_notes(isolated, capsys):
    _sign_in(isolated)

    AtlasShell(_client(lambda request: _result(**{"X-Masked-Columns": "id"}))).handle("SELECT 1")

    out = capsys.readouterr().out
    assert "(1 rows)" in out
    assert "Masked columns: id" in out
    assert "Request ID:" in out


def test_atlas_history_is_separate_and_private(isolated, monkeypatch, capsys):
    _sign_in(isolated)
    lines = iter([".local"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(lines))

    assert AtlasShell(_client(lambda request: _result())).run() is True

    history = isolated / ".seeknal" / ".repl_atlas_history"
    assert stat.S_IMODE(history.stat().st_mode) == 0o600
    assert not (isolated / ".seeknal" / ".repl_history").exists()


def test_local_repl_offers_atlas_only_when_the_command_allows_it(monkeypatch, capsys):
    repl = REPL(skip_history=True)
    monkeypatch.setattr(repl, "_save_history", lambda: None)
    lines = iter([".atlas", ".quit"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(lines))

    assert repl.run() is False
    assert "not set up" in capsys.readouterr().out

    repl.atlas_switch = True
    monkeypatch.setattr("builtins.input", lambda prompt: ".atlas")
    assert repl.run() is True


# -- the command ------------------------------------------------------------------


@pytest.fixture
def served(isolated, monkeypatch):
    """A configured, signed-in user and an Atlas that returns one row."""
    _sign_in(isolated)
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
    bodies = []

    def handler(request):
        bodies.append(json.loads(request.content))
        return _result(rows=[{"id": 7}], **{"X-Masked-Columns": "id"})

    original = AtlasQueryClient.__init__

    def init(self, base_url, *, transport=None):
        original(self, base_url, transport=httpx.MockTransport(handler))

    monkeypatch.setattr(AtlasQueryClient, "__init__", init)
    return bodies


def test_exec_reads_local_data_unless_atlas_is_asked_for(served):
    result = CliRunner().invoke(app, ["repl", "-e", "SELECT 1 AS n", "--format", "json"])

    assert result.exit_code == 0, result.output
    assert served == []


def test_exec_atlas_prints_rows_and_passes_the_limit(served):
    result = CliRunner().invoke(
        app, ["repl", "--atlas", "-e", "SELECT id FROM t", "--limit", "5", "-f", "json"]
    )

    assert result.exit_code == 0, result.output
    assert served == [{"sql": "SELECT id FROM t", "maxRows": 5}]
    assert '"id": 7' in result.output
    assert "Masked columns: id" in result.output


def test_exec_atlas_saves_to_a_file_only_when_asked(served, isolated):
    before = set(isolated.iterdir())
    CliRunner().invoke(app, ["repl", "--atlas", "-e", "SELECT id FROM t"])
    assert set(isolated.iterdir()) == before

    result = CliRunner().invoke(
        app, ["repl", "--atlas", "-e", "SELECT id FROM t", "-o", "out.csv"]
    )

    assert result.exit_code == 0, result.output
    assert (isolated / "out.csv").read_text().splitlines() == ["id", "7"]


@pytest.mark.parametrize(
    "args",
    [["--atlas", "--local"], ["--atlas", "--env", "dev"], ["--atlas", "-e", "SELECT 1"]],
)
def test_atlas_option_errors(args):
    result = CliRunner().invoke(app, ["repl", *args])

    assert result.exit_code == 1


# -- Iceberg catalogs in local mode -------------------------------------------------

LAKE = "http://lake.example.test:8181"


@pytest.fixture
def attached(isolated, monkeypatch):
    """A project with an Iceberg catalog; records what is attached and every token request."""
    from seeknal.workflow.materialization.operations import DuckDBIcebergExtension

    (isolated / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    (isolated / "profiles.yml").write_text(
        f"materialization:\n  catalog:\n    type: rest\n    uri: {LAKE}\n    warehouse: w\n"
    )
    monkeypatch.setenv("LAKEKEEPER_URI", LAKE)
    calls: list = []
    monkeypatch.setattr(REPL, "_load_extensions", lambda repl: None)
    for name in ("load_extension", "configure_s3"):
        monkeypatch.setattr(DuckDBIcebergExtension, name, lambda *a, **k: None)
    monkeypatch.setattr(
        DuckDBIcebergExtension, "get_oauth2_token", lambda: calls.append("token") or "t"
    )
    monkeypatch.setattr(
        DuckDBIcebergExtension,
        "attach_rest_catalog",
        lambda *a, **k: calls.append(k["catalog_name"]),
    )
    return calls


@pytest.mark.parametrize("args", [["-e", "SELECT 1 AS n"], ["--local", "-e", "SELECT 1 AS n"]])
def test_exec_on_local_data_leaves_out_a_catalog_that_may_be_atlas(attached, monkeypatch, args):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)

    with pytest.warns(UserWarning, match="may be an Atlas catalog") as caught:
        result = CliRunner().invoke(app, ["repl", *args])

    assert result.exit_code == 0, result.output
    assert attached == []
    (message,) = [str(w.message) for w in caught if "Atlas catalog" in str(w.message)]
    assert "lake.example.test:8181" in message
    assert "seeknal repl --atlas" in message
    assert "--own-iceberg-catalog" in message


def test_the_interactive_local_mode_leaves_it_out_and_says_so_once(
    attached, isolated, monkeypatch
):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
    modes = _Modes(monkeypatch, atlas=[True, True, False], local=[True, True])

    with pytest.warns(UserWarning) as caught:
        run_repl(project_path=isolated)

    assert modes.opened == ["atlas", "local", "atlas", "local", "atlas"]
    assert attached == []
    assert len([w for w in caught if "Atlas catalog" in str(w.message)]) == 1


@pytest.mark.parametrize("own", [False, True])
def test_local_mode_attaches_a_catalog_that_is_not_atlas(attached, monkeypatch, own):
    if own:
        monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
        monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", LAKE)

    result = CliRunner().invoke(app, ["repl", "-e", "SELECT 1 AS n"])

    assert result.exit_code == 0, result.output
    assert attached == ["token", "iceberg"]


@pytest.mark.parametrize("governance", [False, True])
@pytest.mark.parametrize("command", ["sync", "test"])
def test_source_commands_leave_out_a_catalog_that_may_be_atlas(
    attached, isolated, monkeypatch, command, governance
):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    if governance:
        monkeypatch.setenv("ATLAS_GOVERNANCE", "enforce")
    monkeypatch.setattr(
        "seeknal.integrations.atlas_catalog.AtlasCatalogClient.list_datasets",
        lambda self, **k: [],
    )
    (isolated / "seeknal_agent.yml").write_text(
        "sources:\n  lake:\n    source_kind: connected\n    source_type: database\n"
        "    connector: iceberg\n    namespace: iceberg\n    access: read_only\n"
        "    role: business_source_of_truth\n    context_sync:\n      enabled: true\n"
    )

    with pytest.warns(UserWarning, match="may be an Atlas catalog") as caught:
        CliRunner().invoke(app, ["source", command, "lake", "--project", str(isolated)])

    assert attached == []
    assert len([w for w in caught if "Atlas catalog" in str(w.message)]) == 1


def test_document_leaves_out_a_catalog_that_may_be_atlas(attached, isolated, monkeypatch):
    from seeknal.cli import document

    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    sources = isolated / "seeknal" / "sources"
    sources.mkdir(parents=True)
    (sources / "orders.yml").write_text("kind: source\nname: orders\nsource: csv\ntable: o.csv\n")

    class Model:
        def invoke(self, prompt):
            return "{}"

    monkeypatch.setattr("seeknal.ask.agents.providers.get_llm", lambda **kwargs: Model(), raising=False)

    with pytest.warns(UserWarning, match="may be an Atlas catalog"):
        document.generate_docs(project=str(isolated), dry_run=True)

    assert attached == []


# -- the address -------------------------------------------------------------------

_UNENCRYPTED = "travel unencrypted"


@pytest.mark.parametrize(
    "address, warned",
    [
        ("http://atlas.example.test:4200", True),
        ("HTTP://10.0.0.5:4200", True),
        ("https://atlas.example.test", False),
        ("http://localhost:4200", False),
        ("http://127.0.0.1:4200", False),
        ("http://[::1]:4200", False),
    ],
)
def test_exec_atlas_warns_about_an_unencrypted_address(served, monkeypatch, address, warned):
    monkeypatch.setenv("ATLAS_PORTAL_URL", address)

    result = CliRunner().invoke(app, ["repl", "--atlas", "-e", "SELECT 1", "-f", "json"])

    assert result.exit_code == 0, result.output
    assert len(served) == 1
    assert result.stderr.count(_UNENCRYPTED) == (1 if warned else 0)
    assert _UNENCRYPTED not in result.stdout
    assert ("ATLAS_PORTAL_URL" in result.stderr) is warned


def test_the_interactive_atlas_mode_warns_once(isolated, monkeypatch, capsys):
    (isolated / "atlas.json").write_text(json.dumps({"portal_url": "http://atlas.example.test"}))
    modes = _Modes(monkeypatch, atlas=[True, False], local=[True])

    run_repl()

    assert modes.opened == ["atlas", "local", "atlas"]
    captured = capsys.readouterr()
    assert captured.err.count(_UNENCRYPTED) == 1
    assert "seeknal auth config set --host" in captured.err


def test_local_mode_does_not_warn_about_the_address(monkeypatch, capsys):
    monkeypatch.setenv("ATLAS_PORTAL_URL", "http://atlas.example.test")
    _Modes(monkeypatch)

    run_repl(mode="local")

    assert _UNENCRYPTED not in capsys.readouterr().err


ADDRESS_WITH_PASSWORD = "https://bob:not-a-real-password@atlas.example.test"


@pytest.mark.parametrize("args", [["--atlas"], ["--atlas", "-e", "SELECT 1"]])
def test_an_address_with_a_password_is_refused_without_printing_it(served, monkeypatch, args):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ADDRESS_WITH_PASSWORD)

    result = CliRunner().invoke(app, ["repl", *args])

    assert result.exit_code == 1
    assert served == []
    assert "user name or password" in " ".join(result.output.split())
    assert "not-a-real-password" not in result.output


def test_the_default_mode_says_why_it_opens_local_data(monkeypatch, capsys):
    monkeypatch.setenv("ATLAS_PORTAL_URL", ADDRESS_WITH_PASSWORD)
    modes = _Modes(monkeypatch)

    run_repl()

    assert modes.opened == ["local"]
    captured = capsys.readouterr()
    assert "user name or password" in captured.err
    assert "not-a-real-password" not in captured.out + captured.err


def test_the_client_refuses_an_address_with_a_password():
    with pytest.raises(AtlasQueryError, match="user name or password") as error:
        AtlasQueryClient(ADDRESS_WITH_PASSWORD)

    assert "not-a-real-password" not in str(error.value)


# -- the answer ----------------------------------------------------------------------


def _answer(body: str) -> httpx.Response:
    return httpx.Response(200, content=body.encode())


def _column(isolated, values: str, column_type: str = "") -> list:
    """The values of a one-column answer whose cells are written as in ``values``."""
    _sign_in(isolated)
    rows = ",".join(f'{{"v":{value}}}' for value in values.split("|"))
    body = f'{{"columns":[{{"name":"v","type":"{column_type}"}}],"rows":[{rows}]}}'
    return [row[0] for row in _client(lambda request: _answer(body)).query("SELECT v").rows]


@pytest.mark.parametrize(
    "values, column_type, expected",
    [
        ("47.50|47.25|null|3", "DECIMAL(10,2)", ["47.50", "47.25", None, "3"]),
        ("47.25|47.75", "decimal", ["47.25", "47.75"]),
        # An unknown type: exact as soon as one value needs it.
        ("47.50|47.25|3", "", ["47.50", "47.25", "3"]),
        ("9007199254740993|0.5", "", ["9007199254740993", "0.5"]),
    ],
)
def test_a_decimal_column_holds_exact_decimals_only(isolated, values, column_type, expected):
    column = _column(isolated, values, column_type)

    assert {type(value) for value in column if value is not None} == {Decimal}
    assert [None if value is None else str(value) for value in column] == expected


@pytest.mark.parametrize(
    "values, column_type, expected",
    [
        ("47.50|1e-07|3", "DOUBLE", [47.5, 1e-07, 3.0]),
        ("0.1|2|null", "", [0.1, 2.0, None]),
        ("1.50|NaN", "", [1.5, None]),
    ],
)
def test_a_float_column_holds_floats_only(isolated, values, column_type, expected):
    column = _column(isolated, values, column_type)

    assert {type(value) for value in column if value is not None} == {float}
    assert [None if value != value else value for value in column] == expected


def test_other_values_are_left_as_they_are(isolated):
    assert _column(isolated, "1|2|null", "BIGINT") == [1, 2, None]
    assert _column(isolated, 'true|false|"47.50"') == [True, False, "47.50"]
    assert _column(isolated, '[47.50,47.25]|{"a":1,"b":2.5}') == [
        [Decimal("47.50"), Decimal("47.25")],
        {"a": 1, "b": Decimal("2.5")},
    ]


@pytest.fixture
def amounts(isolated, monkeypatch):
    """A signed-in user whose query returns 47.50 and 47.25."""
    _sign_in(isolated)
    monkeypatch.setenv("ATLAS_PORTAL_URL", ATLAS)
    body = '{"columns":[{"name":"amount","type":"DECIMAL"}],"rows":[{"amount":47.50},{"amount":47.25}]}'
    original = AtlasQueryClient.__init__
    monkeypatch.setattr(
        AtlasQueryClient,
        "__init__",
        lambda self, base_url: original(
            self, base_url, transport=httpx.MockTransport(lambda request: _answer(body))
        ),
    )
    return isolated


def test_decimals_are_exported_to_parquet_and_json(amounts):
    query = ["repl", "--atlas", "-e", "SELECT amount FROM t"]

    saved = CliRunner().invoke(app, [*query, "-o", "out.parquet"])
    printed = CliRunner().invoke(app, [*query, "-f", "json"])

    assert saved.exit_code == 0, saved.output
    import pyarrow.parquet as pq

    assert pq.read_table(amounts / "out.parquet").column("amount").to_pylist() == [
        Decimal("47.50"),
        Decimal("47.25"),
    ]
    assert json.loads(printed.stdout) == [{"amount": "47.50"}, {"amount": "47.25"}]


@pytest.mark.parametrize(
    "columns, row, message",
    [
        (["id", "id"], {"id": 2}, "more than one column called 'id'"),
        (["ID"], {"id": 2}, "no value for column 'ID'"),
    ],
)
def test_a_result_that_cannot_be_shown_correctly_is_an_error(isolated, columns, row, message):
    _sign_in(isolated)

    with pytest.raises(AtlasQueryError, match=message):
        _client(lambda request: _result(rows=[row], columns=columns)).query("SELECT 1")


@pytest.mark.parametrize("space", ["\u00a0", "\u202f", "\u3000"])
def test_table_output_shows_other_spaces_as_a_space(space):
    assert "1 000" in format_table(["x"], [(f"1{space}000",)])


@pytest.mark.parametrize("sql", ["", "  "])
def test_exec_atlas_with_an_empty_statement_fails(served, monkeypatch, sql):
    monkeypatch.setattr("builtins.input", lambda prompt: pytest.fail("no shell may open"))

    result = CliRunner().invoke(app, ["repl", "--atlas", "-e", sql], input="SELECT 1\n")

    assert result.exit_code == 1
    assert "No SQL provided" in result.output
    assert served == []
