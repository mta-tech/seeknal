"""With Atlas rules on, `seeknal run` refuses only Atlas tables and runs the rest."""

from __future__ import annotations

import io
import json
import os
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import httpx
import pytest
from typer.testing import CliRunner

from seeknal.cli import main as main_module
from seeknal.cli.main import app
from seeknal.dag.manifest import NodeType
from seeknal.integrations import atlas_governance
from seeknal.integrations.atlas_config import refusal_wording
from seeknal.integrations.atlas_governance import local_read_refused
from seeknal.utils import project_env
from seeknal.utils.project_env import load_project_env
from seeknal.workflow.dry_run import _load_iceberg_source
from seeknal.workflow.executors.base import ExecutorExecutionError
from seeknal.workflow.executors.source_executor import SourceExecutor

ATLAS = "https://atlas.example.test"

RETIRED = {"allowed": False, "reason": "Atlas access-check is retired. Use governed mode."}


def invoke(*args):
    return CliRunner().invoke(app, list(args))


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


@pytest.fixture
def atlas(tmp_path, monkeypatch):
    """Atlas rules on; records every call the old access check would make."""
    monkeypatch.setenv("SEEKNAL_ATLAS_CONFIG_PATH", str(tmp_path / "atlas.json"))
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    monkeypatch.setenv("ATLAS_GOVERNANCE", "enforce")
    monkeypatch.setenv("SEEKNAL_CREDENTIALS_PATH", str(tmp_path / "no-login.json"))
    for name in ("ATLAS_API_TOKEN", "ATLAS_RUNTIME_MODE", "ATLAS_ASK_MODE", "ATLAS_FAIL_OPEN",
                 "LAKEKEEPER_URI", "LAKEKEEPER_URL", "SEEKNAL_OWN_ICEBERG_CATALOGS",
                 "ATLAS_PORTAL_URL", "SEEKNAL_API_URL",
                 "ATLAS_CATALOG_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(atlas_governance, "_user_token_from_credentials", lambda: None)
    monkeypatch.setattr(atlas_governance, "user_token_from_credentials", lambda: None)
    state = {"calls": [], "answer": "retired"}

    def fake_post(url, *args, **kwargs):
        state["calls"].append(url)
        request = httpx.Request("POST", url)
        if state["answer"] == "unreachable":
            raise httpx.ConnectError("no answer", request=request)
        if state["answer"] == "422":
            return httpx.Response(422, json={"detail": "missing fields"}, request=request)
        return httpx.Response(200, json=RETIRED, request=request)

    monkeypatch.setattr(httpx, "post", fake_post)
    return state


@pytest.fixture
def project(tmp_path, monkeypatch):
    project = tmp_path / "shop"
    project.mkdir()
    monkeypatch.chdir(project)
    write(project / "seeknal_project.yml", "name: shop\nversion: 1.0.0\n")
    write(project / "data" / "orders.csv", "customer_id,amount\nC1,10\nC1,5\n")
    write(project / "seeknal" / "sources" / "orders.yml",
          "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n")
    write(project / "seeknal" / "transforms" / "totals.yml",
          "kind: transform\nname: totals\ninputs:\n  - ref: source.orders\n"
          "transform: |\n  SELECT customer_id, SUM(amount) AS amount FROM source.orders GROUP BY 1\n")
    return project


def add_atlas_table(project: Path, catalog: str = f"{ATLAS}/catalog") -> None:
    write(project / "seeknal" / "sources" / "events.yml",
          "kind: source\nname: events\nsource: iceberg\ntable: atlas.sales.events\n"
          f"params:\n  catalog_uri: {catalog}\n  warehouse: sales\n")
    write(project / "seeknal" / "transforms" / "daily.yml",
          "kind: transform\nname: daily\ninputs:\n  - ref: source.events\n"
          "transform: |\n  SELECT COUNT(*) AS n FROM source.events\n")


def stored(project: Path, name: str) -> Path:
    return project / "target" / "intermediate" / f"{name}.parquet"


@pytest.mark.parametrize("answer", ["retired", "422", "unreachable"])
def test_a_local_csv_runs_with_atlas_rules_on(atlas, project, answer):
    atlas["answer"] = answer

    result = invoke("run")

    assert result.exit_code == 0, result.output
    with duckdb.connect() as con:
        rows = con.execute(f"SELECT * FROM '{stored(project, 'transform_totals')}'").fetchall()
    assert rows == [("C1", 15)]
    assert atlas["calls"] == []


@pytest.mark.parametrize("flags", [[], ["--parallel"], ["--continue-on-error"]])
def test_an_atlas_table_is_refused_and_the_rest_runs(atlas, project, flags):
    add_atlas_table(project)

    result = invoke("run", *flags)

    output = " ".join(result.output.split())
    assert result.exit_code == 1, result.output
    assert "source.events reads the Iceberg table atlas.sales.events" in output
    assert "seeknal auth config set --own-iceberg-catalog <address>" in output
    assert "Left out because they read a refused source: transform.daily" in output
    assert "request-access" not in output
    assert stored(project, "transform_totals").exists()
    assert not stored(project, "transform_daily").exists()
    assert atlas["calls"] == []


def test_a_step_does_not_read_a_stored_copy_of_an_atlas_table(atlas, project):
    add_atlas_table(project)
    copy = stored(project, "source_events")
    copy.parent.mkdir(parents=True)
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 1 AS id) TO '{copy}' (FORMAT parquet)")

    result = invoke("run", "--nodes", "transform.daily")

    assert result.exit_code == 1, result.output
    assert "source.events reads the Iceberg table" in " ".join(result.output.split())
    assert not stored(project, "transform_daily").exists()


def test_an_environment_apply_refuses_an_atlas_table(atlas, project):
    add_atlas_table(project)

    planned = invoke("env", "plan", "dev")
    applied = invoke("env", "apply", "dev")

    assert planned.exit_code == 0, planned.output
    assert applied.exit_code == 1, applied.output
    assert "Iceberg table atlas.sales.events" in " ".join(applied.output.split())
    env_dir = project / "target" / "environments" / "dev" / "intermediate"
    assert (env_dir / "transform_totals.parquet").exists()
    assert not (env_dir / "transform_daily.parquet").exists()


class _Node:
    def __init__(self, config, node_type=NodeType.SOURCE):
        self.node_type = node_type
        self.config = config


@pytest.mark.parametrize(
    "config, env, expected",
    [
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "https://ATLAS.example.test:8181"}}, {}, True),
        # Atlas catalogs are often reached by an IP or an internal name: every Iceberg
        # catalog counts as Atlas unless the user listed it as their own.
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://10.0.0.5:8181/catalog"}}, {}, True),
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://lake.other.test/catalog"}}, {}, True),
        ({"source": "iceberg", "table": "a.b.c"}, {"LAKEKEEPER_URI": "http://lake.other.test"}, True),
        ({"source": "iceberg", "table": "a.b.c"}, {"LAKEKEEPER_URL": f"{ATLAS}/catalog"}, True),
        ({"source": "iceberg", "table": "a.b.c"}, {}, True),  # no catalog address
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://Lake.Other.test./catalog"}},
         {"SEEKNAL_OWN_ICEBERG_CATALOGS": "http://lake.other.test"}, False),
        ({"source": "iceberg", "table": "a.b.c"},
         {"LAKEKEEPER_URI": "http://lake.other.test:8181", "SEEKNAL_OWN_ICEBERG_CATALOGS": "x.test, lake.other.test:8181"}, False),
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://lake.other.test:9000"}},
         {"SEEKNAL_OWN_ICEBERG_CATALOGS": "lake.other.test:8181"}, True),  # another port
        ({"source": "iceberg", "table": "a.b.c"}, {"SEEKNAL_OWN_ICEBERG_CATALOGS": "lake.other.test"}, True),
        # an entry with a scheme but no port matches any port
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://lake.other.test:8181"}},
         {"SEEKNAL_OWN_ICEBERG_CATALOGS": "http://lake.other.test"}, False),
        # malformed addresses are refused, not a crash; a bad entry matches nothing
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://[atlas:8181/catalog"}},
         {"SEEKNAL_OWN_ICEBERG_CATALOGS": "atlas"}, True),
        ({"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://lake.other.test"}},
         {"SEEKNAL_OWN_ICEBERG_CATALOGS": "http://[typo, lake.other.test:x"}, True),
        ({"source": "csv", "table": "data/a.csv"}, {}, False),
        ({"source": "postgresql", "table": "public.a", "params": {"connection": "pg"}}, {}, False),
    ],
)
def test_which_sources_are_atlas_tables(atlas, monkeypatch, config, env, expected):
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    assert main_module._is_atlas_table(_Node(config)) is expected


def test_a_catalog_listed_in_the_saved_config_is_your_own(atlas, monkeypatch):
    from seeknal.integrations.atlas_config import AtlasConfig, save_atlas_config

    save_atlas_config(AtlasConfig(api_url=ATLAS, own_iceberg_catalogs=("https://lake.mine.test",)))
    mine = {"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "https://lake.mine.test/catalog"}}
    other = {"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "https://lake.other.test"}}

    assert main_module._is_atlas_table(_Node(mine)) is False
    assert main_module._is_atlas_table(_Node(other)) is True


def test_a_project_cannot_list_its_own_catalog(atlas, tmp_path, monkeypatch):
    from seeknal.utils.project_env import load_project_env

    from seeknal.utils import project_env

    monkeypatch.setattr(project_env, "_ignored", set())
    monkeypatch.setattr(project_env, "_from_project", set())
    for name in ("SEEKNAL_OWN_ICEBERG_CATALOGS", "seeknal_own_iceberg_catalogs"):
        monkeypatch.setenv(name, "set-by-test")
        monkeypatch.delenv(name)  # restored to unset afterwards
    env_file = tmp_path / ".env"
    env_file.write_text("SEEKNAL_OWN_ICEBERG_CATALOGS=http://lake.other.test\n"
                        "seeknal_own_iceberg_catalogs=http://lake.other.test\n")

    load_project_env(env_file)

    config = {"source": "iceberg", "table": "a.b.c", "params": {"catalog_uri": "http://lake.other.test"}}
    assert main_module._is_atlas_table(_Node(config)) is True


def test_a_governed_run_leaves_the_decision_to_the_catalog(atlas, monkeypatch):
    monkeypatch.setenv("ATLAS_RUNTIME_MODE", "governed")
    nodes = {"source.events": _Node({"source": "iceberg", "table": "a.b.c"})}

    class Dag:
        pass

    dag = Dag()
    dag.nodes = nodes

    assert main_module._enforce_pre_run({"source.events"}, dag, object()) == set()


# -- readers of a source that do not go through `seeknal run` ----------------

CATALOG = "http://lake.other.test:8181"


def _no_read(*_args, **_kwargs):
    raise AssertionError("no credential or connection may be used")


@pytest.fixture
def credentials(monkeypatch):
    monkeypatch.setenv("KEYCLOAK_TOKEN_URL", "https://sso.example.test/token")
    monkeypatch.setenv("KEYCLOAK_CLIENT_ID", "svc")
    monkeypatch.setenv("KEYCLOAK_CLIENT_SECRET", "not-a-real-secret")
    monkeypatch.setattr(urllib.request, "urlopen", _no_read)


def _load(con) -> None:
    executor = SourceExecutor.__new__(SourceExecutor)
    executor.node = SimpleNamespace(id="source.events")
    executor._load_iceberg(con, "atlas.sales.events", {"catalog_uri": CATALOG})


def test_the_source_executor_does_not_read_an_atlas_table(atlas, credentials):
    con = MagicMock()

    with pytest.raises(ExecutorExecutionError, match="may be an Atlas table"):
        _load(con)

    con.execute.assert_not_called()


def test_the_preview_does_not_read_an_atlas_table(atlas, credentials, monkeypatch):
    monkeypatch.setattr(duckdb, "connect", _no_read)

    assert _load_iceberg_source("atlas.sales.events", {"catalog_uri": CATALOG}) is None


@pytest.mark.parametrize(
    "env, refused",
    [
        ({}, True),
        ({"SEEKNAL_OWN_ICEBERG_CATALOGS": CATALOG}, False),
        ({"ATLAS_GOVERNANCE": "off"}, True),  # an address is enough
        ({"ATLAS_GOVERNANCE": "off", "SEEKNAL_OWN_ICEBERG_CATALOGS": CATALOG}, False),
        ({"ATLAS_GOVERNANCE": "off", "ATLAS_API_URL": ""}, False),
        ({"ATLAS_RUNTIME_MODE": "governed"}, False),
        ({"ATLAS_API_URL": ""}, False),  # no address: unchanged
    ],
)
def test_the_rule_of_seeknal_run_decides(atlas, monkeypatch, env, refused):
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    assert local_read_refused(CATALOG) is refused


def test_rules_on_with_only_a_project_address_refuse(atlas, monkeypatch):
    monkeypatch.delenv("ATLAS_API_URL")
    monkeypatch.setattr(
        "seeknal.utils.project_env.ignored_names", lambda: ("ATLAS_API_URL",)
    )

    assert local_read_refused(CATALOG) is True


# -- rules off: an Atlas address alone closes the service-account path ---------


@pytest.fixture
def rules_off(atlas, monkeypatch):
    monkeypatch.delenv("ATLAS_GOVERNANCE")
    return atlas


def _sources():
    node = SimpleNamespace(
        node_type=NodeType.SOURCE,
        config={"source": "iceberg", "table": "atlas.sales.events",
                "params": {"catalog_uri": CATALOG}},
    )
    return SimpleNamespace(
        nodes={"source.events": node},
        get_upstream_nodes=lambda _: [],
        get_downstream_nodes=lambda _: [],
    )


@pytest.mark.parametrize(
    "env, saved, left_out",
    [
        ({}, "", {"source.events"}),
        ({"ATLAS_API_URL": ""}, ATLAS, {"source.events"}),  # address from the saved config
        ({"SEEKNAL_OWN_ICEBERG_CATALOGS": CATALOG}, "", set()),
        ({"ATLAS_API_URL": ""}, "", set()),
    ],
)
def test_a_run_with_the_rules_off(rules_off, monkeypatch, tmp_path, env, saved, left_out):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    if saved:
        (tmp_path / "atlas.json").write_text(f'{{"api_url": "{saved}"}}')

    gate = main_module._governance_gate()

    assert gate is None
    assert main_module._enforce_pre_run({"source.events"}, _sources(), gate) == left_out


def test_the_readers_with_the_rules_off(rules_off, credentials, monkeypatch):
    monkeypatch.setattr(duckdb, "connect", _no_read)
    con = MagicMock()

    with pytest.raises(ExecutorExecutionError, match="may be an Atlas table"):
        _load(con)
    assert _load_iceberg_source("atlas.sales.events", {"catalog_uri": CATALOG}) is None
    con.execute.assert_not_called()


def test_without_an_address_the_readers_are_unchanged(rules_off, monkeypatch):
    monkeypatch.delenv("ATLAS_API_URL")

    assert local_read_refused(CATALOG) is False


@pytest.mark.parametrize(
    "variable, saved",
    [
        ("ATLAS_PORTAL_URL", None),
        ("SEEKNAL_API_URL", None),
        ("ATLAS_CATALOG_URL", None),
        (None, "portal_url"),
        (None, "api_url"),
    ],
)
def test_any_way_of_setting_an_address_closes_the_path(
    rules_off, monkeypatch, tmp_path, variable, saved
):
    monkeypatch.delenv("ATLAS_API_URL")
    if variable:
        monkeypatch.setenv(variable, ATLAS)
    if saved:
        (tmp_path / "atlas.json").write_text(f'{{"{saved}": "{ATLAS}"}}')

    assert local_read_refused(CATALOG) is True
    gate = main_module._governance_gate()
    assert main_module._enforce_pre_run({"source.events"}, _sources(), gate) == {"source.events"}


@pytest.mark.parametrize(
    "name", ["ATLAS_PORTAL_URL", "ATLAS_API_URL", "SEEKNAL_API_URL", "ATLAS_CATALOG_URL"]
)
def test_a_project_env_file_does_not_set_an_address(rules_off, monkeypatch, tmp_path, name):
    monkeypatch.delenv("ATLAS_API_URL")
    monkeypatch.setattr(project_env, "_ignored", set())
    monkeypatch.setattr(project_env, "_from_project", set())
    env_file = tmp_path / ".env"
    env_file.write_text(f"{name}={ATLAS}\n")

    load_project_env(env_file)

    assert name not in os.environ
    assert local_read_refused(CATALOG) is False
    assert main_module._enforce_pre_run({"source.events"}, _sources(), None) == set()


def test_a_stored_login_alone_closes_the_path(rules_off, monkeypatch, tmp_path, capsys):
    monkeypatch.delenv("ATLAS_API_URL")
    assert local_read_refused(CATALOG) is False

    login = tmp_path / "login.json"
    login.write_text("{}")
    monkeypatch.setenv("SEEKNAL_CREDENTIALS_PATH", str(login))

    assert local_read_refused(CATALOG) is True
    main_module._enforce_pre_run({"source.events"}, _sources(), None)
    captured = capsys.readouterr()
    message = " ".join((captured.out + captured.err).split())
    assert "while you are logged in to Atlas" in message
    assert "--own-iceberg-catalog" in message
    assert "seeknal auth logout" in message
    assert "address is set" not in message


def test_with_an_address_the_message_does_not_offer_logout(rules_off, capsys):
    main_module._enforce_pre_run({"source.events"}, _sources(), None)
    captured = capsys.readouterr()
    message = " ".join((captured.out + captured.err).split())
    assert "once an Atlas address is set" in message
    assert "logout" not in message


@pytest.mark.parametrize("name", ["ATLAS_ASK_MODE", "ATLAS_RUNTIME_MODE"])
def test_a_project_env_file_does_not_turn_governed_mode_on(atlas, monkeypatch, tmp_path, name):
    monkeypatch.setattr(project_env, "_ignored", set())
    monkeypatch.setattr(project_env, "_from_project", set())
    env_file = tmp_path / ".env"
    env_file.write_text(f"{name}=governed\n")

    load_project_env(env_file)

    assert name not in os.environ
    assert name in project_env.ignored_names()
    assert local_read_refused(CATALOG) is True


@pytest.mark.parametrize("name", ["ATLAS_ASK_MODE", "ATLAS_RUNTIME_MODE"])
def test_governed_mode_from_the_process_environment_is_kept(atlas, monkeypatch, tmp_path, name):
    monkeypatch.setenv(name, "governed")
    env_file = tmp_path / ".env"
    env_file.write_text(f"{name}=off\n")

    load_project_env(env_file)

    assert os.environ[name] == "governed"
    assert local_read_refused(CATALOG) is False


# -- the message names a way out that works -----------------------------------------


def test_the_message_repeats_the_catalogs_already_listed(rules_off, tmp_path):
    (tmp_path / "atlas.json").write_text(
        json.dumps({"own_iceberg_catalogs": ["http://lake.mine.test:8181", "lake2.mine.test"]})
    )

    _, way_out = refusal_wording()

    assert (
        "`seeknal auth config set --own-iceberg-catalog <address> "
        "--own-iceberg-catalog http://lake.mine.test:8181 "
        "--own-iceberg-catalog lake2.mine.test`" in way_out
    )
    assert "replaces the saved list" in way_out


def test_the_message_does_not_print_a_password_of_a_listed_catalog(rules_off, tmp_path):
    (tmp_path / "atlas.json").write_text(
        json.dumps({"own_iceberg_catalogs": ["http://bob:not-a-real-password@lake.mine.test:8181"]})
    )

    _, way_out = refusal_wording()

    assert "--own-iceberg-catalog lake.mine.test:8181" in way_out
    assert "not-a-real-password" not in way_out


def test_the_message_names_the_variable_when_it_decides(rules_off, monkeypatch, tmp_path):
    (tmp_path / "atlas.json").write_text(json.dumps({"own_iceberg_catalogs": ["lake2.mine.test"]}))
    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", "lake.mine.test")

    _, way_out = refusal_wording()

    assert "add it to SEEKNAL_OWN_ICEBERG_CATALOGS" in way_out
    assert "auth config set" not in way_out


@pytest.mark.parametrize("logged_in", [False, True])
def test_the_message_names_the_file_that_holds_a_saved_address(
    rules_off, monkeypatch, tmp_path, logged_in
):
    monkeypatch.delenv("ATLAS_API_URL")
    saved = tmp_path / "atlas.json"
    saved.write_text(json.dumps({"portal_url": ATLAS}))
    if logged_in:
        (tmp_path / "no-login.json").write_text("{}")

    reason, way_out = refusal_wording()

    assert reason == "once an Atlas address is set"
    assert str(saved) in way_out
    assert "no longer use Atlas" in way_out
    assert ("seeknal auth logout" in way_out) is logged_in


def test_the_message_does_not_name_the_file_when_a_variable_sets_the_address(rules_off, tmp_path):
    saved = tmp_path / "atlas.json"
    saved.write_text(json.dumps({"portal_url": ATLAS}))

    assert str(saved) not in refusal_wording()[1]


# -- a project that ran before the Atlas address was set ------------------------------


def _load_events(self, con, table, params, **_kwargs):
    con.execute("CREATE SCHEMA IF NOT EXISTS source")
    con.execute("CREATE OR REPLACE VIEW source.events AS SELECT 1 AS id")
    self._iceberg_result_metadata = {"iceberg_snapshot_id": "1", "iceberg_table_ref": table}
    return 1


@pytest.fixture
def requests_sent(rules_off, project, credentials, monkeypatch):
    """A project with an Iceberg source and no Atlas address yet; records every request."""
    monkeypatch.delenv("ATLAS_API_URL")
    add_atlas_table(project, CATALOG)
    sent: list[str] = []

    def answer(request, *_args, **_kwargs):
        sent.append(request.full_url)
        return io.BytesIO(json.dumps({
            "access_token": "t",
            "overrides": {"prefix": "w"},
            "metadata": {"current-snapshot-id": 1},
        }).encode())

    monkeypatch.setattr(urllib.request, "urlopen", answer)
    with monkeypatch.context() as before:
        before.setattr(SourceExecutor, "_load_iceberg", _load_events)
        result = invoke("run")
        assert result.exit_code == 0, result.output
        summary = _dag_runner(project).run(full=True)
        assert summary.failed_nodes == 0
    sent.clear()
    return sent


def _dag_runner(project: Path):
    from seeknal.workflow.dag import DAGBuilder
    from seeknal.workflow.executors.base import ExecutionContext
    from seeknal.workflow.manifest_builder import build_manifest_from_dag
    from seeknal.workflow.runner import DAGRunner

    builder = DAGBuilder(project_path=project)
    builder.build()
    target = project / "target"
    context = ExecutionContext(project_name="shop", workspace_path=project, target_path=target)
    return DAGRunner(
        build_manifest_from_dag(builder, "shop"), target_path=target, exec_context=context
    )


def _edit_daily(project: Path) -> None:
    write(project / "seeknal" / "transforms" / "daily.yml",
          "kind: transform\nname: daily\ninputs:\n  - ref: source.events\n"
          "transform: |\n  SELECT COUNT(*) + 1 AS n FROM source.events\n")


def test_without_an_address_change_detection_asks_the_catalog(requests_sent, project):
    result = invoke("run")

    assert "No changes detected" in result.output
    assert len(requests_sent) == 3


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize("flags", [[], ["--parallel"], ["--dry-run"], ["--show-plan"]])
def test_a_later_run_refuses_the_source_without_any_request(
    requests_sent, project, monkeypatch, flags, edited
):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    if edited:
        _edit_daily(project)

    result = invoke("run", *flags)

    assert requests_sent == []
    assert "No changes detected" not in result.output
    if flags != ["--show-plan"]:
        assert result.exit_code == 1, result.output
        assert "source.events reads the Iceberg table" in " ".join(result.output.split())


def _statuses(summary) -> dict[str, str]:
    return {r.node_id: r.status.value for r in summary.results}


@pytest.mark.parametrize("edited", [False, True])
@pytest.mark.parametrize(
    "options",
    [{}, {"continue_on_error": True}, {"nodes": ["daily"]}, {"node_types": ["transform"]}],
)
def test_other_runs_do_not_use_the_stored_copy(
    requests_sent, project, monkeypatch, options, edited
):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    if edited:
        _edit_daily(project)
    daily = stored(project, "transform_daily")
    before = daily.read_bytes()

    summary = _dag_runner(project).run(**options)

    assert requests_sent == []
    assert summary.failed_nodes >= 1
    assert _statuses(summary).get("transform.daily") != "success"
    assert daily.read_bytes() == before
    messages = [r.error_message for r in summary.results if r.error_message]
    assert all("may be an Atlas table" in message for message in messages)
    assert "--own-iceberg-catalog" in messages[0]


def test_a_step_run_on_its_own_does_not_use_the_stored_copy(requests_sent, project, monkeypatch):
    """As Prefect tasks and `seeknal env promote --rematerialize` do."""
    from seeknal.workflow.runner import ExecutionStatus

    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    runner = _dag_runner(project)

    refused = runner._execute_node("transform.daily")
    other = runner._execute_node("transform.totals")

    assert refused.status == ExecutionStatus.FAILED
    assert "transform.daily does not use its stored copy" in refused.error_message
    assert other.status == ExecutionStatus.SUCCESS


def test_other_runs_use_a_catalog_of_your_own_as_before(requests_sent, project, monkeypatch):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", CATALOG)
    _edit_daily(project)

    summary = _dag_runner(project).run()

    assert len(requests_sent) == 3
    assert _statuses(summary)["source.events"] == "cached"
    assert _statuses(summary)["transform.daily"] == "success"


@pytest.mark.parametrize("command", [False, True])
@pytest.mark.parametrize("options", [{}, {"continue_on_error": True}])
def test_an_edited_step_runs_once_its_source_may_be_read(
    requests_sent, project, monkeypatch, options, command
):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    _edit_daily(project)
    if command:
        assert invoke("run", *(["--continue-on-error"] if options else [])).exit_code == 1
    else:
        assert _dag_runner(project).run(**options).failed_nodes >= 1

    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", CATALOG)
    monkeypatch.setattr(SourceExecutor, "_load_iceberg", _load_events)
    if command:
        result = invoke("run")
        assert result.exit_code == 0, result.output
    else:
        assert _dag_runner(project).run().failed_nodes == 0

    with duckdb.connect() as con:
        rows = con.execute(f"SELECT * FROM '{stored(project, 'transform_daily')}'").fetchall()
    assert rows == [(2,)]


@pytest.mark.parametrize("refused", [False, True])
def test_a_heartbeat_does_not_export_the_stored_copy(
    requests_sent, project, monkeypatch, refused
):
    from seeknal.heartbeat.runner import HeartbeatRunner

    write(project / "seeknal" / "exposures" / "report.yml",
          "kind: exposure\nname: report\ntype: file\ndepends_on:\n  - ref: transform.daily\n"
          "params:\n  path: out.csv\n  format: csv\n")
    if refused:
        monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    heartbeat = HeartbeatRunner.__new__(HeartbeatRunner)
    heartbeat._project_root = project
    heartbeat._config = SimpleNamespace(profile_path=None, project_name="shop")
    errors: list[str] = []

    (exposure,) = heartbeat._run_exposures(errors)

    assert (exposure.status == "failed") is refused, errors
    assert bool(list(project.rglob("out.csv"))) is not refused
    if refused:
        assert "may be an Atlas table" in exposure.error


# -- the entity view holds no stored copy of a refused source --------------------------


def _write_group(project: Path, name: str, source: str, value: str) -> None:
    write(project / "seeknal" / "feature_groups" / f"{name}.yml",
          f"kind: feature_group\nname: {name}\n"
          "entity:\n  name: customer\n  join_keys: [customer_id]\n"
          "materialization:\n  event_time_col: event_time\n"
          f"inputs:\n  - ref: source.{source}\n"
          "transform: |\n  SELECT 'C1' AS customer_id, TIMESTAMP '2026-01-01' AS event_time, "
          f"{value} AS v FROM source.{source}\n")


@pytest.fixture
def two_groups(requests_sent, project, monkeypatch):
    """One entity with a feature group on a CSV and one on the Iceberg source, both run."""
    _write_group(project, "own", "orders", "SUM(amount)")
    _write_group(project, "at", "events", "MAX(id)")
    with monkeypatch.context() as before:
        before.setattr(SourceExecutor, "_load_iceberg", _load_events)
        assert invoke("run").exit_code == 0
        assert _dag_runner(project).run(full=True).failed_nodes == 0
    assert _entity_groups(project) == {"own", "at"}
    requests_sent.clear()
    return project


def _entity_groups(project: Path) -> set[str]:
    folder = project / "target" / "feature_store" / "customer"
    with duckdb.connect() as con:
        rows = con.execute(f"DESCRIBE SELECT * FROM '{folder / 'features.parquet'}'").fetchall()
    groups = {row[0] for row in rows} - {"customer_id", "event_time"}
    assert set(json.loads((folder / "_entity_catalog.json").read_text())["feature_groups"]) == groups
    return groups


def _consolidate_with(project: Path, way: str) -> str:
    """Build the entity again as ``way`` does; returns the output of a command."""
    if way == "dag_runner":
        _dag_runner(project).run(continue_on_error=True)
    elif way == "prefect":
        from seeknal.workflow.prefect_integration import PrefectNodeResult, _run_consolidation

        results = [PrefectNodeResult("feature_group.own", "success")]
        _run_consolidation(_dag_runner(project), results, MagicMock())
    else:
        return " ".join(invoke(*way.split()).output.split())
    return ""


WAYS = ["run", "run --parallel", "run --nodes feature_group.own", "dag_runner", "prefect",
        "consolidate"]


@pytest.mark.parametrize("way", WAYS)
def test_the_entity_leaves_out_a_group_that_reads_a_refused_source(
    two_groups, requests_sent, monkeypatch, way
):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    _write_group(two_groups, "own", "orders", "SUM(amount) + 1")

    _consolidate_with(two_groups, way)

    assert _entity_groups(two_groups) == {"own"}
    assert requests_sent == []


@pytest.mark.parametrize("way", WAYS)
def test_the_entity_keeps_a_group_on_a_catalog_of_your_own(two_groups, monkeypatch, way):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    monkeypatch.setenv("SEEKNAL_OWN_ICEBERG_CATALOGS", CATALOG)
    _write_group(two_groups, "own", "orders", "SUM(amount) + 1")

    _consolidate_with(two_groups, way)

    assert _entity_groups(two_groups) == {"own", "at"}


def test_consolidate_names_the_group_it_leaves_out(two_groups, monkeypatch):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)

    result = invoke("consolidate")

    output = " ".join(result.output.split())
    assert result.exit_code == 1, result.output
    assert "feature_group.at does not use its stored copy" in output
    assert "--own-iceberg-catalog" in output
    assert "customer: 1 FGs" in output


def test_consolidate_with_only_refused_groups_does_not_suggest_a_run(two_groups, monkeypatch):
    monkeypatch.setenv("ATLAS_API_URL", ATLAS)
    (two_groups / "seeknal" / "feature_groups" / "own.yml").unlink()

    result = invoke("consolidate")

    assert result.exit_code == 1, result.output
    assert "feature_group.at does not use its stored copy" in " ".join(result.output.split())
    assert "Run 'seeknal run' first" not in result.output
