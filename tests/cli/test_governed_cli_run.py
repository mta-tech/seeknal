"""Governed runs through the CLI step loops, not only through DAGRunner.run.

`seeknal run` without `--parallel`, `seeknal env apply` without `--parallel`
and `seeknal env promote --rematerialize` call the executors themselves. In a
governed run they must stop when a step start is refused, use the run plan
of the project and flush lineage events when the command ends.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.runtime import catalog_io as catalog_io_module
from seeknal.runtime.catalog_io import set_catalog_io
from seeknal.runtime.controller_client import RunRevoked


def invoke(*args):
    return CliRunner().invoke(app, list(args))


class FakeCatalogIO:
    """Refuses the first step start by default, as a revoked run would."""

    def __init__(self):
        self.ctx = SimpleNamespace(plan=None)
        self.project = None
        self.started: list[str] = []
        self.refuse = lambda started: len(started) == 1
        self.lineage_emitter = MagicMock()
        self.lineage_emitter.stats.return_value = {"buffered": 0}

    def node_start(self, name):
        self.started.append(name)
        if self.refuse(self.started):
            raise RunRevoked("run revoked")

    def __getattr__(self, name):  # lineage helpers and the like
        return MagicMock()


@pytest.fixture
def governed(monkeypatch):
    fake = FakeCatalogIO()
    planned = []
    monkeypatch.setattr(
        catalog_io_module, "build_run_plan", lambda path, env=None: planned.append(path) or "plan"
    )
    set_catalog_io(fake)
    yield fake, planned
    set_catalog_io(None)


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/transforms"):
        (tmp_path / folder).mkdir(parents=True)
    # Two independent sources, so `--continue-on-error` would go on to the other one.
    for name in ("orders", "refunds"):
        (tmp_path / "data" / f"{name}.csv").write_text("customer_id,amount\nC1,10\n")
        (tmp_path / "seeknal" / "sources" / f"{name}.yml").write_text(
            f"kind: source\nname: {name}\nsource: csv\ntable: data/{name}.csv\n"
        )
    return tmp_path


def test_run_stops_at_a_refused_step_despite_continue_on_error_and_retry(project, governed):
    fake, planned = governed

    result = invoke("run", "--continue-on-error", "--retry", "2")

    assert result.exit_code != 0, result.output
    assert len(fake.started) == 1, fake.started
    assert "revoked or unauthorized" in result.output
    assert planned and planned[0] == project
    fake.lineage_emitter.flush.assert_called()


def test_run_stops_at_a_refused_step_with_retry_and_no_continue_on_error(project, governed):
    fake, planned = governed

    result = invoke("run", "--retry", "2")

    assert result.exit_code != 0, result.output
    assert len(fake.started) == 1, fake.started
    assert "Retry 1/2" not in result.output
    assert "revoked or unauthorized" in result.output
    assert planned and planned[0] == project
    fake.lineage_emitter.flush.assert_called()


def test_parallel_run_stops_at_a_refused_step(project, governed):
    fake, _ = governed

    result = invoke("run", "--parallel", "--continue-on-error")

    assert result.exit_code != 0, result.output
    assert "revoked or unauthorized" in result.output
    fake.lineage_emitter.flush.assert_called()


@pytest.mark.parametrize("flags", [[], ["--parallel"]])
def test_env_apply_stops_at_a_refused_step(project, governed, flags):
    fake, planned = governed
    set_catalog_io(None)
    assert invoke("env", "plan", "dev").exit_code == 0
    set_catalog_io(fake)

    result = invoke("env", "apply", "dev", "--continue-on-error", *flags)

    assert result.exit_code != 0, result.output
    state = project / "target" / "environments" / "dev" / "run_state.json"
    assert '"applied": true' not in (state.read_text() if state.exists() else "")
    if not flags:  # `--parallel` starts the other source of the same layer too
        assert len(fake.started) == 1, (fake.started, result.output)
    assert "revoked or unauthorized" in result.output
    assert planned
    fake.lineage_emitter.flush.assert_called()


def test_run_stops_when_a_retry_is_refused(project, governed):
    """A step fails on its own, then its retry is refused: nothing else runs."""
    fake, _ = governed
    transforms = project / "seeknal" / "transforms"
    (transforms / "broken.yml").write_text(  # fails its audit after it has started
        "kind: transform\nname: broken\ninputs:\n  - ref: source.orders\n"
        "transform: SELECT * FROM source.orders\n"
        "audits:\n  - type: row_count\n    min: 5\n    severity: error\n"
    )
    for name in ("totals", "summary"):  # steps that would run after it
        (transforms / f"{name}.yml").write_text(
            f"kind: transform\nname: {name}\ninputs:\n  - ref: source.refunds\n"
            "transform: SELECT * FROM source.refunds\n"
        )
    fake.refuse = lambda started: started.count(started[-1]) > 1  # refuse a second start

    result = invoke("run", "--continue-on-error", "--retry", "2")

    assert result.exit_code != 0, result.output
    assert fake.started[-2:] == ["transform.broken"] * 2, fake.started
    assert "revoked or unauthorized" in result.output


def test_run_keeps_the_project_name_from_the_environment(project, governed):
    fake, _ = governed
    fake.project = "atlas-shop"

    invoke("run")

    assert fake.project == "atlas-shop"
