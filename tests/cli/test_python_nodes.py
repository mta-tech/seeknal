"""`seeknal parse` and `seeknal run` with Python steps in seeknal/pipelines/."""

import subprocess
import sys

import pandas as pd
import pytest
from typer.testing import CliRunner

from seeknal.cli.main import app
from seeknal.workflow.executors import python_executor


def invoke(*args):
    return CliRunner().invoke(app, list(args))


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "seeknal_project.yml").write_text("name: shop\nversion: 1.0.0\n")
    for folder in ("data", "seeknal/sources", "seeknal/pipelines"):
        (tmp_path / folder).mkdir(parents=True)
    (tmp_path / "data" / "orders.csv").write_text("customer_id,amount\nC1,10\nC1,5\nC2,-1\n")
    (tmp_path / "seeknal" / "sources" / "orders.yml").write_text(
        "kind: source\nname: orders\nsource: csv\ntable: data/orders.csv\n"
    )

    # Run each Python step with this interpreter instead of `uv run`, so the
    # tests need no network and still execute the step's code.
    real_run = subprocess.run

    def run_with_this_python(cmd, **kwargs):
        assert cmd[:2] == ["uv", "run"]
        return real_run([sys.executable, *cmd[2:]], **kwargs)

    monkeypatch.setattr(python_executor.subprocess, "run", run_with_this_python)
    return tmp_path


def write_step(project, body, header="from seeknal.pipeline import transform\n"):
    (project / "seeknal" / "pipelines" / "positive.py").write_text(
        f"{header}\n"
        '@transform(name="positive", inputs=["source.orders"])\n'
        "def positive(ctx):\n"
        f"{body}"
    )


KEEP_POSITIVE = '    df = ctx.ref("source.orders")\n    return df[df["amount"] > 0]\n'


def result_rows(project):
    return len(pd.read_parquet(project / "target" / "intermediate" / "transform_positive.parquet"))


def test_a_python_step_can_import_a_package_from_the_project_root(project):
    (project / "shop_helpers").mkdir()
    (project / "shop_helpers" / "__init__.py").write_text("MIN_AMOUNT = 6\n")
    write_step(
        project,
        '    df = ctx.ref("source.orders")\n    return df[df["amount"] > MIN_AMOUNT]\n',
        header="from seeknal.pipeline import transform\nfrom shop_helpers import MIN_AMOUNT\n",
    )

    parsed = invoke("parse")
    assert parsed.exit_code == 0, parsed.output
    assert "Import error" not in parsed.output

    result = invoke("run")
    assert result.exit_code == 0, result.output
    assert result_rows(project) == 1


def test_a_python_file_that_cannot_be_imported_stops_parse_and_run(project):
    write_step(project, KEEP_POSITIVE, header="import no_such_module_for_seeknal\n")

    for command in ("parse", "run"):
        result = invoke(command)
        assert result.exit_code != 0, result.output
        assert "positive.py" in result.output
        assert "no_such_module_for_seeknal" in result.output


def test_a_python_step_that_returns_nothing_fails(project):
    write_step(project, "    return None\n")

    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert "returned no data" in result.output


def test_a_python_step_that_returns_nothing_does_not_reuse_an_old_result(project):
    write_step(project, KEEP_POSITIVE)
    assert invoke("run").exit_code == 0

    write_step(project, '    ctx.ref("source.orders")\n    return None\n')
    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert "returned no data" in result.output


def test_editing_a_python_step_reruns_it(project):
    write_step(project, KEEP_POSITIVE)
    assert invoke("run").exit_code == 0
    assert result_rows(project) == 2

    write_step(project, '    df = ctx.ref("source.orders")\n    return df[df["amount"] > 6]\n')
    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert "No changes detected" not in result.output
    assert result_rows(project) == 1


def test_editing_a_helper_in_the_same_file_reruns_the_step(project):
    write_step(project, KEEP_POSITIVE, header="from seeknal.pipeline import transform\nLIMIT = 0\n")
    assert invoke("run").exit_code == 0

    write_step(project, KEEP_POSITIVE, header="from seeknal.pipeline import transform\nLIMIT = 6\n")
    result = invoke("run")

    assert "No changes detected" not in result.output


def test_a_comment_edit_does_not_rerun_a_python_step(project):
    write_step(project, KEEP_POSITIVE)
    assert invoke("run").exit_code == 0

    write_step(project, "    # keep only paid orders\n" + KEEP_POSITIVE)
    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert "No changes detected" in result.output


def test_a_dependency_change_reruns_a_python_step(project):
    header = (
        '# /// script\n# dependencies = [\n#     "pandas{pin}",\n# ]\n# ///\n'
        "from seeknal.pipeline import transform\n"
    )
    write_step(project, KEEP_POSITIVE, header=header.format(pin=""))
    assert invoke("run").exit_code == 0

    write_step(project, KEEP_POSITIVE, header=header.format(pin=">=2"))
    result = invoke("run")

    assert "No changes detected" not in result.output


def test_a_python_step_that_returns_another_kind_of_object_fails(project):
    write_step(project, '    return [1, 2]\n')

    result = invoke("run")

    assert result.exit_code != 0, result.output
    assert "returned a list" in result.output


def test_a_file_saved_with_a_byte_order_mark_is_read(project):
    write_step(project, KEEP_POSITIVE)
    step = project / "seeknal" / "pipelines" / "positive.py"
    step.write_bytes(b"\xef\xbb\xbf" + step.read_bytes())

    result = invoke("run")

    assert result.exit_code == 0, result.output
    assert result_rows(project) == 2


def test_dry_run_can_import_a_package_from_the_project_root(project):
    (project / "shop_helpers").mkdir()
    (project / "shop_helpers" / "__init__.py").write_text("MIN_AMOUNT = 6\n")
    write_step(
        project,
        '    df = ctx.ref("source.orders")\n    return df[df["amount"] > MIN_AMOUNT]\n',
        header="from seeknal.pipeline import transform\nfrom shop_helpers import MIN_AMOUNT\n",
    )
    assert invoke("run").exit_code == 0

    result = invoke("dry-run", "seeknal/pipelines/positive.py")

    assert "shop_helpers" not in result.output, result.output
    assert result.exit_code == 0, result.output


def test_reading_the_project_keeps_packages_from_a_virtualenv_inside_it(project, monkeypatch):
    """uv keeps the project's virtualenv in .venv/; some packages there cannot be imported twice."""
    from seeknal.workflow.dag import DAGBuilder

    site_packages = project / ".venv" / "lib" / "site-packages"
    (site_packages / "vendor_pkg_for_seeknal").mkdir(parents=True)
    (site_packages / "vendor_pkg_for_seeknal" / "__init__.py").write_text("VALUE = 1\n")
    monkeypatch.syspath_prepend(str(site_packages))
    (project / "shop_helpers").mkdir()
    (project / "shop_helpers" / "__init__.py").write_text("MIN_AMOUNT = 6\n")
    for name in ("first", "second"):
        (project / "seeknal" / "pipelines" / f"{name}.py").write_text(
            "import vendor_pkg_for_seeknal\nimport shop_helpers\n"
            "from seeknal.pipeline import transform\n\n"
            f'@transform(name="{name}", inputs=["source.orders"])\n'
            f"def {name}(ctx):\n    return ctx.ref('source.orders')\n"
        )
    monkeypatch.delitem(sys.modules, "vendor_pkg_for_seeknal", raising=False)
    monkeypatch.delitem(sys.modules, "shop_helpers", raising=False)  # dry-run imports it in-process

    DAGBuilder(project_path=project).build()
    vendor_module = sys.modules["vendor_pkg_for_seeknal"]
    builder = DAGBuilder(project_path=project)
    builder.build()

    assert {"transform.first", "transform.second"} <= set(builder.nodes)
    assert sys.modules["vendor_pkg_for_seeknal"] is vendor_module
    # The project's own package is read again next time, so its edits count
    assert "shop_helpers" not in sys.modules
