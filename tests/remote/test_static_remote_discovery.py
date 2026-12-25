"""Remote Python discovery must describe bundle code without importing it."""

from __future__ import annotations

from pathlib import Path

import pendulum
import pytest

from seeknal.remote.compile import CompileError, compile_run_plan
from seeknal.remote.options import build_compile_context, build_run_options
from seeknal.remote import static_discovery
from seeknal.workflow.dag import DAGBuilder


pendulum.set_local_timezone(pendulum.timezone("UTC"))


def _options() -> dict:
    descriptor = {
        "project": "static-discovery",
        "env": "dev",
        "warehouse": "warehouse",
        "namespace_map": {"raw": "reporting", "out": "published", "public": "public"},
        "connections": [{"name": "pg_sink", "type": "postgres"}],
        "params_allowed": [],
        "runner": {
            "compiler_versions": {
                "2.14.0": "registry.invalid/runner@sha256:" + ("a" * 64),
            }
        },
    }
    return build_run_options(
        compile_context=build_compile_context(descriptor, "2026-11-22", {})
    )


def _project(tmp_path: Path, python: str) -> tuple[Path, Path]:
    root = tmp_path / "project"
    source = root / "seeknal" / "sources" / "raw.yml"
    script = root / "seeknal" / "transforms" / "host_filename.py"
    source.parent.mkdir(parents=True)
    script.parent.mkdir(parents=True)
    source.write_text(
        "kind: source\nname: raw\nsource: iceberg\ntable: raw.input_table\n",
        encoding="utf-8",
    )
    script.write_text(python, encoding="utf-8")
    return root, script


def test_remote_compile_preserves_scope_without_importing_bundle(tmp_path: Path) -> None:
    root, script = _project(
        tmp_path,
        '''from pathlib import Path
from seeknal.pipeline import transform
from seeknal.pipeline.decorators import materialize

Path(__file__).with_suffix(".imported").write_text("imported", encoding="utf-8")

@transform(name="governed_python", inputs=["source.raw"], run_day="literal")
@materialize(type="postgresql", connection="pg_sink", table="catalog.public.pg_out")
@materialize(type="iceberg", table="catalog.out.iceberg_out")
def differently_named_function(ctx):
    Path(__file__).with_suffix(".called").write_text("called", encoding="utf-8")
    return ctx.ref("source.raw")
''',
    )

    bindings: dict[str, dict[str, str]] = {}
    plan = compile_run_plan(root, _options(), python_bindings=bindings)

    assert set(plan) == {"reads", "writes", "connections", "nodes"}
    assert plan["nodes"] == [
        {
            "id": "source.raw",
            "kind": "source",
            "reads": ["warehouse.reporting.input_table"],
            "writes": [],
            "connections": [],
        },
        {
            "id": "transform.governed_python",
            "kind": "transform",
            "reads": [],
            "writes": ["warehouse.published.iceberg_out"],
            "connections": ["pg_sink"],
        },
    ]
    assert plan["connections"] == [{"name": "pg_sink", "actions": ["write"]}]
    assert bindings == {
        "transform.governed_python": {
            "node_id": "transform.governed_python",
            "kind": "transform",
            "script": "seeknal/transforms/host_filename.py",
            "function": "differently_named_function",
            "decorator_name": "governed_python",
            "script_sha256": bindings["transform.governed_python"]["script_sha256"],
        }
    }
    assert len(bindings["transform.governed_python"]["script_sha256"]) == 64
    assert not script.with_suffix(".imported").exists()
    assert not script.with_suffix(".called").exists()


def test_remote_compile_ignores_opaque_decorated_helper_only_module(
    tmp_path: Path,
) -> None:
    root, node_script = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform(name="genuine_node")
def genuine_implementation(ctx):
    return ctx.ref("source.raw")
''',
    )
    helper = node_script.with_name("application_helpers.py")
    marker = helper.with_suffix(".imported")
    helper.write_text(
        '''from functools import lru_cache
from pathlib import Path

Path(__file__).with_suffix(".imported").write_text("imported", encoding="utf-8")

def trace(fn):
    return fn

@lru_cache(maxsize=8)
def cached(value):
    return value

@trace
def traced(value):
    return value
''',
        encoding="utf-8",
    )

    bindings: dict[str, dict[str, str]] = {}
    plan = compile_run_plan(root, _options(), python_bindings=bindings)

    assert [node["id"] for node in plan["nodes"]] == [
        "source.raw",
        "transform.genuine_node",
    ]
    assert set(bindings) == {"transform.genuine_node"}
    assert bindings["transform.genuine_node"]["function"] == "genuine_implementation"
    assert not marker.exists()


def test_declaration_module_keeps_opaque_helpers_fail_closed(tmp_path: Path) -> None:
    root, script = _project(
        tmp_path,
        '''from functools import lru_cache
from pathlib import Path
from seeknal.pipeline import transform

Path(__file__).with_suffix(".imported").write_text("imported", encoding="utf-8")

@lru_cache(maxsize=8)
def helper(value):
    return value

@transform(name="genuine_node")
def genuine_node(ctx):
    return ctx.ref("source.raw")
''',
    )

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"
    assert "unsupported_decorator" in error.value.detail
    assert not script.with_suffix(".imported").exists()


@pytest.mark.parametrize(
    "shadow",
    [
        'def implementation(ctx): return "shadow"',
        "implementation = object()",
    ],
)
def test_remote_compile_rejects_node_function_shadowed_later(
    tmp_path: Path, shadow: str
) -> None:
    root, _script = _project(
        tmp_path,
        f'''from seeknal.pipeline import transform

@transform(name="x")
def implementation(ctx):
    return ctx.ref("source.raw")

{shadow}
''',
    )

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"


@pytest.mark.parametrize(
    "decorator",
    [
        '@transform(name=choose_name())',
        '@transform(name="safe", inputs=choose_inputs())',
        pytest.param(
            '@transform(name="safe", materialization={"type":"iceberg","table":choose_table()})',
            id="dynamic-materialization",
        ),
    ],
)
def test_remote_compile_rejects_dynamic_decorator_metadata_without_execution(
    tmp_path: Path, decorator: str
) -> None:
    root, script = _project(
        tmp_path,
        f'''from pathlib import Path
from seeknal.pipeline import transform
Path(__file__).with_suffix(".imported").write_text("imported", encoding="utf-8")
def choose_name(): return "dynamic"
def choose_inputs(): return ["source.raw"]
def choose_table(): return "catalog.out.dynamic"
{decorator}
def implementation(ctx):
    return ctx.ref("source.raw")
''',
    )

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"
    assert "dynamic_metadata" in error.value.detail
    assert not script.with_suffix(".imported").exists()


def test_remote_compile_rejects_duplicate_logical_declarations(tmp_path: Path) -> None:
    root, first = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform(name="duplicate")
def first_function(ctx): return None
''',
    )
    second = first.with_name("other_file.py")
    second.write_text(
        '''from seeknal.pipeline import transform
@transform(name="duplicate")
def second_function(ctx): return None
''',
        encoding="utf-8",
    )

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"
    assert "Duplicate node 'transform.duplicate'" in error.value.detail


def test_remote_compile_does_not_evaluate_path_reads_in_decorators(tmp_path: Path) -> None:
    root, script = _project(
        tmp_path,
        '''from pathlib import Path
from seeknal.pipeline import transform
@transform(name=Path(__file__).with_suffix(".decorator").write_text("executed"))
def implementation(ctx): return None
''',
    )

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"
    assert "dynamic_metadata" in error.value.detail
    assert not script.with_suffix(".decorator").exists()


def test_failed_remote_compile_clears_python_binding_output(tmp_path: Path) -> None:
    root, _script = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform(name=choose_name())
def implementation(ctx): return None
''',
    )
    bindings = {"stale.binding": {"node_id": "stale.binding"}}

    with pytest.raises(CompileError):
        compile_run_plan(root, _options(), python_bindings=bindings)

    assert bindings == {}


def test_remote_compile_tracks_the_declared_context_parameter(tmp_path: Path) -> None:
    root, _script = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform(name="decorator_name_differs")
def actual_function_name(context):
    return context.ref("source.not_declared")
''',
    )

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"
    assert "source.not_declared" in error.value.detail


def test_remote_compile_refuses_symlinked_external_python_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, script = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform(name="placeholder")
def placeholder(ctx): return None
''',
    )
    external = tmp_path / "external.py"
    external.write_text(
        '''from pathlib import Path
from seeknal.pipeline import transform
Path(__file__).with_suffix(".read").write_text("followed", encoding="utf-8")
@transform(name="outside")
def outside(ctx): return None
''',
        encoding="utf-8",
    )
    script.unlink()
    script.symlink_to(external)
    real_open = static_discovery.os.open
    source_open_flags: list[int] = []

    def checked_open(path, flags, *args, **kwargs):
        if path == script.name and kwargs.get("dir_fd") is not None:
            source_open_flags.append(flags)
            assert flags & static_discovery.os.O_NOFOLLOW
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(static_discovery.os, "open", checked_open)

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"
    assert len(source_open_flags) == 1
    assert not external.with_suffix(".read").exists()


def test_remote_compile_does_not_require_runtime_imports(tmp_path: Path) -> None:
    root, _script = _project(
        tmp_path,
        '''import dependency_only_available_in_the_prepared_worker
from seeknal.pipeline import transform
@transform(name="locked_dependency")
def worker_function(ctx): return ctx.ref("source.raw")
''',
    )

    plan = compile_run_plan(root, _options())

    assert [node["id"] for node in plan["nodes"]] == [
        "source.raw",
        "transform.locked_dependency",
    ]


def test_remote_compile_ignores_stdlib_decorated_helpers_without_execution(
    tmp_path: Path,
) -> None:
    root, script = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform(name="real_node")
def actual_function(ctx): return ctx.ref("source.raw")
''',
    )
    helper = script.with_name("helpers.py")
    helper.write_text(
        '''from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
Path(__file__).with_suffix(".imported").write_text("imported", encoding="utf-8")

@dataclass
class HelperRecord:
    value: str

@contextmanager
def helper_context():
    yield HelperRecord("safe")
''',
        encoding="utf-8",
    )

    bindings: dict[str, dict[str, str]] = {}
    plan = compile_run_plan(root, _options(), python_bindings=bindings)

    assert [node["id"] for node in plan["nodes"]] == [
        "source.raw",
        "transform.real_node",
    ]
    assert bindings["transform.real_node"]["function"] == "actual_function"
    assert bindings["transform.real_node"]["script"].endswith("host_filename.py")
    assert not helper.with_suffix(".imported").exists()


@pytest.mark.parametrize(
    "source",
    [
        '''from ..pipeline import transform
@transform(name="relative")
def implementation(ctx): return None
''',
        '''from dataclasses import dataclass
from seeknal.pipeline import transform
@dataclass
@transform(name="wrapped")
def implementation(ctx): return None
''',
        '''from contextlib import contextmanager
from seeknal.pipeline import transform
@transform(name="wrapped")
@contextmanager
def implementation(ctx): return None
''',
    ],
)
def test_remote_compile_rejects_unresolved_or_wrapped_pipeline_declarations(
    tmp_path: Path, source: str
) -> None:
    root, _script = _project(tmp_path, source)

    with pytest.raises(CompileError) as error:
        compile_run_plan(root, _options())

    assert error.value.code == "compile_failed"


def test_local_dag_discovery_retains_importing_behavior(tmp_path: Path) -> None:
    root, script = _project(
        tmp_path,
        '''from pathlib import Path
from seeknal.pipeline import transform
Path(__file__).with_suffix(".imported").write_text("imported", encoding="utf-8")
@transform(name="local_node")
def local_function(ctx): return None
''',
    )

    dag = DAGBuilder(project_path=root, run_id="local-test", profile_path=None)
    dag.build()

    assert "transform.local_node" in dag.nodes
    assert script.with_suffix(".imported").read_text(encoding="utf-8") == "imported"


def test_shared_parser_retains_exact_worker_binding(tmp_path: Path) -> None:
    declaration_ast = pytest.importorskip("seeknal.pipeline.declaration_ast")
    root, script = _project(
        tmp_path,
        '''from seeknal.pipeline import transform
@transform("positional_name")
def unrelated_function_name(ctx): return ctx.ref("source.raw")
''',
    )

    declaration = declaration_ast.declaration_for_binding(
        script.read_bytes(),
        node_id="transform.positional_name",
        function_name="unrelated_function_name",
        path=script.relative_to(root).as_posix(),
    )

    assert declaration.node_id == "transform.positional_name"
    assert declaration.kind == "transform"
    assert declaration.function_name == "unrelated_function_name"
    assert declaration.dependencies == ("source.raw",)
    bindings: dict[str, dict[str, str]] = {}
    compile_run_plan(root, _options(), python_bindings=bindings)
    assert bindings["transform.positional_name"] == {
        "node_id": "transform.positional_name",
        "kind": "transform",
        "script": "seeknal/transforms/host_filename.py",
        "function": "unrelated_function_name",
        "decorator_name": "positional_name",
        "script_sha256": bindings["transform.positional_name"]["script_sha256"],
    }
