"""Tests for hermetic remote compiler and run options."""

# Hermetic test environment: set UTC timezone before importing seeknal so pendulum does not inspect /etc/localtime
import pendulum
pendulum.set_local_timezone(pendulum.timezone("UTC"))

import os
import time
from pathlib import Path
import pytest

from seeknal.remote._contracts.canonical import canonical_sha256
from seeknal.remote._contracts.plan import plan_sha256, validate_plan
from seeknal.remote._contracts.run_options import run_options_sha256, validate_run_options
from seeknal.remote.compile import CompileError, HermeticParameterResolver, compile_run_plan
from seeknal.remote.options import build_compile_context, build_run_options
from seeknal.workflow.dag import DAGBuilder
from seeknal.workflow.materialization.profile_loader import ProfileLoader


def _create_synthetic_project(root: Path, file_order: str = "normal", mtime_offset: int = 0) -> None:
    seeknal_dir = root / "seeknal"
    sources_dir = seeknal_dir / "sources"
    transforms_dir = seeknal_dir / "transforms"
    sources_dir.mkdir(parents=True, exist_ok=True)
    transforms_dir.mkdir(parents=True, exist_ok=True)

    files = [
        (
            sources_dir / "raw_iceberg.yml",
            """
kind: source
name: raw_iceberg
source: iceberg
table: analytics.raw_iceberg
""",
        ),
        (
            sources_dir / "raw_pg.yml",
            """
kind: source
name: raw_pg
source: postgresql
connection: pg_db
table: public.raw_pg
""",
        ),
        (
            transforms_dir / "transform_iceberg.yml",
            """
kind: transform
name: transform_iceberg
tags:
  - etl
  - daily
inputs:
  - ref: source.raw_iceberg
materializations:
  - type: iceberg
    table: cat.analytics.transformed_iceberg
""",
        ),
        (
            transforms_dir / "py_node.py",
            """
from seeknal.pipeline import transform

@transform(
    name="py_node",
    tags=["etl"],
    inputs=["transform.transform_iceberg"],
    materialization={"enabled": True, "type": "postgresql", "connection": "pg_db", "table": "my_cat.public.py_node_out"},
)
def py_node(ctx):
    return ctx.ref("transform.transform_iceberg")
""",
        ),
    ]

    if file_order == "reverse":
        files = list(reversed(files))

    for p, content in files:
        p.write_text(content.strip() + "\n", encoding="utf-8")
        if mtime_offset:
            t = time.time() + mtime_offset
            os.utime(p, (t, t))


def _sample_env_descriptor() -> dict:
    return {
        "project": "test-proj",
        "env": "prod",
        "warehouse": "my_wh",
        "namespace_map": {
            "analytics": "mapped_analytics",
            "public": "mapped_public",
        },
        "connections": [
            {"name": "pg_db", "type": "postgres"},
        ],
        "params_allowed": [
            "region",
            "tier",
        ],
        "runner": {
            "compiler_versions": {
                "2.14.0": "docker.io/repo/seeknal-runner@sha256:" + "a" * 64,
            },
        },
    }


def test_compiler_determinism(tmp_path: Path):
    proj1 = tmp_path / "proj1"
    proj2 = tmp_path / "proj2"

    _create_synthetic_project(proj1, file_order="normal")
    _create_synthetic_project(proj2, file_order="reverse", mtime_offset=5000)

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {"region": "EU"})
    ro = build_run_options(compile_context=cc)

    plan1 = compile_run_plan(proj1, ro)
    plan2 = compile_run_plan(proj2, ro)

    digest1 = plan_sha256(plan1)
    digest2 = plan_sha256(plan2)
    assert digest1 == digest2

    # Repeat call on same project
    plan1_again = compile_run_plan(proj1, ro)
    assert plan_sha256(plan1_again) == digest1

    # Determinism across cwd changes
    old_cwd = os.getcwd()
    try:
        os.chdir(proj1)
        plan_cwd = compile_run_plan(Path("."), ro)
        assert plan_sha256(plan_cwd) == digest1
    finally:
        os.chdir(old_cwd)

    # Verify code point ordering
    node_ids = [n["id"] for n in plan1["nodes"]]
    assert node_ids == sorted(node_ids)

    for n in plan1["nodes"]:
        assert n["reads"] == sorted(n["reads"])
        assert n["writes"] == sorted(n["writes"])
        assert n["connections"] == sorted(n["connections"])

    top_read_tables = [r["table"] for r in plan1["reads"]]
    assert top_read_tables == sorted(top_read_tables)

    top_write_tables = [w["table"] for w in plan1["writes"]]
    assert top_write_tables == sorted(top_write_tables)

    top_conn_names = [c["name"] for c in plan1["connections"]]
    assert top_conn_names == sorted(top_conn_names)


def test_table_qualification(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    # ns.table -> warehouse.mapped_ns.table
    assert plan["reads"][0]["table"] == "my_wh.mapped_analytics.raw_iceberg"
    # cat.ns.table -> warehouse.mapped_ns.table (catalog replaced)
    assert plan["writes"][0]["table"] == "my_wh.mapped_analytics.transformed_iceberg"

    # Unmapped namespace raises namespace_not_mapped
    unmapped_file = proj / "seeknal" / "sources" / "raw_iceberg.yml"
    unmapped_file.write_text("""
kind: source
name: raw_iceberg
source: iceberg
table: unmapped_ns.raw_iceberg
""", encoding="utf-8")

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "namespace_not_mapped"

    # Invalid table format
    invalid_file = proj / "seeknal" / "sources" / "raw_iceberg.yml"
    invalid_file.write_text("""
kind: source
name: raw_iceberg
source: iceberg
table: invalid_table_no_ns
""", encoding="utf-8")

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "table_invalid"


def test_forbidden_parameters(tmp_path: Path):
    proj = tmp_path / "proj"
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {"region": "EU"})
    ro = build_run_options(compile_context=cc)

    forbidden_cases = [
        "{{ run_id }}",
        "{{ env:SOME_VAR }}",
        "{{ workspace_path }}",
        "{{ now }}",
        "{{ env_var('SECRET') }}",
    ]

    for expr in forbidden_cases:
        _create_synthetic_project(proj)
        (proj / "seeknal" / "transforms" / "bad.yml").write_text(f"""
kind: transform
name: bad_transform
transform: SELECT 1 as id, '{expr}' as flag
""", encoding="utf-8")

        with pytest.raises(CompileError) as exc_info:
            compile_run_plan(proj, ro)
        assert exc_info.value.code == "forbidden_param"
        assert exc_info.value.node_id == "transform.bad_transform"
        (proj / "seeknal" / "transforms" / "bad.yml").unlink()


def test_run_date_and_user_params(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # Param with date and user parameter
    (proj / "seeknal" / "transforms" / "param_node.yml").write_text("""
kind: transform
name: param_node
transform: SELECT '{{ run_date }}' as d, '{{ region }}' as r, '{{ today }}' as t, '{{ today(-1) }}' as yesterday
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {"region": "EU"})
    ro = build_run_options(compile_context=cc)
    plan = compile_run_plan(proj, ro)
    assert any(n["id"] == "transform.param_node" for n in plan["nodes"])

    # Unknown parameter raises param_unknown
    (proj / "seeknal" / "transforms" / "param_node.yml").write_text("""
kind: transform
name: param_node
transform: SELECT '{{ unknown_param }}'
""", encoding="utf-8")
    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "param_unknown"

    # run_date required when run_date is None
    (proj / "seeknal" / "transforms" / "param_node.yml").write_text("""
kind: transform
name: param_node
transform: SELECT '{{ today }}'
""", encoding="utf-8")
    cc_no_date = build_compile_context(desc, None, {})
    ro_no_date = build_run_options(compile_context=cc_no_date)
    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro_no_date)
    assert exc_info.value.code == "run_date_required"


def test_remote_discovery_defers_missing_python_import_to_worker(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # Remote compilation must not import the bundle to discover declarations.
    (proj / "seeknal" / "transforms" / "py_node.py").write_text("""
import non_existent_seeknal_module_12345
from seeknal.pipeline import transform

@transform(name="py_node")
def py_node(ctx):
    return None
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    assert any(node["id"] == "transform.py_node" for node in plan["nodes"])


def test_unsupported_inputs(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    # CSV source unsupported
    (proj / "seeknal" / "sources" / "raw_csv.yml").write_text("""
kind: source
name: raw_csv
source: csv
table: data/users.csv
""", encoding="utf-8")

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "source_type_unsupported_remote"
    assert exc_info.value.node_id == "source.raw_csv"

    (proj / "seeknal" / "sources" / "raw_csv.yml").unlink()

    # Postgres materialization without connection
    (proj / "seeknal" / "transforms" / "no_conn_pg.yml").write_text("""
kind: transform
name: no_conn_pg
materializations:
  - type: postgresql
    table: public.out
""", encoding="utf-8")

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "connection_required"
    assert exc_info.value.node_id == "transform.no_conn_pg"


def test_connections_union_and_actions(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    # In synthetic project:
    # raw_pg uses pg_db with source (read)
    # py_node uses pg_db with materialization postgresql (write)
    plan = compile_run_plan(proj, ro)
    assert len(plan["connections"]) == 1
    conn = plan["connections"][0]
    assert conn["name"] == "pg_db"
    assert conn["actions"] == ["read", "write"]


def test_selection_requires_incremental(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})

    # Selection with full=True in build_run_options raises selection_requires_incremental
    for kwargs in [
        {"nodes": ["source.raw_iceberg"]},
        {"types": ["source"]},
        {"tags": ["daily"]},
        {"exclude_tags": ["daily"]},
    ]:
        with pytest.raises(CompileError) as exc_info:
            build_run_options(compile_context=cc, full=True, **kwargs)
        assert exc_info.value.code == "selection_requires_incremental"

    # Selection with full=True in compile_run_plan raises selection_requires_incremental
    raw_ro = {
        "schema": "seeknal.run_options/v1",
        "selection": {"nodes": ["source.raw_iceberg"], "types": [], "tags": [], "exclude_tags": []},
        "full": True,
        "start": None,
        "end": None,
        "backfill": False,
        "restate": False,
        "continue_on_error": False,
        "retry": 0,
        "parallel": False,
        "max_workers": 1,
        "compile_context": cc,
    }
    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, raw_ro)
    assert exc_info.value.code == "selection_requires_incremental"


def test_disabled_materialization_target(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # Add a transform with disabled materializations:
    # 1. Disabled iceberg with unmapped namespace (must NOT fail namespace mapping)
    # 2. Disabled postgres with an ungranted connection (must NOT grant write)
    (proj / "seeknal" / "transforms" / "disabled_targets.yml").write_text("""
kind: transform
name: disabled_targets
inputs:
  - ref: source.raw_iceberg
materializations:
  - type: iceberg
    table: unmapped_ns.ignored_table
    enabled: false
  - type: postgresql
    connection: ungranted_pg
    enabled: false
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    node = next(n for n in plan["nodes"] if n["id"] == "transform.disabled_targets")
    assert node["writes"] == []
    assert node["connections"] == []
    assert not any(c["name"] == "ungranted_pg" for c in plan["connections"])


def test_dangling_dependencies(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    (proj / "seeknal" / "transforms" / "dangling.yml").write_text("""
kind: transform
name: dangling_transform
inputs:
  - ref: source.does_not_exist
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "compile_failed"
    assert "does not exist" in exc_info.value.detail


def test_cycles_detected(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # Introduce a cycle: transform_iceberg -> cycle_b -> transform_iceberg
    (proj / "seeknal" / "transforms" / "cycle_b.yml").write_text("""
kind: transform
name: cycle_b
inputs:
  - ref: transform.transform_iceberg
""", encoding="utf-8")

    (proj / "seeknal" / "transforms" / "transform_iceberg.yml").write_text("""
kind: transform
name: transform_iceberg
inputs:
  - ref: transform.cycle_b
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "compile_failed"
    assert "Cycle detected" in exc_info.value.detail


def test_common_config_resolution(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    common_dir = proj / "seeknal" / "common"
    common_dir.mkdir(parents=True, exist_ok=True)
    (common_dir / "rules.yml").write_text("""
rules:
  - id: active
    value: "status = 'active'"
""", encoding="utf-8")

    (proj / "seeknal" / "transforms" / "common_cfg_node.yml").write_text("""
kind: transform
name: common_cfg_node
transform: "SELECT * FROM users WHERE {{ rules.active }}"
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    assert any(n["id"] == "transform.common_cfg_node" for n in plan["nodes"])


def test_start_end_date_mapping(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    (proj / "seeknal" / "transforms" / "intervals.yml").write_text("""
kind: transform
name: intervals
transform: "SELECT '{{ date }}' as d, '{{ start_date }}' as s, '{{ end_date }}' as e"
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(start="2025-01-01", end="2025-01-31", compile_context=cc)

    plan = compile_run_plan(proj, ro)
    assert any(n["id"] == "transform.intervals" for n in plan["nodes"])

    # start_date used but start is null -> start_end_required
    ro_no_start = build_run_options(compile_context=cc)
    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro_no_start)
    assert exc_info.value.code == "start_end_required"


def test_contract_checks(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    # Plan validates with contracts and plan_sha256 equals canonical_sha256
    plan = compile_run_plan(proj, ro)
    validate_plan(plan)
    assert plan_sha256(plan) == canonical_sha256(plan)

    # build_run_options output validates and run_options_sha256 is stable
    validate_run_options(ro)
    ro_digest = run_options_sha256(ro)
    ro2 = build_run_options(compile_context=cc)
    assert run_options_sha256(ro2) == ro_digest

    # full=False raises CompileError("full_required_in_m0")
    with pytest.raises(CompileError) as exc_info:
        build_run_options(full=False, compile_context=cc)
    assert exc_info.value.code == "full_required_in_m0"


def test_profiles_never_read(tmp_path: Path, monkeypatch):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # Put a profiles.yml in project
    (proj / "profiles.yml").write_text("""
default:
  target: dev
  outputs:
    dev:
      type: postgresql
      connection: dummy
""", encoding="utf-8")

    # Monkeypatch ProfileLoader.__init__ to ensure it is never called
    def fail_on_init(*args, **kwargs):
        raise AssertionError("ProfileLoader was called during compile!")

    monkeypatch.setattr(ProfileLoader, "__init__", fail_on_init)

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    assert plan is not None


def test_resolver_attribute_parity():
    from seeknal.workflow.parameters.resolver import ParameterResolver
    from seeknal.remote.compile import HermeticParameterResolver

    orig = ParameterResolver(run_id="remote-compile", cli_overrides={})
    hermetic = HermeticParameterResolver(run_date="2025-01-15", params={})

    for attr in vars(orig):
        assert hasattr(hermetic, attr), f"HermeticParameterResolver missing attribute {attr}"


def test_determinism_reversed_glob_and_golden_sha256(tmp_path: Path, monkeypatch):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {"region": "EU"})
    ro = build_run_options(compile_context=cc)

    orig_glob = Path.glob

    def reversed_glob(self, pattern):
        return reversed(list(orig_glob(self, pattern)))

    monkeypatch.setattr(Path, "glob", reversed_glob)

    plan = compile_run_plan(proj, ro)
    digest = plan_sha256(plan)
    assert digest == "1cae76c3b37dacfd20a92dddbdbe88f94f0c0bb08509209e8f4d8fb6fd46a2f0"


def test_run_date_values_with_time_functions_patched(tmp_path: Path, monkeypatch):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    (proj / "seeknal" / "transforms" / "param_node.yml").write_text("""
kind: transform
name: param_node
transform: "SELECT '{{ run_date }}' as d, '{{ today }}' as t, '{{ today(-1) }}' as y, '{{ month_start }}' as m"
""", encoding="utf-8")

    import seeknal.workflow.parameters.resolver as r_mod
    import seeknal.workflow.parameters.functions as f_mod
    import uuid as uuid_mod
    from seeknal.remote.compile import HermeticParameterResolver

    class NoNowDateTime(r_mod.datetime):
        @classmethod
        def now(cls, *args, **kwargs):
            raise AssertionError("Wall-clock datetime.now() called during compile!")

    class NoTodayDate(f_mod.date):
        @classmethod
        def today(cls, *args, **kwargs):
            raise AssertionError("Wall-clock date.today() called during compile!")

    def fail_uuid(*args, **kwargs):
        raise AssertionError("Random uuid4 called during compile!")

    monkeypatch.setattr(r_mod, "datetime", NoNowDateTime)
    monkeypatch.setattr(f_mod, "date", NoTodayDate)
    monkeypatch.setattr(uuid_mod, "uuid4", fail_uuid)

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    assert any(n["id"] == "transform.param_node" for n in plan["nodes"])

    # Assert resolved values using hermetic resolver
    res = HermeticParameterResolver(run_date="2025-01-15", params={})
    assert res._resolve_string("{{ run_date }}") == "2025-01-15"
    assert res._resolve_string("{{ today }}") == "2025-01-15"
    assert res._resolve_string("{{ today(-1) }}") == "2025-01-14"
    assert res._resolve_string("{{ month_start }}") == "2025-01-01"


def test_nested_forbidden_params_and_project_id(tmp_path: Path):
    proj = tmp_path / "proj"
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    # 1. project_id forbidden
    _create_synthetic_project(proj)
    (proj / "seeknal" / "transforms" / "proj_id.yml").write_text("""
kind: transform
name: proj_id
transform: "SELECT '{{ project_id }}'"
""", encoding="utf-8")
    with pytest.raises(CompileError) as exc:
        compile_run_plan(proj, ro)
    assert exc.value.code == "forbidden_param"
    (proj / "seeknal" / "transforms" / "proj_id.yml").unlink()

    # 2. Nested dict with forbidden param
    (proj / "seeknal" / "transforms" / "nested_bad.yml").write_text("""
kind: transform
name: nested_bad
params:
  outer:
    inner: "{{ run_id }}"
""", encoding="utf-8")
    with pytest.raises(CompileError) as exc:
        compile_run_plan(proj, ro)
    assert exc.value.code == "forbidden_param"
    (proj / "seeknal" / "transforms" / "nested_bad.yml").unlink()

    # 3. Dict key with forbidden param
    (proj / "seeknal" / "transforms" / "key_bad.yml").write_text("""
kind: transform
name: key_bad
params:
  "{{ env:MY_KEY }}": "value"
""", encoding="utf-8")
    with pytest.raises(CompileError) as exc:
        compile_run_plan(proj, ro)
    assert exc.value.code == "forbidden_param"


def test_materialization_unsupported_remote(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    (proj / "seeknal" / "transforms" / "unsupported_mat.yml").write_text("""
kind: transform
name: unsupported_mat
materializations:
  - type: snowflake
    table: my_table
""", encoding="utf-8")
    with pytest.raises(CompileError) as exc:
        compile_run_plan(proj, ro)
    assert exc.value.code == "materialization_unsupported_remote"


def test_postgres_source_without_connection(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    (proj / "seeknal" / "sources" / "pg_no_conn.yml").write_text("""
kind: source
name: pg_no_conn
source: postgresql
table: public.no_conn
""", encoding="utf-8")
    with pytest.raises(CompileError) as exc:
        compile_run_plan(proj, ro)
    assert exc.value.code == "connection_required"


def test_ns_t_write(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    (proj / "seeknal" / "transforms" / "ns_t_write.yml").write_text("""
kind: transform
name: ns_t_write
materializations:
  - type: iceberg
    table: analytics.output_table
""", encoding="utf-8")
    plan = compile_run_plan(proj, ro)
    assert any(w["table"] == "my_wh.mapped_analytics.output_table" for w in plan["writes"])


def test_fake_home_profiles_not_read(tmp_path: Path, monkeypatch):
    fake_home = tmp_path / "fake_home"
    seeknal_home = fake_home / ".seeknal"
    seeknal_home.mkdir(parents=True)
    (seeknal_home / "profiles.yml").write_text("""
default:
  target: dev
  outputs:
    dev:
      type: postgresql
      connection: dummy
""", encoding="utf-8")
    monkeypatch.setenv("HOME", str(fake_home))

    def fail_init(*args, **kwargs):
        raise AssertionError("ProfileLoader constructed!")

    monkeypatch.setattr(ProfileLoader, "__init__", fail_init)

    proj = tmp_path / "proj"
    _create_synthetic_project(proj)
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    assert plan is not None


def test_param_reserved():
    desc = _sample_env_descriptor()
    reserved_list = [
        "run_date",
        "run_id",
        "today",
        "start_date",
        "end_date",
        "date",
        "project_id",
        "workspace_path",
        "yesterday",
        "month_start",
        "year_start",
    ]
    for reserved in reserved_list:
        with pytest.raises(CompileError) as exc:
            build_compile_context(desc, "2025-01-15", {reserved: "val"})
        assert exc.value.code == "param_reserved"


def test_empty_generator_selectors():
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    # Empty generators must not raise selection_requires_incremental
    ro = build_run_options(
        nodes=(x for x in ()),
        types=(x for x in ()),
        tags=(x for x in ()),
        exclude_tags=(x for x in ()),
        compile_context=cc,
    )
    assert ro["selection"] == {
        "nodes": [],
        "types": [],
        "tags": [],
        "exclude_tags": [],
    }


def test_single_yaml_materialization_without_enabled_key_grants_output(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # A single YAML materialization without enabled key
    (proj / "seeknal" / "transforms" / "no_enabled_key.yml").write_text("""
kind: transform
name: no_enabled_key
inputs:
  - ref: source.raw_iceberg
materialization:
  table: cat.analytics.no_enabled_out
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)
    node = next(n for n in plan["nodes"] if n["id"] == "transform.no_enabled_key")
    assert node["writes"] == ["my_wh.mapped_analytics.no_enabled_out"]
    assert any(w["table"] == "my_wh.mapped_analytics.no_enabled_out" for w in plan["writes"])


def test_materialization_pinned_against_dag_normalisation(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    (proj / "seeknal" / "transforms" / "pinned_transform.yml").write_text("""
kind: transform
name: pinned_transform
inputs:
  - ref: source.raw_iceberg
materialization:
  table: cat.analytics.pinned_out
""", encoding="utf-8")

    # Build node through real DAGBuilder directly to inspect normalised materializations list
    dag_builder = DAGBuilder(project_path=proj, profile_path=None)
    dag_builder.build()
    node = dag_builder.nodes["transform.pinned_transform"]
    norm_mats = node.yaml_data["materializations"]
    assert len(norm_mats) == 1
    assert norm_mats[0]["table"] == "cat.analytics.pinned_out"
    assert norm_mats[0]["type"] == "iceberg"
    assert "enabled" not in norm_mats[0]

    # Now compile and assert the grant equals the tables in normalised materializations list
    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)
    plan = compile_run_plan(proj, ro)
    plan_node = next(n for n in plan["nodes"] if n["id"] == "transform.pinned_transform")
    assert plan_node["writes"] == ["my_wh.mapped_analytics.pinned_out"]


def test_feature_group_materialization_shapes(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    fg_dir = proj / "seeknal" / "feature_groups"
    fg_dir.mkdir(parents=True, exist_ok=True)

    # 1. Feature group with {offline: true, online: false} without table
    (fg_dir / "user_features.yml").write_text("""
kind: feature_group
name: user_features
inputs:
  - ref: source.raw_iceberg
materialization:
  offline: true
  online: false
""", encoding="utf-8")

    # 2. Feature group with Iceberg offline target
    (fg_dir / "order_features.yml").write_text("""
kind: feature_group
name: order_features
inputs:
  - ref: source.raw_iceberg
materialization:
  enabled: true
  offline: true
  online: false
  table: cat.analytics.order_features_table
""", encoding="utf-8")

    # 3. Plural materializations with offline/online and no table
    (fg_dir / "plural_features.yml").write_text("""
kind: feature_group
name: plural_features
inputs:
  - ref: source.raw_iceberg
materializations:
  - offline: true
    online: true
""", encoding="utf-8")

    # 4. Feature group with a table and no enabled key (must be granted)
    (fg_dir / "fg_no_enabled.yml").write_text("""
kind: feature_group
name: fg_no_enabled
inputs:
  - ref: source.raw_iceberg
materialization:
  offline: true
  table: cat.analytics.fg_no_enabled_table
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    plan = compile_run_plan(proj, ro)

    # user_features: non-table feature store shape emits no writes
    uf_node = next(n for n in plan["nodes"] if n["id"] == "feature_group.user_features")
    assert uf_node["writes"] == []

    # plural_features: plural non-table feature store shape emits no writes
    pf_node = next(n for n in plan["nodes"] if n["id"] == "feature_group.plural_features")
    assert pf_node["writes"] == []

    # order_features: offline Iceberg target is qualified as table
    of_node = next(n for n in plan["nodes"] if n["id"] == "feature_group.order_features")
    assert of_node["writes"] == ["my_wh.mapped_analytics.order_features_table"]
    assert any(w["table"] == "my_wh.mapped_analytics.order_features_table" for w in plan["writes"])

    # fg_no_enabled: table without enabled key is granted
    fge_node = next(n for n in plan["nodes"] if n["id"] == "feature_group.fg_no_enabled")
    assert fge_node["writes"] == ["my_wh.mapped_analytics.fg_no_enabled_table"]
    assert any(w["table"] == "my_wh.mapped_analytics.fg_no_enabled_table" for w in plan["writes"])


def test_no_table_offline_online_exemption_only_for_feature_group(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # A transform (not feature_group) with offline/online but no table raises table_invalid
    (proj / "seeknal" / "transforms" / "bad_offline_transform.yml").write_text("""
kind: transform
name: bad_offline_transform
inputs:
  - ref: source.raw_iceberg
materialization:
  offline: true
  online: true
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {})
    ro = build_run_options(compile_context=cc)

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "table_invalid"


def test_compile_rejects_param_outside_params_allowed(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    desc = _sample_env_descriptor()  # params_allowed: ['region', 'tier']
    # 'disallowed_param' is not in params_allowed
    cc = {
        "env": build_compile_context(desc, "2025-01-15", {})["env"],
        "run_date": "2025-01-15",
        "params": {"disallowed_param": "foo"},
        "compiler_version": "0.1.0",
    }
    ro = build_run_options(compile_context=cc)

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "param_not_allowed"


def test_node_params_defaults_and_cc_overrides(tmp_path: Path, monkeypatch):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    # Node with its own params defaults:
    # batch_size: 50 (not in params_allowed) -> retains default
    # region: 'DEFAULT_REGION' -> overridden by cc.params['region'] ('EU')
    (proj / "seeknal" / "transforms" / "with_defaults.yml").write_text("""
kind: transform
name: with_defaults
params:
  batch_size: 50
  region: "DEFAULT_REGION"
transform: "SELECT * FROM t WHERE region = '{{ region }}' LIMIT {{ batch_size }}"
""", encoding="utf-8")

    desc = _sample_env_descriptor()  # params_allowed: ['region', 'tier']
    cc = build_compile_context(desc, "2025-01-15", {"region": "EU"})
    ro = build_run_options(compile_context=cc)

    captured_yaml_data = []
    import seeknal.remote.compile as compile_mod
    orig_resolve = compile_mod._resolve_templates_in_obj

    def spy_resolve(obj, resolver):
        res = orig_resolve(obj, resolver)
        if isinstance(res, dict) and res.get("name") == "with_defaults":
            captured_yaml_data.append(res)
        return res

    monkeypatch.setattr(compile_mod, "_resolve_templates_in_obj", spy_resolve)

    plan = compile_run_plan(proj, ro)
    node = next(n for n in plan["nodes"] if n["id"] == "transform.with_defaults")
    assert node is not None
    assert len(captured_yaml_data) >= 1
    target = captured_yaml_data[-1]
    assert target["params"] == {"batch_size": 50, "region": "EU"}
    assert target["transform"] == "SELECT * FROM t WHERE region = 'EU' LIMIT 50"


def test_node_param_default_with_today_and_no_run_date_raises(tmp_path: Path):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    (proj / "seeknal" / "transforms" / "today_param.yml").write_text("""
kind: transform
name: today_param
inputs:
  - ref: source.raw_iceberg
params:
  snap_date: "{{ today }}"
transform: "SELECT * FROM t WHERE dt = '{{ snap_date }}'"
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, None, {})  # run_date is None
    ro = build_run_options(compile_context=cc)

    with pytest.raises(CompileError) as exc_info:
        compile_run_plan(proj, ro)
    assert exc_info.value.code == "run_date_required"


def test_param_defaults_type_conversion_matches_local_resolver(tmp_path: Path, monkeypatch):
    proj = tmp_path / "proj"
    _create_synthetic_project(proj)

    (proj / "seeknal" / "transforms" / "typed_params.yml").write_text("""
kind: transform
name: typed_params
inputs:
  - ref: source.raw_iceberg
params:
  n: "100"
  flag: "true"
  flag_no: "no"
  ratio: "3.14"
  region: "DEFAULT_REGION"
transform: "SELECT * FROM t WHERE flag = {{ flag }} LIMIT {{ n }}"
""", encoding="utf-8")

    desc = _sample_env_descriptor()
    cc = build_compile_context(desc, "2025-01-15", {"region": "EU"})
    ro = build_run_options(compile_context=cc)

    captured_yaml_data = []
    import seeknal.remote.compile as compile_mod
    orig_resolve = compile_mod._resolve_templates_in_obj

    def spy_resolve(obj, resolver):
        res = orig_resolve(obj, resolver)
        if isinstance(res, dict) and res.get("name") == "typed_params":
            captured_yaml_data.append(res)
        return res

    monkeypatch.setattr(compile_mod, "_resolve_templates_in_obj", spy_resolve)

    compile_run_plan(proj, ro)
    assert len(captured_yaml_data) >= 1
    remote_data = captured_yaml_data[-1]

    # Compare against local ParameterResolver output at dag.py:452
    from seeknal.workflow.parameters.resolver import ParameterResolver
    local_resolver = ParameterResolver(cli_overrides={"region": "EU"})
    raw_params = {
        "n": "100",
        "flag": "true",
        "flag_no": "no",
        "ratio": "3.14",
        "region": "DEFAULT_REGION",
    }
    local_resolved = local_resolver.resolve(raw_params)

    assert remote_data["params"] == local_resolved
    assert remote_data["params"]["n"] == 100
    assert isinstance(remote_data["params"]["n"], int)
    assert remote_data["params"]["flag"] is True
    assert remote_data["params"]["flag_no"] is False
    assert remote_data["params"]["ratio"] == 3.14
    assert remote_data["transform"] == "SELECT * FROM t WHERE flag = True LIMIT 100"


def test_hermetic_parameter_resolver_date_backstop():
    res = HermeticParameterResolver(run_date=None, params={})
    with pytest.raises(CompileError) as exc_info:
        res._resolve_string("{{ today }}")
    assert exc_info.value.code == "run_date_required"

    with pytest.raises(CompileError) as exc_info:
        res._resolve_string("{{ yesterday }}")
    assert exc_info.value.code == "run_date_required"

    with pytest.raises(CompileError) as exc_info:
        res._resolve_string("{{ run_date }}")
    assert exc_info.value.code == "run_date_required"
