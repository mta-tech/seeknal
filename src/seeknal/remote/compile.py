"""Hermetic remote compiler for Seeknal RunPlan generation.

This module compiles a project bundle directory and run options into a validated,
deterministic RunPlan dict conforming to seeknal.run_plan/v1.

Note:
    Python declarations are discovered statically without importing bundle code.
    Remote nodes must use explicit statically recognizable Seeknal declarations;
    opaque decorators in helper-only files do not create compiled nodes.
    Per-script PEP 723 environment preparation remains a runner responsibility.
    Selection comes with incremental runs in M1.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Optional

from seeknal.remote._contracts.errors import ContractError
from seeknal.remote._contracts.plan import TABLE_PATTERN, validate_plan
from seeknal.remote._contracts.run_options import validate_run_options
from seeknal.workflow.dag import DAGBuilder
from seeknal.remote.static_discovery import StaticPythonDiscoverer
from seeknal.workflow.parameters.functions import DATE_FUNCTIONS, get_function
from seeknal.workflow.parameters.resolver import ParameterResolver

PARAM_PATTERN = re.compile(r"\{\{\s*([^}]+)\s*\}\}")
DATE_FUNCS = frozenset({"run_date", "today", "yesterday", "month_start", "year_start"})
RESERVED_PARAM_NAMES = frozenset({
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
})
FILE_SOURCE_TYPES = frozenset({
    "csv",
    "parquet",
    "json",
    "jsonl",
    "tsv",
    "avro",
    "orc",
    "xlsx",
    "file",
    "excel",
})


class CompileError(Exception):
    """Exception raised for compilation errors in remote run."""

    def __init__(
        self,
        code: str,
        detail: str = "",
        node_id: Optional[str] = None,
        path: Optional[str] = None,
    ):
        self.code = code
        self.detail = detail
        self.node_id = node_id
        self.path = path
        msg = code
        if detail:
            msg = f"{msg}: {detail}"
        if node_id:
            msg = f"{msg} (node: {node_id})"
        if path:
            msg = f"{msg} (path: {path})"
        super().__init__(msg)


class HermeticParameterResolver(ParameterResolver):
    """Parameter resolver pinned to remote compile context without wall-clock time."""

    def __init__(
        self,
        run_date: Optional[str],
        params: dict[str, Any],
        start: Optional[str] = None,
        end: Optional[str] = None,
        common_config: Optional[dict[str, str]] = None,
    ):
        # Intentionally bypass super().__init__ to prevent datetime.now() and uuid.uuid4() calls
        self.cli_overrides = dict(params)
        if start:
            self.cli_overrides["start_date"] = start
        if end:
            self.cli_overrides["end_date"] = end
        if run_date:
            self.cli_overrides["date"] = run_date
            self.cli_overrides["run_date"] = run_date
            self.cli_overrides["today"] = run_date
        self.run_id = "remote-compile"
        self._base_date = self._parse_base_date(run_date) if run_date else None
        self.run_date = run_date
        self._common_config = common_config
        self._context_values = {
            "run_id": self.run_id,
        }
        if run_date:
            self._context_values["run_date"] = run_date

    def _resolve_env_var(self, expr: str) -> str:
        raise CompileError("forbidden_param", detail=f"env var resolution disabled: {expr!r}")

    def _call_function(self, func_name: str, args: list) -> str:
        """Call a built-in function, anchoring date functions to the base date."""
        if func_name in DATE_FUNCTIONS or func_name in DATE_FUNCS:
            if self._base_date is None:
                raise CompileError(
                    "run_date_required",
                    detail=f"run_date is required for {func_name!r}",
                )
            return str(get_function(func_name)[0](*args, base_date=self._base_date))
        return super()._call_function(func_name, args)

    def _resolve_string(self, value: str) -> Any:
        if self._base_date is None:
            for m in self.PARAM_PATTERN.finditer(value):
                expr = m.group(1).strip()
                func_name = expr[: expr.index("(")].strip() if "(" in expr else expr
                if (
                    expr in ("run_date", "date")
                    or func_name in DATE_FUNCS
                    or func_name in DATE_FUNCTIONS
                ):
                    raise CompileError(
                        "run_date_required",
                        detail=f"run_date is required for {expr!r}",
                    )
        return super()._resolve_string(value)


def _extract_template_exprs(obj: Any) -> list[str]:
    """Recursively collect all {{ ... }} expressions from strings inside obj."""
    exprs = []
    if isinstance(obj, str):
        for m in PARAM_PATTERN.finditer(obj):
            exprs.append(m.group(1).strip())
    elif isinstance(obj, dict):
        for k, v in obj.items():
            exprs.extend(_extract_template_exprs(k))
            exprs.extend(_extract_template_exprs(v))
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            exprs.extend(_extract_template_exprs(item))
    return exprs


def _check_expr(
    expr: str,
    node: Any,
    run_date: Optional[str],
    start: Optional[str],
    end: Optional[str],
    common_cfg: Optional[dict[str, str]],
    known_params: Any,
) -> None:
    """Validate a template expression against hermetic compile rules."""
    func_name = expr[: expr.index("(")].strip() if "(" in expr else expr
    node_id = getattr(node, "qualified_name", str(node))

    # Forbidden parameters
    if (
        expr in ("run_id", "now", "workspace_path", "project_id")
        or func_name in ("run_id", "now", "workspace_path", "project_id", "env", "env_var")
        or expr.startswith("env:")
        or "env_var(" in expr
        or "env:" in expr
    ):
        raise CompileError(
            "forbidden_param",
            detail=f"Forbidden parameter expression {expr!r}",
            node_id=node_id,
        )

    # Date functions, run_date, and date
    if func_name in DATE_FUNCS or func_name in DATE_FUNCTIONS or expr in ("run_date", "date"):
        if run_date is None:
            raise CompileError(
                "run_date_required",
                detail=f"run_date is required for {expr!r}",
                node_id=node_id,
            )
        return

    # start_date and end_date
    if expr in ("start_date", "end_date"):
        if expr == "start_date" and not start:
            raise CompileError(
                "start_end_required",
                detail=f"start is required for {expr!r}",
                node_id=node_id,
            )
        if expr == "end_date" and not end:
            raise CompileError(
                "start_end_required",
                detail=f"end is required for {expr!r}",
                node_id=node_id,
            )
        return

    # Common config dotted expressions
    if "." in expr and common_cfg and expr in common_cfg:
        return

    # User parameters and node default parameters
    if expr not in known_params:
        raise CompileError(
            "param_unknown",
            detail=f"Unknown parameter {expr!r}",
            node_id=node_id,
        )


def _resolve_templates_in_obj(obj: Any, resolver: HermeticParameterResolver) -> Any:
    """Recursively resolve {{ ... }} expressions in strings inside obj."""
    if isinstance(obj, str):
        if "{{" in obj:
            return resolver._resolve_string(obj)
        return obj
    elif isinstance(obj, dict):
        return {
            _resolve_templates_in_obj(k, resolver): _resolve_templates_in_obj(v, resolver)
            for k, v in obj.items()
        }
    elif isinstance(obj, list):
        return [_resolve_templates_in_obj(item, resolver) for item in obj]
    elif isinstance(obj, tuple):
        return tuple(_resolve_templates_in_obj(item, resolver) for item in obj)
    return obj


def compile_run_plan(
    bundle_dir: str | Path, run_options: dict, *,
    python_bindings: dict[str, dict[str, str]] | None = None,
) -> dict:
    """Compile bundle directory and run options into a RunPlan dict.

    Args:
        bundle_dir: Root directory of the project bundle.
        run_options: Validated run options dict conforming to seeknal.run_options/v1.
        python_bindings: Optional output mapping of compiled node IDs to their
            verified source file, function, decorator name, and source digest.
            Cleared before compilation and populated only after success.

    Returns:
        Contract-compliant RunPlan dictionary.
    """
    if python_bindings is not None:
        python_bindings.clear()
    # Step 1: Validate run_options; ContractError propagates unchanged
    validate_run_options(run_options)

    # In M0, selection cannot be combined with full=True (selection requires incremental run)
    sel = run_options.get("selection", {})
    if any(sel.get(k) for k in ("nodes", "types", "tags", "exclude_tags")):
        raise CompileError(
            "selection_requires_incremental",
            detail="Selection cannot be combined with full=True in M0 (incremental run required)",
        )

    cc = run_options["compile_context"]
    user_params = cc.get("params", {})
    env = cc["env"]
    warehouse = env["warehouse"]
    ns_map = env["namespace_map"]
    params_allowed = set(env.get("params_allowed", []))

    for k in user_params:
        if k in RESERVED_PARAM_NAMES:
            raise CompileError("param_reserved", detail=f"Parameter {k!r} is reserved")
        if k not in params_allowed:
            raise CompileError("param_not_allowed", detail=f"Parameter {k!r} is not in params_allowed")

    allowed_cc_overrides = dict(user_params)

    run_date = cc.get("run_date")
    start = run_options.get("start")
    end = run_options.get("end")

    # Step 2: Build the DAG with no profile loading
    bundle_path = Path(bundle_dir).resolve()
    dag_builder = DAGBuilder(
        project_path=bundle_path,
        run_id="remote-compile",
        profile_path=None,
        python_discoverer=StaticPythonDiscoverer(bundle_path),
    )
    # Never resolve templates internally with system time during DAG build
    dag_builder._resolve_node_templates = lambda *args, **kwargs: None

    # Deterministic discovery order
    orig_discover_yaml = dag_builder._discover_yaml_files
    orig_discover_py = dag_builder._discover_python_files
    dag_builder._discover_yaml_files = lambda: sorted(
        orig_discover_yaml(), key=lambda p: str(p.as_posix())
    )
    dag_builder._discover_python_files = lambda: sorted(
        orig_discover_py(), key=lambda p: str(p.as_posix())
    )

    try:
        dag_builder.build()
    except Exception as e:
        raise CompileError("compile_failed", detail=str(e)) from e

    parse_errors = dag_builder.get_parse_errors()
    if parse_errors:
        raise CompileError("compile_failed", detail="; ".join(parse_errors))

    dep_errors = dag_builder.validate_dependencies()
    if dep_errors:
        raise CompileError("compile_failed", detail="; ".join(dep_errors))

    has_cycle, cycle_path = dag_builder.detect_cycle()
    if has_cycle:
        raise CompileError(
            "compile_failed",
            detail=f"Cycle detected in DAG: {' -> '.join(cycle_path)}",
        )

    # Step 3: Scan for forbidden non-hermetic inputs and validate parameters
    sorted_node_keys = sorted(dag_builder.nodes.keys())
    common_cfg = dag_builder._common_config

    for node_id in sorted_node_keys:
        node = dag_builder.nodes[node_id]
        data = node.yaml_data or {}

        # Resolve node's own params: section first (matching local _resolve_node_templates)
        resolved_node_params: dict[str, Any] = {}
        if isinstance(data.get("params"), dict):
            node_params_raw = data["params"]
            param_defaults_known = set(node_params_raw.keys()) | set(allowed_cc_overrides.keys())
            for k, v in node_params_raw.items():
                for expr in _extract_template_exprs(v):
                    _check_expr(expr, node, run_date, start, end, common_cfg, param_defaults_known)

            node_param_resolver = HermeticParameterResolver(
                run_date=run_date,
                params=allowed_cc_overrides,
                start=start,
                end=end,
                common_config=common_cfg,
            )
            resolved_node_params = node_param_resolver.resolve(node_params_raw)
            data["params"] = resolved_node_params

        effective_params = {**resolved_node_params, **allowed_cc_overrides}

        raw_exprs = _extract_template_exprs(data)
        for expr in raw_exprs:
            _check_expr(expr, node, run_date, start, end, common_cfg, effective_params)

        # Hermetically resolve parameters
        resolver = HermeticParameterResolver(
            run_date=run_date,
            params=effective_params,
            start=start,
            end=end,
            common_config=common_cfg,
        )
        node.yaml_data = _resolve_templates_in_obj(data, resolver)

    # Helper to qualify table references
    def qualify(table: Any, node_id: Optional[str] = None) -> str:
        if not isinstance(table, str) or not table.strip():
            raise CompileError("table_invalid", detail="Empty or non-string table", node_id=node_id)
        table = table.strip()
        parts = table.split(".")
        if len(parts) == 3:
            ns = parts[1]
            tbl = parts[2]
        elif len(parts) == 2:
            ns = parts[0]
            tbl = parts[1]
        else:
            raise CompileError(
                "table_invalid",
                detail=f"Table must have 2 or 3 segments: {table!r}",
                node_id=node_id,
            )

        if ns not in ns_map:
            raise CompileError(
                "namespace_not_mapped",
                detail=f"Namespace {ns!r} not in namespace_map",
                node_id=node_id,
            )

        mapped_ns = ns_map[ns]
        qualified = f"{warehouse}.{mapped_ns}.{tbl}"
        if not TABLE_PATTERN.fullmatch(qualified):
            raise CompileError(
                "table_invalid",
                detail=f"Qualified table {qualified!r} does not match pattern",
                node_id=node_id,
            )
        return qualified

    # Step 4 & 5: Build per-node tables, connections, and assemble plan
    plan_nodes = []
    top_reads_set: set[str] = set()
    top_writes_set: set[str] = set()
    conn_actions_map: dict[str, set[str]] = {}

    for node_id in sorted_node_keys:
        node = dag_builder.nodes[node_id]
        kind_str = node.kind.value
        config = node.yaml_data or {}

        node_reads: list[str] = []
        node_writes: list[str] = []
        node_conns: list[str] = []

        # Source node processing
        if kind_str == "source":
            source_type = config.get("source")
            conn = config.get("connection") or (config.get("params") or {}).get("connection")
            table_ref = config.get("table")

            if source_type in FILE_SOURCE_TYPES:
                raise CompileError(
                    "source_type_unsupported_remote",
                    detail=f"File source type {source_type!r} is not supported in remote runs",
                    node_id=node.qualified_name,
                )

            if source_type == "iceberg":
                if not table_ref:
                    raise CompileError(
                        "table_invalid",
                        detail="Iceberg source requires 'table'",
                        node_id=node.qualified_name,
                    )
                q_table = qualify(table_ref, node_id=node.qualified_name)
                node_reads.append(q_table)
                if conn:
                    node_conns.append(conn)
                    conn_actions_map.setdefault(conn, set()).add("read")
            elif source_type in ("postgresql", "postgres"):
                if not conn:
                    raise CompileError(
                        "connection_required",
                        detail="PostgreSQL source requires a named connection",
                        node_id=node.qualified_name,
                    )
                node_conns.append(conn)
                conn_actions_map.setdefault(conn, set()).add("read")
            elif conn:
                node_conns.append(conn)
                conn_actions_map.setdefault(conn, set()).add("read")
            elif not table_ref:
                raise CompileError(
                    "source_type_unsupported_remote",
                    detail=f"Source type {source_type!r} with no connection and no table is unsupported",
                    node_id=node.qualified_name,
                )
            else:
                raise CompileError(
                    "source_type_unsupported_remote",
                    detail=f"Source type {source_type!r} is unsupported in remote runs",
                    node_id=node.qualified_name,
                )

        # Materialization processing (all node kinds)
        mats = config.get("materializations")
        if mats is None:
            mat_single = config.get("materialization")
            if isinstance(mat_single, dict):
                mats = [mat_single]
            elif isinstance(mat_single, list):
                mats = mat_single
            else:
                mats = []

        for mat in mats:
            if not isinstance(mat, dict):
                continue
            if mat.get("enabled") is False:
                continue

            mat_type = mat.get("type", "iceberg")
            if mat_type == "iceberg":
                mat_tbl = mat.get("table")
                if not mat_tbl:
                    # Non-table feature store materialization applies only to feature_group
                    if kind_str == "feature_group" and ("offline" in mat or "online" in mat):
                        continue
                    raise CompileError(
                        "table_invalid",
                        detail="Iceberg materialization requires 'table'",
                        node_id=node.qualified_name,
                    )
                q_table = qualify(mat_tbl, node_id=node.qualified_name)
                node_writes.append(q_table)
            elif mat_type in ("postgresql", "postgres"):
                mat_conn = mat.get("connection") or (mat.get("params") or {}).get("connection")
                if not mat_conn:
                    raise CompileError(
                        "connection_required",
                        detail="PostgreSQL materialization requires a connection",
                        node_id=node.qualified_name,
                    )
                node_conns.append(mat_conn)
                conn_actions_map.setdefault(mat_conn, set()).add("write")
            else:
                raise CompileError(
                    "materialization_unsupported_remote",
                    detail=f"Materialization type {mat_type!r} is unsupported in remote runs",
                    node_id=node.qualified_name,
                )

        # Deduplicate and sort node arrays
        node_reads_sorted = sorted(set(node_reads))
        node_writes_sorted = sorted(set(node_writes))
        node_conns_sorted = sorted(set(node_conns))

        top_reads_set.update(node_reads_sorted)
        top_writes_set.update(node_writes_sorted)

        plan_nodes.append({
            "id": node.qualified_name,
            "kind": kind_str,
            "reads": node_reads_sorted,
            "writes": node_writes_sorted,
            "connections": node_conns_sorted,
        })

    # Top-level arrays
    top_reads = [{"table": t, "actions": ["read"]} for t in sorted(top_reads_set)]
    top_writes = [{"table": t, "actions": ["write"]} for t in sorted(top_writes_set)]
    top_connections = [
        {"name": c, "actions": sorted(conn_actions_map[c])}
        for c in sorted(conn_actions_map.keys())
    ]

    plan = {
        "reads": top_reads,
        "writes": top_writes,
        "connections": top_connections,
        "nodes": sorted(plan_nodes, key=lambda n: n["id"]),
    }

    try:
        validate_plan(plan)
    except ContractError as e:
        raise CompileError("plan_invalid", detail=str(e)) from e

    if python_bindings is not None:
        python_bindings.update(dag_builder.python_bindings)
    return plan
