"""RunOptions, CompileContext, and EnvDescriptor contracts."""

import datetime
import re
from typing import Any

from .canonical import canonical_json, canonical_sha256
from .errors import ContractError

PROJECT_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")
ENV_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}$")
WAREHOUSE_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
NSNAME_PATTERN = re.compile(r"^[a-z0-9_]{1,128}$")
CONN_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
TYPE_PATTERN = re.compile(r"^[a-z0-9_]{1,32}$")
PARAM_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
COMPILER_PATTERN = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+[a-z0-9.+-]{0,32}$")
IMAGE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9./_:-]*@sha256:[0-9a-f]{64}$")
SELECTOR_PATTERN = re.compile(r"^[A-Za-z0-9_.:*/-]{1,256}$")
DATE_PATTERN = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")

BROKERED_CONNECTION_TYPES = ("postgres",)


def _validate_date_str(val: Any, err_code: str) -> None:
    if not isinstance(val, str) or not DATE_PATTERN.fullmatch(val):
        raise ContractError(err_code)
    try:
        parts = val.split("-")
        datetime.date(int(parts[0]), int(parts[1]), int(parts[2]))
    except ValueError:
        raise ContractError(err_code)


def validate_env_descriptor(d: Any) -> None:
    """Validate environment descriptor structure and sorting."""
    if not isinstance(d, dict):
        raise ContractError("env_descriptor_schema")
    if set(d.keys()) != {
        "project",
        "env",
        "warehouse",
        "namespace_map",
        "connections",
        "params_allowed",
        "runner",
    }:
        raise ContractError("env_descriptor_schema")

    if not isinstance(d["project"], str) or not PROJECT_PATTERN.fullmatch(d["project"]):
        raise ContractError("env_descriptor_schema")
    if not isinstance(d["env"], str) or not ENV_PATTERN.fullmatch(d["env"]):
        raise ContractError("env_descriptor_schema")
    if not isinstance(d["warehouse"], str) or not WAREHOUSE_PATTERN.fullmatch(d["warehouse"]):
        raise ContractError("env_descriptor_schema")

    ns_map = d["namespace_map"]
    if not isinstance(ns_map, dict):
        raise ContractError("env_descriptor_schema")
    for k, v in ns_map.items():
        if not isinstance(k, str) or not NSNAME_PATTERN.fullmatch(k):
            raise ContractError("env_descriptor_schema")
        if not isinstance(v, str) or not NSNAME_PATTERN.fullmatch(v):
            raise ContractError("env_descriptor_schema")

    conns = d["connections"]
    if not isinstance(conns, list):
        raise ContractError("env_descriptor_schema")
    for c in conns:
        if not isinstance(c, dict) or set(c.keys()) != {"name", "type"}:
            raise ContractError("env_descriptor_schema")
        if not isinstance(c["name"], str) or not CONN_PATTERN.fullmatch(c["name"]):
            raise ContractError("env_descriptor_schema")
        if not isinstance(c["type"], str) or not TYPE_PATTERN.fullmatch(c["type"]):
            raise ContractError("env_descriptor_schema")

    params = d["params_allowed"]
    if not isinstance(params, list):
        raise ContractError("env_descriptor_schema")
    for p in params:
        if not isinstance(p, str) or not PARAM_PATTERN.fullmatch(p):
            raise ContractError("env_descriptor_schema")

    runner = d["runner"]
    if not isinstance(runner, dict) or set(runner.keys()) != {"compiler_versions"}:
        raise ContractError("env_descriptor_schema")
    cvs = runner["compiler_versions"]
    if not isinstance(cvs, dict) or len(cvs) < 1:
        raise ContractError("env_descriptor_schema")
    for k, v in cvs.items():
        if not isinstance(k, str) or not COMPILER_PATTERN.fullmatch(k):
            raise ContractError("env_descriptor_schema")
        if not isinstance(v, str) or not IMAGE_PATTERN.fullmatch(v):
            raise ContractError("env_descriptor_schema")

    # Unsorted/duplicate checks on connections (by name) and params_allowed
    for i in range(len(conns) - 1):
        if conns[i]["name"] >= conns[i + 1]["name"]:
            raise ContractError("env_descriptor_unsorted")
    for i in range(len(params) - 1):
        if params[i] >= params[i + 1]:
            raise ContractError("env_descriptor_unsorted")


def compile_env(descriptor: dict[str, Any]) -> dict[str, Any]:
    """Return a new dict of descriptor excluding server-side runner image map."""
    validate_env_descriptor(descriptor)
    return {
        "project": descriptor["project"],
        "env": descriptor["env"],
        "warehouse": descriptor["warehouse"],
        "namespace_map": dict(descriptor["namespace_map"]),
        "connections": [{"name": c["name"], "type": c["type"]} for c in descriptor["connections"]],
        "params_allowed": list(descriptor["params_allowed"]),
    }


def validate_compile_context(cc: Any) -> None:
    """Validate compile context structure, types, patterns, and embedded env."""
    if not isinstance(cc, dict):
        raise ContractError("compile_context_schema")
    if set(cc.keys()) != {"env", "run_date", "params", "compiler_version"}:
        raise ContractError("compile_context_schema")

    if not isinstance(cc["compiler_version"], str) or not COMPILER_PATTERN.fullmatch(cc["compiler_version"]):
        raise ContractError("compile_context_schema")

    run_date = cc["run_date"]
    if run_date is not None:
        _validate_date_str(run_date, "compile_context_schema")

    params = cc["params"]
    if not isinstance(params, dict):
        raise ContractError("compile_context_schema")
    for k, v in params.items():
        if not isinstance(k, str) or not PARAM_PATTERN.fullmatch(k):
            raise ContractError("compile_context_schema")
        if not isinstance(v, str) or len(v) > 4096:
            raise ContractError("compile_context_schema")

    env = cc["env"]
    if not isinstance(env, dict) or "runner" in env:
        raise ContractError("compile_context_schema")
    if set(env.keys()) != {
        "project",
        "env",
        "warehouse",
        "namespace_map",
        "connections",
        "params_allowed",
    }:
        raise ContractError("compile_context_schema")

    if not isinstance(env["project"], str) or not PROJECT_PATTERN.fullmatch(env["project"]):
        raise ContractError("compile_context_schema")
    if not isinstance(env["env"], str) or not ENV_PATTERN.fullmatch(env["env"]):
        raise ContractError("compile_context_schema")
    if not isinstance(env["warehouse"], str) or not WAREHOUSE_PATTERN.fullmatch(env["warehouse"]):
        raise ContractError("compile_context_schema")

    ns_map = env["namespace_map"]
    if not isinstance(ns_map, dict):
        raise ContractError("compile_context_schema")
    for k, v in ns_map.items():
        if not isinstance(k, str) or not NSNAME_PATTERN.fullmatch(k):
            raise ContractError("compile_context_schema")
        if not isinstance(v, str) or not NSNAME_PATTERN.fullmatch(v):
            raise ContractError("compile_context_schema")

    conns = env["connections"]
    if not isinstance(conns, list):
        raise ContractError("compile_context_schema")
    for c in conns:
        if not isinstance(c, dict) or set(c.keys()) != {"name", "type"}:
            raise ContractError("compile_context_schema")
        if not isinstance(c["name"], str) or not CONN_PATTERN.fullmatch(c["name"]):
            raise ContractError("compile_context_schema")
        if not isinstance(c["type"], str) or not TYPE_PATTERN.fullmatch(c["type"]):
            raise ContractError("compile_context_schema")

    p_allowed = env["params_allowed"]
    if not isinstance(p_allowed, list):
        raise ContractError("compile_context_schema")
    for p in p_allowed:
        if not isinstance(p, str) or not PARAM_PATTERN.fullmatch(p):
            raise ContractError("compile_context_schema")


def check_compile_context(cc: dict[str, Any], descriptor: dict[str, Any]) -> None:
    """Verify compile context matches current env descriptor and allowed params."""
    validate_env_descriptor(descriptor)
    validate_compile_context(cc)
    if canonical_json(cc["env"]) != canonical_json(compile_env(descriptor)):
        raise ContractError("env_descriptor_stale")

    allowed = set(descriptor.get("params_allowed", []))
    for k in cc["params"].keys():
        if k not in allowed:
            raise ContractError("param_not_allowed")


def resolve_image(descriptor: dict[str, Any], compiler_version: str) -> str:
    """Resolve compiler version to image URI from env descriptor."""
    if not isinstance(compiler_version, str):
        raise ContractError("invalid_input")
    if not isinstance(descriptor, dict):
        raise ContractError("env_descriptor_schema")
    runner = descriptor.get("runner")
    if not isinstance(runner, dict):
        raise ContractError("env_descriptor_schema")
    cvs = runner.get("compiler_versions")
    if not isinstance(cvs, dict) or compiler_version not in cvs:
        raise ContractError("compiler_version_unsupported")
    return cvs[compiler_version]


def validate_run_options(ro: Any, require_full: bool = True) -> None:
    """Validate RunOptions payload structure, context, selection, dates, and modes."""
    # 1. Top-level structure -> run_options_schema
    if not isinstance(ro, dict):
        raise ContractError("run_options_schema")
    expected_keys = {
        "schema",
        "selection",
        "full",
        "start",
        "end",
        "backfill",
        "restate",
        "continue_on_error",
        "retry",
        "parallel",
        "max_workers",
        "compile_context",
    }
    if set(ro.keys()) != expected_keys:
        raise ContractError("run_options_schema")

    if ro["schema"] != "seeknal.run_options/v1":
        raise ContractError("run_options_schema")

    sel = ro["selection"]
    if not isinstance(sel, dict) or set(sel.keys()) != {"nodes", "types", "tags", "exclude_tags"}:
        raise ContractError("run_options_schema")
    for k in ("nodes", "types", "tags", "exclude_tags"):
        lst = sel[k]
        if not isinstance(lst, list):
            raise ContractError("run_options_schema")
        for s in lst:
            if not isinstance(s, str) or not SELECTOR_PATTERN.fullmatch(s):
                raise ContractError("run_options_schema")

    if not isinstance(ro["full"], bool):
        raise ContractError("run_options_schema")

    start = ro["start"]
    if start is not None:
        _validate_date_str(start, "run_options_schema")

    end = ro["end"]
    if end is not None:
        _validate_date_str(end, "run_options_schema")

    if not isinstance(ro["backfill"], bool):
        raise ContractError("run_options_schema")
    if not isinstance(ro["restate"], bool):
        raise ContractError("run_options_schema")
    if not isinstance(ro["continue_on_error"], bool):
        raise ContractError("run_options_schema")

    retry = ro["retry"]
    if not isinstance(retry, int) or isinstance(retry, bool) or not (0 <= retry <= 10):
        raise ContractError("run_options_schema")

    if not isinstance(ro["parallel"], bool):
        raise ContractError("run_options_schema")

    max_workers = ro["max_workers"]
    if not isinstance(max_workers, int) or isinstance(max_workers, bool) or not (1 <= max_workers <= 64):
        raise ContractError("run_options_schema")

    # 2. Compile context validation
    validate_compile_context(ro["compile_context"])

    # 3. Selection list sorting and uniqueness
    for k in ("nodes", "types", "tags", "exclude_tags"):
        lst = sel[k]
        for i in range(len(lst) - 1):
            if lst[i] >= lst[i + 1]:
                raise ContractError("run_options_unsorted")

    # 4. Date consistency
    if (start is None and end is not None) or (start is not None and end is None):
        raise ContractError("run_options_inconsistent")
    if start is not None and end is not None and start > end:
        raise ContractError("run_options_inconsistent")

    # 5. Require full check
    if require_full and not ro["full"]:
        raise ContractError("run_options_unsupported")


def run_options_sha256(ro: Any) -> str:
    """Compute sha256 hex digest of canonical run_options."""
    return canonical_sha256(ro)


def check_connection_types(plan: Any, descriptor: Any) -> None:
    """Check connection types in plan against env descriptor and remote broker support."""
    if not isinstance(plan, dict) or not isinstance(descriptor, dict):
        raise ContractError("invalid_input")
    plan_conns = plan.get("connections")
    if not isinstance(plan_conns, list):
        raise ContractError("invalid_input")
    desc_conns_raw = descriptor.get("connections")
    if not isinstance(desc_conns_raw, list):
        raise ContractError("invalid_input")

    for entry in plan_conns:
        if not isinstance(entry, dict) or "name" not in entry or not isinstance(entry["name"], str):
            raise ContractError("invalid_input")
        name = entry["name"]

        found_entry = None
        for c in desc_conns_raw:
            if isinstance(c, dict) and c.get("name") == name:
                found_entry = c
                break
            elif isinstance(c, str) and c == name:
                found_entry = c
                break

        if found_entry is None:
            raise ContractError("connection_not_in_env")

        if not isinstance(found_entry, dict) or set(found_entry.keys()) != {"name", "type"}:
            raise ContractError("invalid_input")
        ctype = found_entry.get("type")
        if not isinstance(ctype, str) or not TYPE_PATTERN.fullmatch(ctype):
            raise ContractError("invalid_input")

        if ctype not in BROKERED_CONNECTION_TYPES:
            raise ContractError("connection_type_unsupported_remote")


def connection_mode(actions: Any) -> str:
    """Derive broker connection mode ('read' or 'read_write') from plan actions."""
    if actions == ["read"]:
        return "read"
    if actions in (["write"], ["read", "write"]):
        return "read_write"
    raise ContractError("plan_schema")
