"""RunPlan validation and hashing."""

import re
from typing import Any

from .canonical import canonical_sha256
from .errors import ContractError

TABLE_PATTERN = re.compile(
    r"^[A-Za-z0-9_-]{1,128}\.[A-Za-z0-9_]{1,128}\.[A-Za-z0-9_]{1,128}$"
)
CONN_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
NODE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]{1,256}$")
KIND_PATTERN = re.compile(r"^[a-z_]{1,64}$")


def plan_sha256(plan: Any) -> str:
    """Compute 64-character lowercase hexadecimal SHA-256 digest of canonical plan."""
    return canonical_sha256(plan)


def _check_sorted_and_unique(lst: list[str]) -> None:
    for i in range(len(lst) - 1):
        if lst[i] == lst[i + 1]:
            raise ContractError("plan_duplicate")
        elif lst[i] > lst[i + 1]:
            raise ContractError("plan_unsorted")


def validate_plan(plan: Any) -> None:
    """Validate RunPlan structure, sorting, uniqueness, and consistency."""
    # 1. Structure check -> plan_schema
    if not isinstance(plan, dict):
        raise ContractError("plan_schema")
    if set(plan.keys()) != {"reads", "writes", "connections", "nodes"}:
        raise ContractError("plan_schema")

    reads = plan["reads"]
    writes = plan["writes"]
    connections = plan["connections"]
    nodes = plan["nodes"]

    if not isinstance(reads, list):
        raise ContractError("plan_schema")
    for r in reads:
        if not isinstance(r, dict) or set(r.keys()) != {"table", "actions"}:
            raise ContractError("plan_schema")
        if not isinstance(r["table"], str) or not TABLE_PATTERN.fullmatch(r["table"]):
            raise ContractError("plan_schema")
        if r["actions"] != ["read"]:
            raise ContractError("plan_schema")

    if not isinstance(writes, list):
        raise ContractError("plan_schema")
    for w in writes:
        if not isinstance(w, dict) or set(w.keys()) != {"table", "actions"}:
            raise ContractError("plan_schema")
        if not isinstance(w["table"], str) or not TABLE_PATTERN.fullmatch(w["table"]):
            raise ContractError("plan_schema")
        if w["actions"] != ["write"]:
            raise ContractError("plan_schema")

    if not isinstance(connections, list):
        raise ContractError("plan_schema")
    for c in connections:
        if not isinstance(c, dict) or set(c.keys()) != {"name", "actions"}:
            raise ContractError("plan_schema")
        if not isinstance(c["name"], str) or not CONN_PATTERN.fullmatch(c["name"]):
            raise ContractError("plan_schema")
        if (
            not isinstance(c["actions"], list)
            or len(c["actions"]) == 0
            or any(a not in ("read", "write") for a in c["actions"])
        ):
            raise ContractError("plan_schema")

    if not isinstance(nodes, list) or len(nodes) == 0:
        raise ContractError("plan_schema")
    for n in nodes:
        if not isinstance(n, dict) or set(n.keys()) != {"id", "kind", "reads", "writes", "connections"}:
            raise ContractError("plan_schema")
        if not isinstance(n["id"], str) or not NODE_ID_PATTERN.fullmatch(n["id"]):
            raise ContractError("plan_schema")
        if not isinstance(n["kind"], str) or not KIND_PATTERN.fullmatch(n["kind"]):
            raise ContractError("plan_schema")
        if not isinstance(n["reads"], list):
            raise ContractError("plan_schema")
        for rt in n["reads"]:
            if not isinstance(rt, str) or not TABLE_PATTERN.fullmatch(rt):
                raise ContractError("plan_schema")
        if not isinstance(n["writes"], list):
            raise ContractError("plan_schema")
        for wt in n["writes"]:
            if not isinstance(wt, str) or not TABLE_PATTERN.fullmatch(wt):
                raise ContractError("plan_schema")
        if not isinstance(n["connections"], list):
            raise ContractError("plan_schema")
        for cn in n["connections"]:
            if not isinstance(cn, str) or not CONN_PATTERN.fullmatch(cn):
                raise ContractError("plan_schema")

    # 2. Sorting and uniqueness checks in strict order:
    # - top-level reads (by table)
    _check_sorted_and_unique([r["table"] for r in reads])
    # - top-level writes (by table)
    _check_sorted_and_unique([w["table"] for w in writes])
    # - top-level connections (by name)
    _check_sorted_and_unique([c["name"] for c in connections])
    # - top-level nodes (by id)
    _check_sorted_and_unique([n["id"] for n in nodes])
    # - each node's reads, writes, connections
    for n in nodes:
        _check_sorted_and_unique(n["reads"])
        _check_sorted_and_unique(n["writes"])
        _check_sorted_and_unique(n["connections"])
    # - each connection's actions
    for c in connections:
        _check_sorted_and_unique(c["actions"])

    # 3. Node references check:
    # Union of node entries must equal top-level reads/writes/connections
    node_reads = {t for n in nodes for t in n["reads"]}
    top_reads = {r["table"] for r in reads}
    if node_reads != top_reads:
        raise ContractError("plan_inconsistent")

    node_writes = {t for n in nodes for t in n["writes"]}
    top_writes = {w["table"] for w in writes}
    if node_writes != top_writes:
        raise ContractError("plan_inconsistent")

    node_conns = {cn for n in nodes for cn in n["connections"]}
    top_conns = {c["name"] for c in connections}
    if node_conns != top_conns:
        raise ContractError("plan_inconsistent")
