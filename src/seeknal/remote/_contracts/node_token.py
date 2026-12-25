"""Node token claims validation."""

import re
from typing import Any

from .errors import ContractError

UUID4_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
NODE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]{1,256}$")
TABLE_PATTERN = re.compile(
    r"^[A-Za-z0-9_-]{1,128}\.[A-Za-z0-9_]{1,128}\.[A-Za-z0-9_]{1,128}$"
)


def check_node_token_claims(
    claims: Any,
    grant: dict[str, Any],
    plan: dict[str, Any],
    now: int | None = None,
) -> None:
    """Validate node token claims against parent run grant, plan, and current time."""
    # 1. Structure / consts / sorted lists -> node_token_schema
    if not isinstance(claims, dict):
        raise ContractError("node_token_schema")
    expected_keys = {
        "typ",
        "iss",
        "aud",
        "sub",
        "ws",
        "jti",
        "ntid",
        "node_id",
        "reads",
        "writes",
        "iat",
        "nbf",
        "exp",
    }
    if set(claims.keys()) != expected_keys:
        raise ContractError("node_token_schema")

    if claims["typ"] != "node":
        raise ContractError("node_token_schema")
    if claims["iss"] != "atlas-catalog":
        raise ContractError("node_token_schema")
    if claims["aud"] != "atlas-rt-data":
        raise ContractError("node_token_schema")
    if not isinstance(claims["sub"], str) or len(claims["sub"]) == 0:
        raise ContractError("node_token_schema")
    if not isinstance(claims["ws"], str) or len(claims["ws"]) == 0:
        raise ContractError("node_token_schema")

    if not isinstance(claims["jti"], str) or not UUID4_PATTERN.fullmatch(claims["jti"]):
        raise ContractError("node_token_schema")
    if not isinstance(claims["ntid"], str) or not UUID4_PATTERN.fullmatch(claims["ntid"]):
        raise ContractError("node_token_schema")
    if not isinstance(claims["node_id"], str) or not NODE_ID_PATTERN.fullmatch(claims["node_id"]):
        raise ContractError("node_token_schema")

    reads = claims["reads"]
    if not isinstance(reads, list):
        raise ContractError("node_token_schema")
    for r in reads:
        if not isinstance(r, str) or not TABLE_PATTERN.fullmatch(r):
            raise ContractError("node_token_schema")
    for i in range(len(reads) - 1):
        if reads[i] >= reads[i + 1]:
            raise ContractError("node_token_schema")

    writes = claims["writes"]
    if not isinstance(writes, list):
        raise ContractError("node_token_schema")
    for w in writes:
        if not isinstance(w, str) or not TABLE_PATTERN.fullmatch(w):
            raise ContractError("node_token_schema")
    for i in range(len(writes) - 1):
        if writes[i] >= writes[i + 1]:
            raise ContractError("node_token_schema")

    for t_key in ("iat", "nbf", "exp"):
        val = claims[t_key]
        if not isinstance(val, int) or isinstance(val, bool):
            raise ContractError("node_token_schema")

    if not isinstance(grant, dict) or not isinstance(plan, dict):
        raise ContractError("invalid_input")

    if now is not None and (not isinstance(now, int) or isinstance(now, bool)):
        raise ContractError("invalid_input")

    # 2. JTI mismatch
    if claims["jti"] != grant.get("jti"):
        raise ContractError("jti_mismatch")

    # 3. sub or ws mismatch
    if claims["sub"] != grant.get("sub") or claims["ws"] != grant.get("ws"):
        raise ContractError("sub_mismatch")

    # 4. node_id in plan
    nodes = plan.get("nodes")
    if not isinstance(nodes, list):
        raise ContractError("invalid_input")
    for n in nodes:
        if not isinstance(n, dict):
            raise ContractError("invalid_input")
    matching_nodes = [n for n in nodes if n.get("id") == claims["node_id"]]
    if not matching_nodes:
        raise ContractError("node_not_in_plan")
    node = matching_nodes[0]

    # 5. reads / writes subset of node
    n_reads = node.get("reads")
    n_writes = node.get("writes")
    if not isinstance(n_reads, list) or not isinstance(n_writes, list):
        raise ContractError("invalid_input")
    if not all(isinstance(x, str) for x in n_reads) or not all(isinstance(x, str) for x in n_writes):
        raise ContractError("invalid_input")
    if not set(claims["reads"]).issubset(set(n_reads)):
        raise ContractError("outside_node")
    if not set(claims["writes"]).issubset(set(n_writes)):
        raise ContractError("outside_node")

    # 6. reads / writes subset of grant
    g_reads = grant.get("reads")
    g_writes = grant.get("writes")
    if not isinstance(g_reads, list) or not isinstance(g_writes, list):
        raise ContractError("invalid_input")
    grant_reads = set()
    for r in g_reads:
        if not isinstance(r, dict) or not isinstance(r.get("table"), str):
            raise ContractError("invalid_input")
        grant_reads.add(r["table"])
    if not set(claims["reads"]).issubset(grant_reads):
        raise ContractError("outside_grant")
    grant_writes = set()
    for w in g_writes:
        if not isinstance(w, dict) or not isinstance(w.get("table"), str):
            raise ContractError("invalid_input")
        grant_writes.add(w["table"])
    if not set(claims["writes"]).issubset(grant_writes):
        raise ContractError("outside_grant")

    # 7. exp after grant exp
    grant_exp = grant.get("exp")
    if not isinstance(grant_exp, int) or isinstance(grant_exp, bool):
        raise ContractError("invalid_input")
    if claims["exp"] > grant_exp:
        raise ContractError("exp_after_grant")

    # 8. time_invalid
    iat = claims["iat"]
    nbf = claims["nbf"]
    exp = claims["exp"]
    if not (iat <= nbf < exp and exp - iat <= 86400):
        raise ContractError("time_invalid")

    # 9. now checks
    if now is not None:
        if now > exp:
            raise ContractError("expired")
        if now < nbf:
            raise ContractError("not_yet_valid")
