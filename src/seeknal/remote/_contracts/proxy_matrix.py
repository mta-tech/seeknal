"""Iceberg proxy endpoint authorization matrix and evaluation logic."""

import re
from typing import Any

from .errors import ContractError

STATIC_STORAGE_KEYS = ("s3.access-key-id", "s3.secret-access-key", "s3.session-token")
VENDED_CREDENTIAL_KEYS = ("gcs.oauth2.token", "gcs.oauth2.token-expires-at")
STORAGE_KEY_PATTERN = re.compile(r"^(s3|gcs)\.[a-z0-9.-]{1,64}$")

RESPONSE_RULES = {
    "applies_to": [
        "config.overrides",
        "config.defaults",
        "load_table.config",
        "load_credentials.storage-credentials[].config",
    ],
    "vended_allowed_in": [
        "load_table.config",
        "load_credentials.storage-credentials[].config",
    ],
    "strip_prefixes": [
        "s3.",
        "gcs.",
    ],
    "static_keys": list(STATIC_STORAGE_KEYS),
    "vended_credential_keys": list(VENDED_CREDENTIAL_KEYS),
    "set_from": "env storage profile",
}

MATRIX: list[dict[str, str]] = [
    {"id": "config", "method": "GET", "path": "/v1/config", "rule": "config"},
    {"id": "oauth_tokens", "method": "POST", "path": "/v1/oauth/tokens", "rule": "deny"},
    {"id": "rename_table", "method": "POST", "path": "/v1/{prefix}/tables/rename", "rule": "deny"},
    {"id": "rename_view", "method": "POST", "path": "/v1/{prefix}/views/rename", "rule": "deny"},
    {"id": "commit_transaction", "method": "POST", "path": "/v1/{prefix}/transactions/commit", "rule": "commit_transaction"},
    {"id": "list_namespaces", "method": "GET", "path": "/v1/{prefix}/namespaces", "rule": "filter_namespaces"},
    {"id": "create_namespace", "method": "POST", "path": "/v1/{prefix}/namespaces", "rule": "create_namespace"},
    {"id": "load_namespace", "method": "GET", "path": "/v1/{prefix}/namespaces/{namespace}", "rule": "granted_namespace"},
    {"id": "head_namespace", "method": "HEAD", "path": "/v1/{prefix}/namespaces/{namespace}", "rule": "granted_namespace"},
    {"id": "drop_namespace", "method": "DELETE", "path": "/v1/{prefix}/namespaces/{namespace}", "rule": "deny"},
    {"id": "update_namespace_properties", "method": "POST", "path": "/v1/{prefix}/namespaces/{namespace}/properties", "rule": "deny"},
    {"id": "register_table", "method": "POST", "path": "/v1/{prefix}/namespaces/{namespace}/register", "rule": "deny"},
    {"id": "list_tables", "method": "GET", "path": "/v1/{prefix}/namespaces/{namespace}/tables", "rule": "filter_tables"},
    {"id": "create_table", "method": "POST", "path": "/v1/{prefix}/namespaces/{namespace}/tables", "rule": "create_table"},
    {"id": "load_table", "method": "GET", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}", "rule": "read_or_write"},
    {"id": "head_table", "method": "HEAD", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}", "rule": "read_or_write"},
    {"id": "commit_table", "method": "POST", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}", "rule": "commit_table"},
    {"id": "drop_table", "method": "DELETE", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}", "rule": "deny"},
    {"id": "load_credentials", "method": "GET", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials", "rule": "read_or_write"},
    {"id": "report_metrics", "method": "POST", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics", "rule": "deny"},
    {"id": "plan_table_scan", "method": "POST", "path": "/v1/{prefix}/namespaces/{namespace}/tables/{table}/plan", "rule": "deny"},
]

FORBIDDEN_PROPS = {
    "location",
    "write.data.path",
    "write.metadata.path",
    "write.object-storage.path",
    "write.folder-storage.path",
}


def _validate_scope_tables(scope: Any) -> None:
    if not isinstance(scope, dict) or not isinstance(scope.get("warehouse"), str):
        raise ContractError("invalid_input")
    reads = scope.get("reads")
    writes = scope.get("writes")
    if not isinstance(reads, list) or not isinstance(writes, list):
        raise ContractError("invalid_input")
    if not all(isinstance(x, str) for x in reads) or not all(isinstance(x, str) for x in writes):
        raise ContractError("invalid_input")


def visible_namespaces(scope: dict[str, Any]) -> list[str]:
    """Return sorted list of namespaces accessible within scope warehouse."""
    _validate_scope_tables(scope)
    wh = scope["warehouse"]
    all_tables = list(scope["reads"]) + list(scope["writes"])
    ns_set = set()
    for t in all_tables:
        parts = t.split(".")
        if len(parts) == 3 and parts[0] == wh:
            ns_set.add(parts[1])
    return sorted(ns_set)


def visible_tables(scope: dict[str, Any], namespace: str) -> list[str]:
    """Return sorted list of table names accessible within scope warehouse and namespace."""
    if not isinstance(namespace, str):
        raise ContractError("invalid_input")
    _validate_scope_tables(scope)
    wh = scope["warehouse"]
    all_tables = list(scope["reads"]) + list(scope["writes"])
    tbl_set = set()
    for t in all_tables:
        parts = t.split(".")
        if len(parts) == 3 and parts[0] == wh and parts[1] == namespace:
            tbl_set.add(parts[2])
    return sorted(tbl_set)


def validate_storage_profile(profile: Any) -> None:
    """Validate storage profile structure and property keys."""
    if not isinstance(profile, dict):
        raise ContractError("storage_profile_schema")
    if set(profile.keys()) != {"kind", "properties"}:
        raise ContractError("storage_profile_schema")
    if profile["kind"] not in ("gcs", "s3"):
        raise ContractError("storage_profile_schema")
    props = profile["properties"]
    if not isinstance(props, dict):
        raise ContractError("storage_profile_schema")
    for k, v in props.items():
        if not isinstance(k, str) or not k.islower() or not STORAGE_KEY_PATTERN.fullmatch(k):
            raise ContractError("storage_profile_schema")
        if not isinstance(v, str):
            raise ContractError("storage_profile_schema")
        if k.lower() in STATIC_STORAGE_KEYS or k.lower() in VENDED_CREDENTIAL_KEYS:
            raise ContractError("storage_profile_schema")


def rewrite_storage_properties(
    props: Any,
    profile: Any,
    vended: bool = False,
) -> dict[str, str]:
    """Rewrite storage properties using the storage profile and vending permissions."""
    # 1. props not a dict of str -> str, or vended not a bool -> invalid_input
    if not isinstance(props, dict) or not isinstance(vended, bool):
        raise ContractError("invalid_input")
    for k, v in props.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise ContractError("invalid_input")

    # 2. validate_storage_profile
    validate_storage_profile(profile)

    # 3. keep props whose key starts with neither s3. nor gcs. (case-insensitive)
    # 4. if vended is true, also keep props whose key is in VENDED_CREDENTIAL_KEYS (case-insensitive, original spelling)
    result: dict[str, str] = {}
    for k, v in props.items():
        k_lower = k.lower()
        if not k_lower.startswith("s3.") and not k_lower.startswith("gcs."):
            result[k] = v
        elif vended and k_lower in VENDED_CREDENTIAL_KEYS:
            result[k] = v

    # 5. finally updated with profile["properties"] (profile wins)
    result.update(profile["properties"])
    return result


def _percent_decode_segment(seg: str) -> str:
    raw_bytes = bytearray()
    i = 0
    n = len(seg)
    while i < n:
        c = seg[i]
        if c == "%":
            if i + 2 >= n:
                raise ValueError("incomplete percent escape")
            hex_digits = seg[i + 1 : i + 3]
            if not all(ch in "0123456789abcdefABCDEF" for ch in hex_digits):
                raise ValueError("invalid hex in percent escape")
            b = int(hex_digits, 16)
            raw_bytes.append(b)
            i += 3
        else:
            raw_bytes.extend(c.encode("utf-8"))
            i += 1
    return raw_bytes.decode("utf-8")


def _check_updates(updates: Any) -> str | None:
    """Validate update operations for location / forbidden properties violations."""
    if not isinstance(updates, list):
        return "invalid_body"
    for u in updates:
        if not isinstance(u, dict):
            return "invalid_body"
        action = u.get("action")
        if action == "set-location":
            return "forbidden_location"
        if action == "set-properties":
            u_dict = u.get("updates")
            if isinstance(u_dict, dict) and any(k in FORBIDDEN_PROPS for k in u_dict):
                return "forbidden_location"
    return None


def evaluate(request: dict[str, Any], scope: dict[str, Any]) -> dict[str, Any]:
    """Evaluate an incoming Iceberg proxy request against scope and matrix rules."""
    if not isinstance(request, dict) or not isinstance(scope, dict):
        raise ContractError("invalid_input")

    req_keys = {"method", "path", "query", "body"}
    if not req_keys.issubset(request.keys()):
        raise ContractError("invalid_input")

    path = request["path"]
    method = request["method"]
    query = request["query"]

    if not isinstance(path, str) or not isinstance(method, str) or not isinstance(query, dict):
        raise ContractError("invalid_input")
    for qk, qv in query.items():
        if not isinstance(qk, str) or not isinstance(qv, str):
            raise ContractError("invalid_input")

    scope_keys = {"warehouse", "prefix", "reads", "writes", "create_namespaces"}
    if not scope_keys.issubset(scope.keys()):
        raise ContractError("invalid_input")

    wh = scope["warehouse"]
    prefix = scope["prefix"]
    reads = scope["reads"]
    writes = scope["writes"]
    create_ns = scope["create_namespaces"]

    if (
        not isinstance(wh, str)
        or not isinstance(prefix, str)
        or not isinstance(reads, list)
        or not isinstance(writes, list)
        or not isinstance(create_ns, list)
        or not all(isinstance(x, str) for x in reads)
        or not all(isinstance(x, str) for x in writes)
        or not all(isinstance(x, str) for x in create_ns)
    ):
        raise ContractError("invalid_input")

    # Step 1: Path parsing and validation
    if not isinstance(path, str) or not path.startswith("/"):
        return {
            "endpoint": None,
            "decision": "deny",
            "reason": "invalid_path",
            "access": None,
        }

    raw_segments = path[1:].split("/")
    decoded_segments: list[str] = []
    for raw_seg in raw_segments:
        try:
            dec = _percent_decode_segment(raw_seg)
        except Exception:
            return {
                "endpoint": None,
                "decision": "deny",
                "reason": "invalid_path",
                "access": None,
            }
        if dec == "" or dec in (".", "..") or "/" in dec:
            return {
                "endpoint": None,
                "decision": "deny",
                "reason": "invalid_path",
                "access": None,
            }
        decoded_segments.append(dec)

    # Step 2: Match against matrix rows
    matched_row: dict[str, Any] | None = None
    bound_params: dict[str, str] = {}

    for row in MATRIX:
        if row["method"] != method:
            continue
        pat_segments = row["path"][1:].split("/")
        if len(pat_segments) != len(decoded_segments):
            continue

        match = True
        params: dict[str, str] = {}
        for p_seg, d_seg in zip(pat_segments, decoded_segments):
            if p_seg.startswith("{") and p_seg.endswith("}"):
                params[p_seg[1:-1]] = d_seg
            elif p_seg != d_seg:
                match = False
                break

        if match:
            matched_row = row
            bound_params = params
            break

    if matched_row is None:
        return {
            "endpoint": None,
            "decision": "deny",
            "reason": "endpoint_denied",
            "access": None,
        }

    eid = matched_row["id"]
    rule = matched_row["rule"]

    # Step 3: Rule deny
    if rule == "deny":
        return {
            "endpoint": eid,
            "decision": "deny",
            "reason": "endpoint_denied",
            "access": None,
        }

    # Step 4: Bound prefix
    if "prefix" in bound_params and bound_params["prefix"] != scope.get("prefix"):
        return {
            "endpoint": eid,
            "decision": "deny",
            "reason": "wrong_prefix",
            "access": None,
        }

    # Step 5: Bound namespace containing U+001F
    if "namespace" in bound_params and "\x1f" in bound_params["namespace"]:
        return {
            "endpoint": eid,
            "decision": "deny",
            "reason": "nested_namespace_unsupported",
            "access": None,
        }

    # Step 6: Rule handler
    wh = scope["warehouse"]
    query = request.get("query") or {}
    body = request.get("body")

    if rule == "config":
        query_wh = query.get("warehouse")
        if query_wh is None or query_wh == wh:
            return {"endpoint": eid, "decision": "allow", "reason": None, "access": None}
        return {"endpoint": eid, "decision": "deny", "reason": "wrong_warehouse", "access": None}

    if rule == "filter_namespaces":
        if "parent" in query:
            return {"endpoint": eid, "decision": "deny", "reason": "nested_namespace_unsupported", "access": None}
        return {"endpoint": eid, "decision": "filter", "reason": None, "access": None}

    if rule == "create_namespace":
        if not isinstance(body, dict):
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        ns_list = body.get("namespace")
        if not isinstance(ns_list, list) or len(ns_list) == 0 or not all(isinstance(x, str) for x in ns_list):
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        if len(ns_list) != 1:
            return {"endpoint": eid, "decision": "deny", "reason": "nested_namespace_unsupported", "access": None}
        props = body.get("properties")
        if isinstance(props, dict) and "location" in props:
            return {"endpoint": eid, "decision": "deny", "reason": "forbidden_location", "access": None}
        ns_name = ns_list[0]
        if ns_name in scope.get("create_namespaces", []):
            return {"endpoint": eid, "decision": "allow", "reason": None, "access": "write"}
        return {"endpoint": eid, "decision": "deny", "reason": "namespace_not_creatable", "access": None}

    if rule == "granted_namespace":
        ns = bound_params["namespace"]
        if ns in visible_namespaces(scope):
            return {"endpoint": eid, "decision": "allow", "reason": None, "access": None}
        return {"endpoint": eid, "decision": "deny", "reason": "namespace_not_granted", "access": None}

    if rule == "filter_tables":
        ns = bound_params["namespace"]
        if ns in visible_namespaces(scope):
            return {"endpoint": eid, "decision": "filter", "reason": None, "access": None}
        return {"endpoint": eid, "decision": "deny", "reason": "namespace_not_granted", "access": None}

    if rule == "read_or_write":
        ns = bound_params["namespace"]
        name = bound_params["table"]
        t = f"{wh}.{ns}.{name}"
        if t in scope.get("writes", []):
            return {"endpoint": eid, "decision": "allow", "reason": None, "access": "write"}
        if t in scope.get("reads", []):
            return {"endpoint": eid, "decision": "allow", "reason": None, "access": "read"}
        return {"endpoint": eid, "decision": "deny", "reason": "table_not_granted", "access": None}

    if rule == "create_table":
        if not isinstance(body, dict):
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        name = body.get("name")
        if not isinstance(name, str) or len(name) == 0:
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        ns = bound_params["namespace"]
        t = f"{wh}.{ns}.{name}"
        if t not in scope.get("writes", []):
            return {"endpoint": eid, "decision": "deny", "reason": "table_not_writable", "access": None}
        if "location" in body and body["location"] is not None:
            return {"endpoint": eid, "decision": "deny", "reason": "forbidden_location", "access": None}
        props = body.get("properties")
        if isinstance(props, dict) and any(k in FORBIDDEN_PROPS for k in props):
            return {"endpoint": eid, "decision": "deny", "reason": "forbidden_location", "access": None}
        return {"endpoint": eid, "decision": "allow", "reason": None, "access": "write"}

    if rule == "commit_table":
        ns = bound_params["namespace"]
        name = bound_params["table"]
        t = f"{wh}.{ns}.{name}"
        if t not in scope.get("writes", []):
            return {"endpoint": eid, "decision": "deny", "reason": "table_not_writable", "access": None}
        if not isinstance(body, dict):
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        if "identifier" in body:
            ident = body["identifier"]
            if ident != {"namespace": [ns], "name": name}:
                return {"endpoint": eid, "decision": "deny", "reason": "identifier_mismatch", "access": None}
        updates = body["updates"] if "updates" in body else []
        err = _check_updates(updates)
        if err:
            return {"endpoint": eid, "decision": "deny", "reason": err, "access": None}
        return {"endpoint": eid, "decision": "allow", "reason": None, "access": "write"}

    if rule == "commit_transaction":
        if not isinstance(body, dict):
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        if "table-changes" not in body:
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        changes = body["table-changes"]
        if not isinstance(changes, list) or len(changes) == 0:
            return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
        for change in changes:
            if not isinstance(change, dict):
                return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
            if "identifier" not in change:
                return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
            ident = change["identifier"]
            if not isinstance(ident, dict):
                return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
            if "namespace" not in ident or "name" not in ident:
                return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
            c_ns = ident["namespace"]
            c_name = ident["name"]
            if (
                not isinstance(c_ns, list)
                or len(c_ns) == 0
                or not all(isinstance(x, str) for x in c_ns)
                or not isinstance(c_name, str)
            ):
                return {"endpoint": eid, "decision": "deny", "reason": "invalid_body", "access": None}
            if len(c_ns) != 1:
                return {
                    "endpoint": eid,
                    "decision": "deny",
                    "reason": "nested_namespace_unsupported",
                    "access": None,
                }
            t_c = f"{wh}.{c_ns[0]}.{c_name}"
            if t_c not in scope.get("writes", []):
                return {"endpoint": eid, "decision": "deny", "reason": "table_not_writable", "access": None}
            updates = change["updates"] if "updates" in change else []
            err = _check_updates(updates)
            if err:
                return {"endpoint": eid, "decision": "deny", "reason": err, "access": None}
        return {"endpoint": eid, "decision": "allow", "reason": None, "access": "write"}

    return {
        "endpoint": None,
        "decision": "deny",
        "reason": "endpoint_denied",
        "access": None,
    }
