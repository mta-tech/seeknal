"""Runtime container event line validation, storage, and merging."""

import re
from typing import Any

from .canonical import canonical_json
from .errors import ContractError

HEX64_PATTERN = re.compile(r"^[0-9a-f]{64}$")
ULID_PATTERN = re.compile(r"^[0-7][0-9A-HJKMNP-TV-Z]{25}$")
UUID4_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
TS_PATTERN = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z$")
NODE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.:-]{1,256}$")

_ALLOWED_SOURCES = {
    "bundle_verified": {"init"},
    "deps_resolved": {"init"},
    "log": {"init", "supervisor", "controller"},
    "run_start": {"supervisor"},
    "plan_verified": {"supervisor"},
    "node_start": {"supervisor"},
    "node_log": {"supervisor"},
    "node_end": {"supervisor"},
    "lineage_sent": {"supervisor"},
    "state_saved": {"supervisor"},
    "run_end": {"supervisor"},
    "events_gap": {"controller"},
}

_COMMON_KEYS = {"src_seq", "ts", "run_id", "src", "type"}


def validate_event_line(line: Any) -> None:
    """Validate single event line schema, source permissions, and byte length."""
    if not isinstance(line, dict):
        raise ContractError("event_schema")

    # Check common fields existence
    if not _COMMON_KEYS.issubset(line.keys()):
        raise ContractError("event_schema")

    src_seq = line["src_seq"]
    if not isinstance(src_seq, int) or isinstance(src_seq, bool) or not (1 <= src_seq <= 9007199254740991):
        raise ContractError("event_schema")

    ts = line["ts"]
    if not isinstance(ts, str) or not TS_PATTERN.fullmatch(ts):
        raise ContractError("event_schema")

    run_id = line["run_id"]
    if not isinstance(run_id, str) or not ULID_PATTERN.fullmatch(run_id):
        raise ContractError("event_schema")

    src = line["src"]
    if not isinstance(src, str) or src not in ("init", "supervisor", "controller"):
        raise ContractError("event_schema")

    ev_type = line["type"]
    if not isinstance(ev_type, str) or ev_type not in _ALLOWED_SOURCES:
        raise ContractError("event_schema")

    # Type specific field checks
    if ev_type == "bundle_verified":
        if set(line.keys()) != _COMMON_KEYS | {"bundle_sha256", "files"}:
            raise ContractError("event_schema")
        if not isinstance(line["bundle_sha256"], str) or not HEX64_PATTERN.fullmatch(line["bundle_sha256"]):
            raise ContractError("event_schema")
        files = line["files"]
        if not isinstance(files, int) or isinstance(files, bool) or not (0 <= files <= 9007199254740991):
            raise ContractError("event_schema")

    elif ev_type == "deps_resolved":
        if set(line.keys()) != _COMMON_KEYS | {"lock_set_sha256", "scripts"}:
            raise ContractError("event_schema")
        if not isinstance(line["lock_set_sha256"], str) or not HEX64_PATTERN.fullmatch(line["lock_set_sha256"]):
            raise ContractError("event_schema")
        scripts = line["scripts"]
        if not isinstance(scripts, int) or isinstance(scripts, bool) or not (0 <= scripts <= 9007199254740991):
            raise ContractError("event_schema")

    elif ev_type == "log":
        if set(line.keys()) != _COMMON_KEYS | {"level", "msg"}:
            raise ContractError("event_schema")
        if line["level"] not in ("debug", "info", "warning", "error"):
            raise ContractError("event_schema")
        if not isinstance(line["msg"], str):
            raise ContractError("event_schema")

    elif ev_type == "run_start":
        if set(line.keys()) != _COMMON_KEYS | {"grant_jti", "plan_sha256", "bundle_sha256", "run_options_sha256"}:
            raise ContractError("event_schema")
        if not isinstance(line["grant_jti"], str) or not UUID4_PATTERN.fullmatch(line["grant_jti"]):
            raise ContractError("event_schema")
        for h_key in ("plan_sha256", "bundle_sha256", "run_options_sha256"):
            if not isinstance(line[h_key], str) or not HEX64_PATTERN.fullmatch(line[h_key]):
                raise ContractError("event_schema")

    elif ev_type == "plan_verified":
        if set(line.keys()) != _COMMON_KEYS | {"plan_sha256"}:
            raise ContractError("event_schema")
        if not isinstance(line["plan_sha256"], str) or not HEX64_PATTERN.fullmatch(line["plan_sha256"]):
            raise ContractError("event_schema")

    elif ev_type == "node_start":
        if set(line.keys()) != _COMMON_KEYS | {"node_id"}:
            raise ContractError("event_schema")
        if not isinstance(line["node_id"], str) or not NODE_ID_PATTERN.fullmatch(line["node_id"]):
            raise ContractError("event_schema")

    elif ev_type == "node_log":
        if set(line.keys()) != _COMMON_KEYS | {"node_id", "level", "msg"}:
            raise ContractError("event_schema")
        if not isinstance(line["node_id"], str) or not NODE_ID_PATTERN.fullmatch(line["node_id"]):
            raise ContractError("event_schema")
        if line["level"] not in ("debug", "info", "warning", "error"):
            raise ContractError("event_schema")
        if not isinstance(line["msg"], str):
            raise ContractError("event_schema")

    elif ev_type == "node_end":
        if set(line.keys()) != _COMMON_KEYS | {"node_id", "status", "duration_ms", "error"}:
            raise ContractError("event_schema")
        if not isinstance(line["node_id"], str) or not NODE_ID_PATTERN.fullmatch(line["node_id"]):
            raise ContractError("event_schema")
        if line["status"] not in ("succeeded", "failed", "skipped", "cancelled"):
            raise ContractError("event_schema")
        duration = line["duration_ms"]
        if not isinstance(duration, int) or isinstance(duration, bool) or not (0 <= duration <= 9007199254740991):
            raise ContractError("event_schema")
        err = line["error"]
        if err is not None and not isinstance(err, str):
            raise ContractError("event_schema")

    elif ev_type == "lineage_sent":
        if set(line.keys()) != _COMMON_KEYS | {"node_id", "event_type"}:
            raise ContractError("event_schema")
        nid = line["node_id"]
        if nid is not None and (not isinstance(nid, str) or not NODE_ID_PATTERN.fullmatch(nid)):
            raise ContractError("event_schema")
        if line["event_type"] not in ("START", "COMPLETE", "FAIL", "ABORT"):
            raise ContractError("event_schema")

    elif ev_type == "state_saved":
        if set(line.keys()) != _COMMON_KEYS | {"etag"}:
            raise ContractError("event_schema")
        etag = line["etag"]
        if not isinstance(etag, str) or not (1 <= len(etag) <= 256):
            raise ContractError("event_schema")

    elif ev_type == "run_end":
        if set(line.keys()) != _COMMON_KEYS | {"status", "reason"}:
            raise ContractError("event_schema")
        if line["status"] not in ("succeeded", "failed", "cancelled", "denied"):
            raise ContractError("event_schema")
        reason = line["reason"]
        if reason is not None and not isinstance(reason, str):
            raise ContractError("event_schema")

    elif ev_type == "events_gap":
        if set(line.keys()) != _COMMON_KEYS | {"from_ts", "to_ts", "reason"}:
            raise ContractError("event_schema")
        if not isinstance(line["from_ts"], str) or not TS_PATTERN.fullmatch(line["from_ts"]):
            raise ContractError("event_schema")
        if not isinstance(line["to_ts"], str) or not TS_PATTERN.fullmatch(line["to_ts"]):
            raise ContractError("event_schema")
        if not isinstance(line["reason"], str):
            raise ContractError("event_schema")

    # Check 2: src allowed for type
    if src not in _ALLOWED_SOURCES[ev_type]:
        raise ContractError("event_src_not_allowed")

    # Check 3: byte size limit
    try:
        c_bytes = canonical_json(line)
    except ContractError as e:
        if e.code in ("integer_out_of_range", "invalid_string", "float_not_allowed", "unsupported_type"):
            raise ContractError("event_schema", e.detail) from e
        raise
    if len(c_bytes) > 8192:
        raise ContractError("event_too_large")


def validate_stored_event(ev: Any) -> None:
    """Validate stored event including seq property and line schema."""
    if not isinstance(ev, dict):
        raise ContractError("event_schema")
    if "seq" not in ev:
        raise ContractError("event_schema")
    seq = ev["seq"]
    if not isinstance(seq, int) or isinstance(seq, bool) or not (1 <= seq <= 9007199254740991):
        raise ContractError("event_schema")

    line = {k: v for k, v in ev.items() if k != "seq"}
    validate_event_line(line)


def merge_events(
    existing: Any,
    incoming: Any,
) -> list[dict[str, Any]]:
    """Merge incoming event lines into existing stored events with deduplication."""
    if not isinstance(existing, list) or not isinstance(incoming, list):
        raise ContractError("invalid_input")
    for ev in existing:
        if not isinstance(ev, dict):
            raise ContractError("invalid_input")
        src = ev.get("src")
        if not isinstance(src, str):
            raise ContractError("invalid_input")
        src_seq = ev.get("src_seq")
        if not isinstance(src_seq, int) or isinstance(src_seq, bool):
            raise ContractError("invalid_input")
        seq = ev.get("seq")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            raise ContractError("invalid_input")
        run_id = ev.get("run_id")
        if not isinstance(run_id, str):
            raise ContractError("invalid_input")
    for line in incoming:
        if not isinstance(line, dict):
            raise ContractError("invalid_input")

    next_seq = max((ev["seq"] for ev in existing), default=0) + 1
    seen = {(ev["src"], ev["src_seq"]) for ev in existing}
    expected_run_id = (
        existing[0]["run_id"]
        if existing
        else (incoming[0].get("run_id") if incoming else None)
    )

    new_events: list[dict[str, Any]] = []
    for line in incoming:
        validate_event_line(line)
        if line["run_id"] != expected_run_id:
            raise ContractError("event_run_mismatch")

        key = (line["src"], line["src_seq"])
        if key in seen:
            continue

        stored_ev = {**line, "seq": next_seq}
        next_seq += 1
        seen.add(key)
        new_events.append(stored_ev)

    return new_events
