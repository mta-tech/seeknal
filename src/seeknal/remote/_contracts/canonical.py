"""Canonical JSON serialization and strict parsing."""

import hashlib
import json
from typing import Any

from .errors import ContractError

_MIN_INT = -(2**53 - 1)
_MAX_INT = 2**53 - 1
MAX_DEPTH = 64


def _check_depth_scan(text: str) -> None:
    depth = 0
    in_string = False
    escape = False
    for c in text:
        if in_string:
            if escape:
                escape = False
            elif c == "\\":
                escape = True
            elif c == '"':
                in_string = False
        else:
            if c == '"':
                in_string = True
            elif c in ("[", "{"):
                depth += 1
                if depth > MAX_DEPTH:
                    raise ContractError("too_deep")
            elif c in ("]", "}"):
                depth -= 1


def _check_domain(root: Any) -> None:
    stack = [(root, 0)]
    while stack:
        value, depth = stack.pop()
        if depth > MAX_DEPTH:
            raise ContractError("too_deep")
        if value is None or isinstance(value, bool):
            continue
        if isinstance(value, int):
            if not (_MIN_INT <= value <= _MAX_INT):
                raise ContractError("integer_out_of_range")
            continue
        if isinstance(value, float):
            raise ContractError("float_not_allowed")
        if isinstance(value, str):
            if any(0xD800 <= ord(c) <= 0xDFFF for c in value):
                raise ContractError("invalid_string")
            continue
        if isinstance(value, list):
            new_depth = depth + 1
            if new_depth > MAX_DEPTH:
                raise ContractError("too_deep")
            for item in reversed(value):
                stack.append((item, new_depth))
            continue
        if isinstance(value, dict):
            new_depth = depth + 1
            if new_depth > MAX_DEPTH:
                raise ContractError("too_deep")
            for k in value.keys():
                if not isinstance(k, str):
                    raise ContractError("non_string_key")
                if any(0xD800 <= ord(c) <= 0xDFFF for c in k):
                    raise ContractError("invalid_string")
            for v in reversed(list(value.values())):
                stack.append((v, new_depth))
            continue
        raise ContractError("unsupported_type")


def sha256_hex(data: bytes) -> str:
    """Compute 64-character lowercase hexadecimal SHA-256 digest."""
    if not isinstance(data, (bytes, bytearray)):
        raise ContractError("unsupported_type")
    return hashlib.sha256(data).hexdigest()


def canonical_json(value: Any) -> bytes:
    """Serialize value to canonical JSON UTF-8 bytes."""
    _check_domain(value)
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def canonical_sha256(value: Any) -> str:
    """Compute sha256 hex digest of canonical JSON serialization."""
    return sha256_hex(canonical_json(value))


def _pairs_hook(pairs: list[tuple[Any, Any]]) -> dict[Any, Any]:
    res: dict[Any, Any] = {}
    for k, v in pairs:
        if k in res:
            raise ContractError("duplicate_key")
        res[k] = v
    return res


def _parse_float(s: str) -> None:
    raise ContractError("float_not_allowed")


def _parse_int(s: str) -> int:
    digits = s[1:] if s.startswith("-") else s
    if len(digits) > 16:
        raise ContractError("integer_out_of_range")
    n = int(s)
    if not (_MIN_INT <= n <= _MAX_INT):
        raise ContractError("integer_out_of_range")
    return n


def _parse_constant(s: str) -> None:
    raise ContractError("invalid_json")


def loads_strict(data: bytes | str) -> Any:
    """Parse JSON with strict domain, syntax, and encoding checks."""
    try:
        if isinstance(data, (bytes, bytearray)):
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError as e:
                raise ContractError("invalid_utf8", str(e)) from e
        elif isinstance(data, str):
            text = data
        else:
            raise ContractError("invalid_utf8")

        _check_depth_scan(text)

        try:
            parsed = json.loads(
                text,
                object_pairs_hook=_pairs_hook,
                parse_float=_parse_float,
                parse_int=_parse_int,
                parse_constant=_parse_constant,
            )
        except json.JSONDecodeError as e:
            raise ContractError("invalid_json", str(e)) from e

        _check_domain(parsed)
        return parsed
    except ContractError:
        raise
    except Exception as e:
        raise ContractError("invalid_json", str(e)) from e
