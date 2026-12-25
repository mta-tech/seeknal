"""Release binding parsing, formatting, and verification."""

import re
from typing import Any

from .errors import ContractError
from .run_options import run_options_sha256

REL_PATTERN = re.compile(r"^(?:adhoc|[a-z0-9](?:[a-z0-9-]*[a-z0-9])?-v[1-9][0-9]*)$")
HEX64_PATTERN = re.compile(r"^[0-9a-f]{64}$")


def _validate_rel(rel: Any) -> None:
    if (
        not isinstance(rel, str)
        or len(rel) < 1
        or len(rel) > 63
        or not REL_PATTERN.fullmatch(rel)
    ):
        raise ContractError("release_invalid")


def _validate_hex64(val: Any) -> None:
    if not isinstance(val, str) or not HEX64_PATTERN.fullmatch(val):
        raise ContractError("release_invalid")


def format_release(rel: str, bundle_sha256: str, run_options_sha256: str) -> str:
    """Format release binding string <rel>:<bundle_sha256>:<run_options_sha256>."""
    _validate_rel(rel)
    _validate_hex64(bundle_sha256)
    _validate_hex64(run_options_sha256)
    return f"{rel}:{bundle_sha256}:{run_options_sha256}"


def parse_release(s: str) -> tuple[str, str, str]:
    """Parse release binding string from the right with s.rsplit(':', 2)."""
    if not isinstance(s, str):
        raise ContractError("release_invalid")
    parts = s.rsplit(":", 2)
    if len(parts) != 3:
        raise ContractError("release_invalid")
    rel, bundle_sha256, run_options_sha256 = parts
    _validate_rel(rel)
    _validate_hex64(bundle_sha256)
    _validate_hex64(run_options_sha256)
    return rel, bundle_sha256, run_options_sha256


def check_release_binding(
    release: str,
    bundle_sha256: str,
    run_options: dict[str, Any],
) -> None:
    """Verify release binding matches expected bundle hash and run options."""
    rel, b_sha, ro_sha = parse_release(release)
    actual_ro_sha = run_options_sha256(run_options)
    if b_sha != bundle_sha256 or ro_sha != actual_ro_sha:
        raise ContractError("binding_mismatch")
