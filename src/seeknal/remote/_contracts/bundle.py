"""Bundle manifest construction, validation, and hashing."""

import re
from typing import Any

from .canonical import canonical_json, canonical_sha256
from .errors import ContractError
from .paths import case_key, classify_bundle_path, deny_reason, validate_bundle_path

PROJECT_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")
HEX64_PATTERN = re.compile(r"^[0-9a-f]{64}$")

# Maximum compression ratio enforced by streaming ingest, not by validate_manifest
MAX_COMPRESSION_RATIO = 20

DEFAULT_LIMITS = {
    "max_files": 2000,
    "max_file_bytes": 1048576,
    "max_total_bytes": 20971520,
}


def normalize_mode(mode: Any) -> str:
    """Normalize file mode to '0644' or '0755'."""
    if isinstance(mode, str):
        if mode in ("0644", "0755"):
            return mode
        raise ContractError("manifest_schema")
    if isinstance(mode, int) and not isinstance(mode, bool):
        if mode < 0:
            raise ContractError("manifest_schema")
        file_type = mode & 0o170000
        if file_type not in (0, 0o100000):
            raise ContractError("not_regular_file")
        if mode & 0o7000:
            raise ContractError("special_mode_bits")
        return "0755" if (mode & 0o111) else "0644"
    raise ContractError("manifest_schema")


def _resolve_limits(limits: Any = None) -> dict[str, int]:
    if limits is None:
        return dict(DEFAULT_LIMITS)
    if not isinstance(limits, dict):
        raise ContractError("limits_invalid")
    allowed_keys = {"max_files", "max_file_bytes", "max_total_bytes"}
    for k, v in limits.items():
        if k not in allowed_keys:
            raise ContractError("limits_invalid")
        if not isinstance(v, int) or isinstance(v, bool) or not (0 <= v <= 9007199254740991):
            raise ContractError("limits_invalid")
    merged = dict(DEFAULT_LIMITS)
    merged.update(limits)
    return merged


def validate_manifest(manifest: Any, limits: Any = DEFAULT_LIMITS) -> None:
    """Validate bundle manifest structure, paths, and size limits."""
    lim = _resolve_limits(limits)

    # 1. Structure / types / patterns / schema value / exact keys
    if not isinstance(manifest, dict):
        raise ContractError("manifest_schema")
    if set(manifest.keys()) != {"schema", "project", "files"}:
        raise ContractError("manifest_schema")
    if manifest["schema"] != "seeknal.bundle/v1":
        raise ContractError("manifest_schema")

    project = manifest["project"]
    if not isinstance(project, str) or not PROJECT_PATTERN.fullmatch(project):
        raise ContractError("manifest_schema")

    files = manifest["files"]
    if not isinstance(files, list):
        raise ContractError("manifest_schema")

    for f in files:
        if not isinstance(f, dict):
            raise ContractError("manifest_schema")
        if set(f.keys()) != {"path", "sha256", "size", "mode"}:
            raise ContractError("manifest_schema")
        if not isinstance(f["path"], str):
            raise ContractError("manifest_schema")
        if not isinstance(f["sha256"], str) or not HEX64_PATTERN.fullmatch(f["sha256"]):
            raise ContractError("manifest_schema")
        size = f["size"]
        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise ContractError("manifest_schema")
        if f["mode"] not in ("0644", "0755"):
            raise ContractError("manifest_schema")

    # 2. Files count limit
    max_files = lim["max_files"]
    if len(files) > max_files:
        raise ContractError("too_many_files")

    # 3. For each file in array order: path rules, allow rule, file size limit
    max_file_bytes = lim["max_file_bytes"]
    for f in files:
        path = f["path"]
        validate_bundle_path(path)
        if deny_reason(path) == "data_file":
            raise ContractError("data_file_not_allowed")
        if classify_bundle_path(path) != "allow":
            raise ContractError("path_not_allowed")
        if f["size"] > max_file_bytes:
            raise ContractError("file_too_large")

    # 4. Duplicate paths
    seen_paths = set()
    for f in files:
        path = f["path"]
        if path in seen_paths:
            raise ContractError("duplicate_path")
        seen_paths.add(path)

    # 5. Paths sorted strictly increasing by Unicode code point
    for i in range(len(files) - 1):
        if files[i]["path"] >= files[i + 1]["path"]:
            raise ContractError("files_unsorted")

    # 6. Case collisions
    seen_cases = set()
    for f in files:
        ck = case_key(f["path"])
        if ck in seen_cases:
            raise ContractError("case_collision")
        seen_cases.add(ck)

    # 7. Total bundle size limit
    max_total_bytes = lim["max_total_bytes"]
    if sum(f["size"] for f in files) > max_total_bytes:
        raise ContractError("bundle_too_large")


def build_manifest(
    project: str,
    files: list[dict[str, Any]],
    limits: Any = DEFAULT_LIMITS,
) -> dict[str, Any]:
    """Build, normalize, sort, and validate a bundle manifest."""
    lim = _resolve_limits(limits)
    if not isinstance(files, list):
        raise ContractError("manifest_schema")

    normalized_files: list[dict[str, Any]] = []
    for f in files:
        if not isinstance(f, dict):
            raise ContractError("manifest_schema")
        if set(f.keys()) != {"path", "sha256", "size", "mode"}:
            raise ContractError("manifest_schema")
        if not isinstance(f["path"], str):
            raise ContractError("manifest_schema")
        mode = normalize_mode(f["mode"])
        normalized_files.append({
            "path": f["path"],
            "sha256": f["sha256"],
            "size": f["size"],
            "mode": mode,
        })

    normalized_files.sort(key=lambda item: item["path"])
    manifest = {
        "files": normalized_files,
        "project": project,
        "schema": "seeknal.bundle/v1",
    }
    validate_manifest(manifest, limits=lim)
    return manifest


def manifest_bytes(manifest: dict[str, Any]) -> bytes:
    """Return canonical JSON bytes of manifest."""
    return canonical_json(manifest)


def bundle_sha256(manifest: dict[str, Any]) -> str:
    """Compute 64-character lowercase hexadecimal SHA-256 digest of manifest."""
    return canonical_sha256(manifest)
