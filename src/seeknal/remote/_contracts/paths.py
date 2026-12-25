"""Bundle path validation and classification."""

import unicodedata

from .errors import ContractError

_DENIED_SEGMENTS = {".seeknal", ".venv", "__pycache__", ".git"}
_TOP_LEVEL_ALLOW = {"seeknal_project.yml", "pyproject.toml", "uv.lock", ".python-version"}
_ALLOWED_EXTENSIONS = (
    ".yml",
    ".yaml",
    ".py",
    ".sql",
    ".py.lock",
)
_DATA_EXTENSIONS = (
    ".csv",
    ".tsv",
    ".parquet",
    ".jsonl",
    ".avro",
    ".orc",
    ".xlsx",
)


def validate_bundle_path(path: str) -> None:
    """Validate relative bundle path according to strict contract rules."""
    if not isinstance(path, str) or path == "":
        raise ContractError("path_empty")
    for c in path:
        code = ord(c)
        if code < 0x20 or code == 0x7F or c == "\\" or (0xD800 <= code <= 0xDFFF):
            raise ContractError("path_invalid_char")
    if unicodedata.normalize("NFC", path) != path:
        raise ContractError("path_not_nfc")
    if path.startswith("/"):
        raise ContractError("path_absolute")
    segments = path.split("/")
    if any(seg == "" for seg in segments):
        raise ContractError("path_empty_segment")
    if any(seg in (".", "..") for seg in segments):
        raise ContractError("path_dot_segment")
    if len(path.encode("utf-8")) > 255:
        raise ContractError("path_too_long")
    if len(segments) > 16:
        raise ContractError("path_too_deep")


def case_key(path: str) -> str:
    """Compute case-insensitive collision key for bundle paths."""
    return path.lower()


def deny_reason(path: str) -> str | None:
    """Return 'data_file' (rule 8), 'forbidden_file' (rules 1-7), or None if not denied."""
    validate_bundle_path(path)
    lower_path = path.lower()
    lower_segments = lower_path.split("/")
    lower_basename = lower_segments[-1]

    # Rules 1-7: evaluated on lowercased path
    is_forbidden = (
        lower_basename == "profiles.yml"
        or lower_basename.startswith(".env")
        or lower_segments[0] == "target"
        or any(seg in _DENIED_SEGMENTS for seg in lower_segments)
        or ".duckdb" in lower_basename
        or lower_basename.endswith((".pem", ".key", ".p12"))
        or (lower_basename.startswith("id_") and ("." not in lower_basename or lower_basename.endswith(".pub")))
    )

    if is_forbidden:
        return "forbidden_file"

    # Rule 8: data files
    if lower_basename.endswith(_DATA_EXTENSIONS):
        return "data_file"

    return None


def classify_bundle_path(path: str) -> str:
    """Classify bundle path as 'allow', 'exclude', or 'deny'."""
    reason = deny_reason(path)
    if reason is not None:
        return "deny"

    # Allow rules (case-sensitive on original path)
    if path in _TOP_LEVEL_ALLOW:
        return "allow"
    segments = path.split("/")
    if segments[0] == "seeknal" and len(segments) >= 2:
        basename = segments[-1]
        if basename.endswith(_ALLOWED_EXTENSIONS):
            return "allow"

    return "exclude"
