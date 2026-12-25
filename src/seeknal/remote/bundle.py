"""Deterministic remote bundle builder and scanner for Seeknal."""

import ast
import errno
import fnmatch
import gzip
import hashlib
import io
import os
from pathlib import Path
import re
import stat
import sys
import tarfile
from typing import Any

import yaml

from seeknal.remote import WINDOWS_REMOTE_UNSUPPORTED_MESSAGE, is_windows_platform
from seeknal.remote._contracts.bundle import (
    PROJECT_PATTERN,
    _resolve_limits,
    build_manifest,
    bundle_sha256,
    manifest_bytes,
)
from seeknal.remote._contracts.errors import ContractError
from seeknal.remote._contracts.paths import (
    _TOP_LEVEL_ALLOW,
    classify_bundle_path,
    deny_reason,
    validate_bundle_path,
)

_SECRET_YAML_KEY_SUFFIXES = (
    "password",
    "passwd",
    "pass",
    "pwd",
    "secret",
    "token",
    "api_key",
    "private_key",
    "access_key",
    "secret_key",
    "client_secret",
    "credentials",
)
# Also secret when they end a key with no separator (dbPassword, pgpassword, apikey).
_SECRET_YAML_JOINED_SUFFIXES = (
    "password", "passwd", "apikey", "secret", "token", "secretkey", "privatekey", "accesskey",
)
# Secret key values may contain only env references without a non-empty literal default.
_SECRET_ENV_REF_TOKEN = (
    r"(?:"
    r"\$\{\w+:?\}"                  # ${VAR} or ${VAR:}
    r"|\$\w+"                       # $VAR
    r"|\{\{\s*env:\w+\s*\}\}"       # {{ env:VAR }} or {{env:VAR}}
    r")"
)
_SECRET_ENV_REF_ONLY_RE = re.compile(rf"^(?:{_SECRET_ENV_REF_TOKEN})+$")

# URL userinfo may contain Seeknal env references (including defaults) or format placeholders.
_URL_PLACEHOLDER_TOKEN = (
    r"(?:"
    r"\$\{\w+(?::[^}]{0,256})?\}"            # ${VAR} or ${VAR:default}
    r"|\$\w+"                               # $VAR
    r"|\{\{\s*env:\w+(?:\|[^}]{0,256})?\s*\}\}"  # {{ env:VAR }} or {{ env:VAR|default }}
    r"|%\(\w+\)s"                           # %(name)s
    r"|%s"                                  # %s
    r"|\{[^{}\s]*\}"                         # {name}, {}, {0!r}, {c.user}
    r"|<[^<>\s]*>"                          # <password> in documentation examples
    r")"
)
_URL_PLACEHOLDER_RE = re.compile(_URL_PLACEHOLDER_TOKEN)
# After placeholders are replaced, the URL authority runs from "://" to the first of these.
_URL_AUTHORITY_RE = re.compile(r"[^/\s'\"`]*")
_URL_SCHEME_CHARS = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+.-")
_NUMBER_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?$")
_PEM_HEADER_RAW_RE = re.compile(rb"-----BEGIN .*PRIVATE KEY-----")
_AWS_AKIA_RAW_RE = re.compile(rb"AKIA[0-9A-Z]{16}")
_GCP_SA_TYPE_RE = re.compile(r'\\{0,2}["\']type\\{0,2}["\']\s*:\s*\\{0,2}["\']service_account\\{0,2}["\']')
_GCP_SA_PK_RE = re.compile(r'\\{0,2}["\']private_key\\{0,2}["\']')


def _require_supported_platform() -> None:
    if is_windows_platform():
        raise BundleError("platform_unsupported", message=WINDOWS_REMOTE_UNSUPPORTED_MESSAGE)


def _is_secret_env_reference(value: str) -> bool:
    return bool(_SECRET_ENV_REF_ONLY_RE.fullmatch(value.strip()))


def _is_secret_yaml_key(key: str) -> bool:
    normalized = key.strip().lower().replace("-", "_")
    if normalized.endswith(_SECRET_YAML_JOINED_SUFFIXES):
        return True
    return any(
        normalized == suffix or normalized.endswith(f"_{suffix}")
        for suffix in _SECRET_YAML_KEY_SUFFIXES
    )


def _contains_url_credentials(value: str) -> bool:
    """Return True if a URL in *value* has a literal password (``scheme://user:pass@``).

    Placeholders are replaced by a NUL first, so a password made only of
    placeholders does not count. Linear in the length of *value*.
    """
    if "://" not in value:
        return False
    # A "placeholder" that holds a URL (a ${VAR:default} fallback DSN, JSON in a string)
    # is kept as text, so the URL inside it is still checked.
    text = _URL_PLACEHOLDER_RE.sub(lambda m: m.group(0) if "://" in m.group(0) else "\0", value)
    start = text.find("://")
    while start != -1:
        if start > 0 and text[start - 1] in _URL_SCHEME_CHARS:
            authority = _URL_AUTHORITY_RE.match(text, start + 3).group(0)
            userinfo, at, _host = authority.partition("@")
            _user, colon, password = userinfo.partition(":")
            if at and colon and password.replace("\0", ""):
                return True
        start = text.find("://", start + 3)
    return False


def _open_regular_readonly(path: Path) -> tuple[int, os.stat_result]:
    """Open *path* without following symlinks or blocking, ensuring it is a regular file."""
    flags = os.O_RDONLY | os.O_NONBLOCK
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, "Not a regular file")
    except Exception:
        os.close(fd)
        raise
    return fd, st


class BundleError(Exception):
    """Exception raised for bundle building errors."""

    def __init__(
        self,
        code: str,
        problems: list[dict[str, Any]] | None = None,
        message: str | None = None,
    ):
        self.code = code
        self.problems = list(problems) if problems is not None else []
        if message is None:
            if self.problems:
                parts = []
                for p in self.problems:
                    line_str = f":{p['line']}" if "line" in p else ""
                    hint_str = f" ({p['hint']})" if "hint" in p else ""
                    parts.append(f"{p['path']}{line_str}: {p['reason']}{hint_str}")
                message = f"{code}: {'; '.join(parts)}"
            else:
                message = code
        super().__init__(message)


def read_project_name(root: str | Path) -> str:
    """Read project name from seeknal_project.yml and validate against contract PROJECT pattern."""
    _require_supported_platform()
    root_path = Path(root)
    project_file = root_path / "seeknal_project.yml"

    # Check symlinks via lstat before reading project name
    try:
        st = os.lstat(project_file)
        if stat.S_ISLNK(st.st_mode):
            raise BundleError(
                "symlink_not_allowed",
                [{"path": "seeknal_project.yml", "reason": "symlink_not_allowed"}],
            )
        if not stat.S_ISREG(st.st_mode):
            raise BundleError(
                "not_regular_file",
                [{"path": "seeknal_project.yml", "reason": "not_regular_file"}],
            )
    except FileNotFoundError:
        raise BundleError("project_name_invalid")
    except OSError:
        raise BundleError("project_name_invalid")

    try:
        content = project_file.read_text(encoding="utf-8")
        doc = yaml.safe_load(content)
    except Exception:
        raise BundleError("project_name_invalid")
    if not isinstance(doc, dict):
        raise BundleError("project_name_invalid")
    name = doc.get("name")
    if not isinstance(name, str) or not PROJECT_PATTERN.fullmatch(name):
        raise BundleError("project_name_invalid")
    return name


def _load_seeknalignore(root: Path) -> list[str]:
    ignore_file = root / ".seeknalignore"
    try:
        st = os.lstat(ignore_file)
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise BundleError(
            "seeknalignore_invalid",
            [{"path": ".seeknalignore", "reason": "seeknalignore_invalid"}],
        ) from exc

    if stat.S_ISLNK(st.st_mode):
        raise BundleError(
            "symlink_not_allowed",
            [{"path": ".seeknalignore", "reason": "symlink_not_allowed"}],
        )
    if not stat.S_ISREG(st.st_mode):
        raise BundleError(
            "not_regular_file",
            [{"path": ".seeknalignore", "reason": "not_regular_file"}],
        )

    try:
        raw = ignore_file.read_bytes()
    except OSError as exc:
        raise BundleError(
            "seeknalignore_invalid",
            [{"path": ".seeknalignore", "reason": "seeknalignore_invalid"}],
        ) from exc

    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise BundleError(
            "seeknalignore_invalid",
            [{"path": ".seeknalignore", "reason": "seeknalignore_invalid"}],
        )

    patterns: list[str] = []
    for line in text.split("\n"):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        patterns.append(line)
    return patterns


def _matches_ignore(rel_path: str, pattern: str) -> bool:
    pat = pattern[2:] if pattern.startswith("./") else pattern
    if fnmatch.fnmatch(rel_path, pat):
        return True
    if pat.endswith("/"):
        if fnmatch.fnmatch(rel_path, pat + "*"):
            return True
    else:
        if fnmatch.fnmatch(rel_path, pat + "/*"):
            return True
    return False


def _is_in_allowed_area(rel_path: str) -> bool:
    if rel_path in _TOP_LEVEL_ALLOW:
        return True
    segments = rel_path.split("/")
    return segments[0] == "seeknal"


def _matches_deny_rule_text(rel_path: str) -> bool:
    lower_path = rel_path.lower()
    lower_segments = lower_path.split("/")
    lower_basename = lower_segments[-1]
    is_forbidden = (
        lower_basename == "profiles.yml"
        or lower_basename.startswith(".env")
        or lower_segments[0] == "target"
        or any(seg in {".seeknal", ".venv", "__pycache__", ".git"} for seg in lower_segments)
        or ".duckdb" in lower_basename
        or lower_basename.endswith((".pem", ".key", ".p12"))
        or (lower_basename.startswith("id_") and ("." not in lower_basename or lower_basename.endswith(".pub")))
    )
    if is_forbidden:
        return True
    data_exts = (".csv", ".tsv", ".parquet", ".jsonl", ".avro", ".orc", ".xlsx")
    return lower_basename.endswith(data_exts)


def collect(root: str | Path, limits: Any = None) -> list[dict[str, Any]]:
    """Walk root without following symlinks and return allowed file records.

    Reports all problem kinds in one BundleError using the code of the most severe kind:
    symlink_not_allowed > not_regular_file > bundle_denied.
    """
    _require_supported_platform()
    root_path = Path(root)
    if root_path.is_symlink():
        raise BundleError("symlink_not_allowed", [{"path": ".", "reason": "symlink_not_allowed"}])

    lim = _resolve_limits(limits)
    max_file_bytes = lim["max_file_bytes"]

    ignore_patterns = _load_seeknalignore(root_path)

    symlinks: list[dict[str, Any]] = []
    non_regular: list[dict[str, Any]] = []
    denied: list[dict[str, Any]] = []
    file_too_large_problems: list[dict[str, Any]] = []
    allowed_records: list[dict[str, Any]] = []
    pruned_counts: dict[str, int] = {}

    def _walk_dir(current_dir: Path, rel_dir: str) -> None:
        try:
            with os.scandir(current_dir) as it:
                entries = sorted(list(it), key=lambda e: e.name)
        except OSError:
            return

        for entry in entries:
            rel_path = f"{rel_dir}/{entry.name}" if rel_dir else entry.name
            lower_name = entry.name.lower()

            # D25 silent pruning rules:
            # 1. .git (dir or file), .venv, __pycache__ anywhere (case-insensitive)
            if lower_name in (".git", ".venv", "__pycache__"):
                norm_key = lower_name
                pruned_counts[norm_key] = pruned_counts.get(norm_key, 0) + 1
                continue

            # 2. target and .seeknal at top level only
            if not rel_dir and lower_name in ("target", ".seeknal"):
                norm_key = lower_name
                pruned_counts[norm_key] = pruned_counts.get(norm_key, 0) + 1
                continue

            # Check symlink
            if entry.is_symlink():
                symlinks.append({"path": rel_path, "reason": "symlink_not_allowed"})
                continue

            # Directory recursion
            if entry.is_dir():
                _walk_dir(Path(entry.path), rel_path)
                continue

            # Regular file handling
            if entry.is_file():
                in_allowed = _is_in_allowed_area(rel_path)
                matches_deny = _matches_deny_rule_text(rel_path)

                # Paths in excluded areas are ignored, even if validate_bundle_path fails
                if not in_allowed and not matches_deny:
                    continue

                # Validate bundle path contract rules
                try:
                    validate_bundle_path(rel_path)
                except ContractError as exc:
                    denied.append({"path": rel_path, "reason": exc.code})
                    continue

                dr = deny_reason(rel_path)
                if dr is not None:
                    prob: dict[str, Any] = {"path": rel_path, "reason": dr}
                    if dr == "data_file":
                        prob["hint"] = "load this into Iceberg or read it via a connection"
                    denied.append(prob)
                    continue

                cls = classify_bundle_path(rel_path)
                if cls == "allow":
                    if not any(_matches_ignore(rel_path, pat) for pat in ignore_patterns):
                        try:
                            fd, stat_res = _open_regular_readonly(Path(entry.path))
                        except OSError as exc:
                            if exc.errno == errno.ELOOP:
                                symlinks.append({"path": rel_path, "reason": "symlink_not_allowed"})
                            else:
                                non_regular.append({"path": rel_path, "reason": "not_regular_file"})
                            continue

                        if stat_res.st_size > max_file_bytes:
                            os.close(fd)
                            file_too_large_problems.append({"path": rel_path, "reason": "file_too_large"})
                            continue

                        hasher = hashlib.sha256()
                        bytes_read = 0
                        over_limit = False
                        with os.fdopen(fd, "rb") as f:
                            while True:
                                chunk = f.read(1024 * 1024)
                                if not chunk:
                                    break
                                bytes_read += len(chunk)
                                if bytes_read > max_file_bytes:
                                    file_too_large_problems.append({"path": rel_path, "reason": "file_too_large"})
                                    over_limit = True
                                    break
                                hasher.update(chunk)

                        if over_limit:
                            continue

                        allowed_records.append({
                            "path": rel_path,
                            "sha256": hasher.hexdigest(),
                            "size": bytes_read,
                            "mode": stat_res.st_mode,
                        })
                continue

            # Non-regular file (FIFO, socket, dev, etc.)
            non_regular.append({"path": rel_path, "reason": "not_regular_file"})

    _walk_dir(root_path, "")

    # Print D25 pruning summary to stderr if any pruned
    total_pruned = sum(pruned_counts.values())
    if total_pruned > 0:
        breakdown = ", ".join(f"{k} x{v}" for k, v in sorted(pruned_counts.items()))
        tree_word = "tree" if total_pruned == 1 else "trees"
        sys.stderr.write(f"seeknal: pruned {total_pruned} local-only {tree_word} ({breakdown})\n")

    # LOW 8: Combine all problems into one BundleError with severity precedence
    all_problems = symlinks + non_regular + denied
    if all_problems:
        if symlinks:
            code = "symlink_not_allowed"
        elif non_regular:
            code = "not_regular_file"
        else:
            code = "bundle_denied"
        all_problems.sort(key=lambda x: x["path"])
        raise BundleError(code, all_problems)

    if file_too_large_problems:
        if max_file_bytes % (1024 * 1024) == 0:
            limit_label = f"{max_file_bytes // (1024 * 1024)} MiB"
        else:
            limit_label = f"{max_file_bytes} bytes"
        for prob in file_too_large_problems:
            prob["hint"] = f"exceeds {limit_label} limit"
        file_too_large_problems.sort(key=lambda x: x["path"])
        raise BundleError("file_too_large", file_too_large_problems)

    allowed_records.sort(key=lambda x: x["path"])
    return allowed_records


def _scan_yaml_content(text: str, rel_path: str) -> list[dict[str, Any]]:
    problems: list[dict[str, Any]] = []
    try:
        docs = list(yaml.compose_all(text))
    except Exception:
        # Fallback to line-based regex if yaml is malformed
        for idx, line in enumerate(text.split("\n"), 1):
            if _contains_url_credentials(line):
                problems.append({
                    "path": rel_path,
                    "line": idx,
                    "reason": "secret_detected",
                    "hint": "value redacted",
                })
                continue
            match = re.match(r"""^\s*['"]?([A-Za-z0-9_-]+)['"]?\s*:\s*(\S.*)$""", line)
            if not match:
                continue
            key, val = match.group(1), match.group(2).strip()
            unquoted = val.strip("'\"")
            is_quoted = len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"')
            if _is_secret_yaml_key(key):
                if (
                    val
                    and val not in ("''", '""', "null", "~", "[]", "{}")
                    and not val.startswith("#")
                    and (is_quoted or (val.lower() not in ("true", "false") and not _NUMBER_RE.match(val)))
                    and not _is_secret_env_reference(unquoted)
                ):
                    problems.append({
                        "path": rel_path,
                        "line": idx,
                        "reason": "secret_detected",
                        "hint": "value redacted",
                    })
        return problems

    seen_nodes: set[tuple[int, bool]] = set()

    def walk(node: Any, *, inside_columns: bool = False) -> None:
        if node is None:
            return
        state_key = (id(node), inside_columns)
        if state_key in seen_nodes:
            return
        seen_nodes.add(state_key)

        if isinstance(node, yaml.ScalarNode):
            if node.tag == "tag:yaml.org,2002:str" and _contains_url_credentials(node.value):
                problems.append({
                    "path": rel_path,
                    "line": node.start_mark.line + 1,
                    "reason": "secret_detected",
                    "hint": "value redacted",
                })
            return

        if isinstance(node, yaml.MappingNode):
            for k, v in node.value:
                key_is_columns = False
                if isinstance(k, yaml.ScalarNode) and isinstance(k.value, str):
                    key_is_columns = k.value.strip().lower() == "columns"
                    if not inside_columns and _is_secret_yaml_key(k.value):
                        if (
                            isinstance(v, yaml.ScalarNode)
                            and v.tag == "tag:yaml.org,2002:str"
                            and v.value != ""
                            and not _is_secret_env_reference(v.value)
                        ):
                            problems.append({
                                "path": rel_path,
                                "line": k.start_mark.line + 1,
                                "reason": "secret_detected",
                                "hint": "value redacted",
                            })
                walk(k, inside_columns=False)
                walk(v, inside_columns=key_is_columns)
        elif isinstance(node, yaml.SequenceNode):
            for item in node.value:
                walk(item, inside_columns=False)

    for doc in docs:
        if doc is not None:
            walk(doc)

    return problems


def _scan_python_string_credentials(text: str, rel_path: str) -> list[dict[str, Any]]:
    problems: list[dict[str, Any]] = []
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return problems
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if _contains_url_credentials(node.value):
                problems.append({
                    "path": rel_path,
                    "line": getattr(node, "lineno", 1),
                    "reason": "secret_detected",
                    "hint": "value redacted",
                })
    return problems


def scan(root: str | Path, records: list[dict[str, Any]], limits: Any = None) -> list[dict[str, Any]]:
    """Scan allowed files for client secrets."""
    _require_supported_platform()
    root_path = Path(root)
    lim = _resolve_limits(limits)
    max_file_bytes = lim["max_file_bytes"]

    problems: list[dict[str, Any]] = []

    for rec in records:
        if rec["size"] > max_file_bytes:
            continue

        rel_path = rec["path"]
        file_path = root_path / rel_path

        # Open with O_NOFOLLOW | O_NONBLOCK and read at most size + 1 bytes
        flags = os.O_RDONLY | os.O_NONBLOCK
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW

        try:
            fd = os.open(file_path, flags)
        except OSError:
            raise BundleError(
                "bundle_changed_during_build",
                [{"path": rel_path, "reason": "bundle_changed_during_build"}],
            )

        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                os.close(fd)
                raise BundleError(
                    "bundle_changed_during_build",
                    [{"path": rel_path, "reason": "bundle_changed_during_build"}],
                )
            with os.fdopen(fd, "rb") as f_in:
                raw_bytes = f_in.read(rec["size"] + 1)
        except OSError:
            raise BundleError(
                "bundle_changed_during_build",
                [{"path": rel_path, "reason": "bundle_changed_during_build"}],
            )

        # LOW 9: Compare scanned bytes with record sha256 and size
        if len(raw_bytes) != rec["size"] or hashlib.sha256(raw_bytes).hexdigest() != rec["sha256"]:
            raise BundleError(
                "bundle_changed_during_build",
                [{"path": rel_path, "reason": "bundle_changed_during_build"}],
            )

        # LOW 6 & LOW 7: Scan PEM and AKIA patterns on raw bytes, counting \n only
        for m in _PEM_HEADER_RAW_RE.finditer(raw_bytes):
            line_no = raw_bytes[: m.start()].count(b"\n") + 1
            problems.append({
                "path": rel_path,
                "line": line_no,
                "reason": "secret_detected",
                "hint": "value redacted",
            })
        for m in _AWS_AKIA_RAW_RE.finditer(raw_bytes):
            line_no = raw_bytes[: m.start()].count(b"\n") + 1
            problems.append({
                "path": rel_path,
                "line": line_no,
                "reason": "secret_detected",
                "hint": "value redacted",
            })

        # Try UTF-8 decode for JSON / YAML scanning
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            continue

        lines = text.split("\n")

        # GCP service-account JSON with optional escaped quote support
        sa_line = None
        has_private_key = False
        for idx, line in enumerate(lines, 1):
            if _GCP_SA_TYPE_RE.search(line):
                sa_line = idx
            if _GCP_SA_PK_RE.search(line):
                has_private_key = True

        if sa_line is not None and has_private_key:
            problems.append({
                "path": rel_path,
                "line": sa_line,
                "reason": "secret_detected",
                "hint": "value redacted",
            })

        # YAML password/secret keys with non-empty literal scalar values
        if rel_path.lower().endswith((".yml", ".yaml")):
            yaml_problems = _scan_yaml_content(text, rel_path)
            problems.extend(yaml_problems)

        # Python string literals containing URL credentials (scheme://user:pass@)
        if rel_path.lower().endswith(".py"):
            problems.extend(_scan_python_string_credentials(text, rel_path))

    # Deduplicate and sort problems
    unique_problems: list[dict[str, Any]] = []
    seen = set()
    for p in problems:
        key = (p["path"], p.get("line"), p["reason"])
        if key not in seen:
            seen.add(key)
            unique_problems.append(p)

    unique_problems.sort(key=lambda x: (x["path"], x.get("line", 0)))

    if unique_problems:
        raise BundleError("secret_detected", unique_problems)

    return unique_problems


def build_manifest_for(root: str | Path, limits: Any = None) -> dict[str, Any]:
    """Collect allowed files, scan for secrets, and build validated bundle manifest."""
    project = read_project_name(root)
    records = collect(root, limits=limits)
    scan(root, records, limits=limits)
    return build_manifest(project, records, limits=limits)


def write_bundle(
    root: str | Path,
    out_path: str | Path,
    limits: Any = None,
) -> dict[str, Any]:
    """Write deterministic gzip-compressed PAX tar archive of the project."""
    _require_supported_platform()
    root_path = Path(root)
    out_path_obj = Path(out_path)
    out_path_obj.parent.mkdir(parents=True, exist_ok=True)

    manifest = build_manifest_for(root_path, limits=limits)
    manifest_raw = manifest_bytes(manifest)
    sha256_digest = bundle_sha256(manifest)

    tmp_path = str(out_path) + ".tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW

    fd = None
    for attempt in range(2):
        try:
            fd = os.open(tmp_path, flags, 0o600)
            break
        except FileExistsError:
            if attempt == 0:
                try:
                    st = os.lstat(tmp_path)
                except OSError:
                    raise BundleError("output_tmp_unsafe")
                if stat.S_ISREG(st.st_mode) and not stat.S_ISLNK(st.st_mode):
                    try:
                        os.unlink(tmp_path)
                        continue
                    except OSError:
                        raise BundleError("output_tmp_unsafe")
                else:
                    raise BundleError("output_tmp_unsafe")
            else:
                raise BundleError("output_tmp_unsafe")
        except OSError:
            raise BundleError("output_tmp_unsafe")

    if fd is None:
        raise BundleError("output_tmp_unsafe")

    # Set mode to 0o644 before os.replace
    try:
        os.fchmod(fd, 0o644)
    except OSError:
        pass

    succeeded = False
    try:
        with os.fdopen(fd, "wb") as f_out:
            with gzip.GzipFile(filename="", mode="wb", compresslevel=9, mtime=0, fileobj=f_out) as gz:
                with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT, encoding="utf-8") as tar:
                    # 1. First member seeknal-bundle.json
                    ti = tarfile.TarInfo(name="seeknal-bundle.json")
                    ti.size = len(manifest_raw)
                    ti.uid = 0
                    ti.gid = 0
                    ti.uname = ""
                    ti.gname = ""
                    ti.mtime = 0
                    ti.type = tarfile.REGTYPE
                    ti.mode = 0o644
                    tar.addfile(ti, io.BytesIO(manifest_raw))

                    # 2. Files in manifest order
                    for rec in manifest["files"]:
                        file_p = root_path / rec["path"]
                        try:
                            in_fd, _st = _open_regular_readonly(file_p)
                        except OSError:
                            raise BundleError(
                                "bundle_changed_during_build",
                                [{"path": rec["path"], "reason": "bundle_changed_during_build"}],
                            )

                        hasher = hashlib.sha256()
                        bytes_read = 0
                        chunks = []
                        with os.fdopen(in_fd, "rb") as f_in:
                            while True:
                                chunk = f_in.read(1024 * 1024)
                                if not chunk:
                                    break
                                hasher.update(chunk)
                                bytes_read += len(chunk)
                                chunks.append(chunk)

                        content_hash = hasher.hexdigest()
                        if bytes_read != rec["size"] or content_hash != rec["sha256"]:
                            raise BundleError(
                                "bundle_changed_during_build",
                                [{"path": rec["path"], "reason": "bundle_changed_during_build"}],
                            )

                        content = b"".join(chunks)
                        ti = tarfile.TarInfo(name=rec["path"])
                        ti.size = len(content)
                        ti.uid = 0
                        ti.gid = 0
                        ti.uname = ""
                        ti.gname = ""
                        ti.mtime = 0
                        ti.type = tarfile.REGTYPE
                        ti.mode = int(rec["mode"], 8)
                        tar.addfile(ti, io.BytesIO(content))

        os.replace(tmp_path, str(out_path))
        succeeded = True
    finally:
        # Cleanup tmp_path on any failure (including BaseException)
        if not succeeded:
            try:
                if os.path.lexists(tmp_path):
                    os.unlink(tmp_path)
            except OSError:
                pass

    return {
        "bundle_sha256": sha256_digest,
        "manifest": manifest,
        "path": str(out_path),
        "size": os.path.getsize(str(out_path)),
    }
