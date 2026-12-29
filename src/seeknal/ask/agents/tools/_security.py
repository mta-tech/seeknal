"""Shared security utilities for agent filesystem tools.

Defense-in-depth path validation following the pattern documented in
docs/solutions/security-vulnerabilities/path-traversal-file-state-backend.md
"""

import re
from pathlib import Path

# Pre-compiled patterns for path sanitization
_PATH_TRAVERSAL_RE = re.compile(r"\.\.[/\\]")
_BACKSLASH_RE = re.compile(r"[\\]")
_DOUBLE_DOT_RE = re.compile(r"\.\.")

# Files that must never be exposed to the agent
BLOCKED_FILES = {".env", "profiles.yml", "profiles.yaml"}

# Directories to skip during filesystem traversal
EXCLUDED_DIRS = {
    ".git",
    "target",
    "__pycache__",
    "node_modules",
    ".venv",
    "venv",
    ".tox",
    ".eggs",
    ".worktrees",
    ".claude",
    ".mypy_cache",
    ".pytest_cache",
}

# File extensions to skip (binary / compiled)
EXCLUDED_EXTENSIONS = {".pyc", ".pyo", ".so", ".dylib", ".dll", ".egg"}

# Maximum file size for reading (500KB)
MAX_FILE_SIZE = 500_000

# Maximum file size for grep scanning (1MB)
MAX_SCAN_FILE_SIZE = 1_000_000


def is_ontology_path(path: Path, project_root: Path) -> bool:
    """Raw ontology files are exposed only through the caller-filtered term tools."""
    project_absolute = project_root.absolute()
    candidate_absolute = path.absolute()
    ontology_parts = ("context", "ontology")
    try:
        lexical = candidate_absolute.relative_to(project_absolute)
    except ValueError:
        lexical_match = False
    else:
        lexical_match = (
            tuple(part.casefold() for part in lexical.parts[:2]) == ontology_parts
        )
    if lexical_match:
        return True

    ontology_root = (project_root / "context" / "ontology").resolve()
    try:
        path.resolve().relative_to(ontology_root)
    except ValueError:
        pass
    else:
        return True

    # A hardlink outside context/ontology has a different path but the same
    # inode. Compare only direct ontology children to keep this check bounded.
    try:
        candidate_stat = path.stat()
        if candidate_stat.st_nlink <= 1 or not ontology_root.is_dir():
            return False
        for ontology_file in ontology_root.iterdir():
            if ontology_file.is_symlink() or not ontology_file.is_file():
                continue
            ontology_stat = ontology_file.stat()
            if (
                ontology_stat.st_dev == candidate_stat.st_dev
                and ontology_stat.st_ino == candidate_stat.st_ino
            ):
                return True
    except OSError:
        return False
    return False


def is_restricted_project_path(path: Path, project_root: Path) -> bool:
    """Check already joined paths used by domain tools and workspace storage."""
    target = path.resolve()
    return (
        not target.is_relative_to(project_root.resolve())
        or path.name.lower() in BLOCKED_FILES
        or target.name.lower() in BLOCKED_FILES
        or is_ontology_path(path, project_root)
    )


def outside_governed_folder(path: Path, project_root: Path, *folders: str) -> bool:
    """Whether a governed session must leave ``path`` out: its real place is in none of
    ``folders``. Outside governed mode the answer is always False.
    """
    from seeknal.ask.agents.tools._context import get_tool_context
    from seeknal.ask.governed import is_governed

    if not is_governed():
        try:
            if getattr(get_tool_context(), "is_governed", False) is not True:
                return False
        except RuntimeError:
            return False
    root, target = project_root.resolve(), path.resolve()
    return not any(target.is_relative_to(root / folder) for folder in folders)


def validate_project_path(path: str, project_path: Path) -> Path:
    """Validate and resolve a file path with defense-in-depth.

    Layers:
    1. Sanitize: strip ../ and ..\\ sequences, normalize separators
    2. Resolve: resolve to absolute path
    3. Containment: must be within project root
    4. Symlink: resolved symlink targets must stay within project
    5. Sensitive file check: block .env, profiles.yml, etc.

    Args:
        path: Relative path from user/agent input.
        project_path: Absolute path to the project root.

    Returns:
        Resolved absolute Path.

    Raises:
        ValueError: If the path fails any validation layer.
    """
    # Layer 1: Sanitize path traversal sequences
    sanitized = _PATH_TRAVERSAL_RE.sub("", path)
    sanitized = _BACKSLASH_RE.sub("/", sanitized)  # Normalize separators
    sanitized = _DOUBLE_DOT_RE.sub("", sanitized)  # Remove remaining ..

    # Layer 2: Resolve to absolute
    resolved = (project_path / sanitized).resolve()
    project_root = project_path.resolve()

    # Layer 3: Containment check
    if not resolved.is_relative_to(project_root):
        raise ValueError(f"Path traversal blocked: {path}")

    # Layer 4: Symlink check — resolved path must still be inside project
    if resolved.is_symlink():
        real = resolved.resolve(strict=True)
        if not real.is_relative_to(project_root):
            raise ValueError(f"Symlink escapes project root: {path}")

    # Layer 5: Sensitive file check
    if resolved.name.lower() in BLOCKED_FILES:
        raise ValueError(f"Access to sensitive file blocked: {resolved.name}")

    if is_ontology_path(resolved, project_root):
        raise ValueError("Use the ontology term tools to read ontology context.")

    return resolved


def validate_report_path(path: str, project_path: Path) -> Path:
    """Validate and resolve a path within ``target/reports/``.

    Uses the same 4-layer defense as :func:`validate_project_path` but
    restricts containment to ``target/reports/`` only.

    Returns:
        Resolved absolute Path.

    Raises:
        ValueError: If the path fails any validation layer.
    """
    # Layer 1: Sanitize
    sanitized = _PATH_TRAVERSAL_RE.sub("", path)
    sanitized = _BACKSLASH_RE.sub("/", sanitized)
    sanitized = _DOUBLE_DOT_RE.sub("", sanitized)

    # Layer 2: Resolve to absolute
    resolved = (project_path / sanitized).resolve()
    reports_root = (project_path / "target" / "reports").resolve()

    # Layer 3: Containment — must be within target/reports/
    if not resolved.is_relative_to(reports_root):
        raise ValueError(f"Path must be within target/reports/: {path}")

    # Layer 4: Symlink check
    if resolved.is_symlink():
        real = resolved.resolve(strict=True)
        if not real.is_relative_to(reports_root):
            raise ValueError(f"Symlink escapes reports directory: {path}")

    return resolved
