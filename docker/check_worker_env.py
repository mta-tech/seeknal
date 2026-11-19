#!/usr/bin/env python3
"""Verify that the Seeknal worker runtime environment matches uv.lock."""

from __future__ import annotations

import argparse
import importlib.metadata
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

KEY_PACKAGES: tuple[str, ...] = (
    "pydantic-ai-slim",
    "pydantic-graph",
    "pydantic-deep",
    "google-genai",
    "openai",
    "temporalio",
)

FORBIDDEN_PACKAGES: tuple[str, ...] = ("libsql-experimental",)

ALLOWED_MISSING_BY_PACKAGE: dict[str, frozenset[str]] = {
    "seeknal": frozenset({"libsql-experimental", "sqlalchemy-libsql"}),
}

_PIP_CHECK_IGNORES_RE = re.compile(
    r"^(?:"
    r"Using Python\b.*"
    r"|Checked \d+ packages? in\b.*"
    r"|Audited \d+ packages? in\b.*"
    r"|All installed packages are compatible\.?"
    r"|No broken requirements found\.?"
    r"|Found \d+ incompatibilit(?:y|ies)\.?"
    r")$",
    re.IGNORECASE,
)

_PIP_CHECK_MISSING_RE = re.compile(
    r"^(?:The package\s+)?[`'\"]?(?P<package>[A-Za-z0-9_.-]+)[`'\"]?"
    r"(?:\s+[^\s,`'\"]+)?\s+requires\s+"
    r"[`'\"]?(?P<requirement>[A-Za-z0-9_.-]+)(?P<specifier>[^`'\",]*)[`'\"]?,\s*"
    r"(?:but it(?:'s| is)|which is) not installed\.?$",
    re.IGNORECASE,
)


def normalize_package_name(name: str) -> str:
    """Normalize a package name according to PEP 503."""
    return re.sub(r"[-_.]+", "-", name).lower()


def is_allowed_pip_check_line(
    line: str,
    allowed_missing: Mapping[str, Iterable[str]] = ALLOWED_MISSING_BY_PACKAGE,
) -> bool:
    """Return True if a `uv pip check` line is an allowed missing-package exclusion."""
    match = _PIP_CHECK_MISSING_RE.match(line.strip())
    if not match:
        return False
    pkg = normalize_package_name(match.group("package"))
    req = normalize_package_name(match.group("requirement"))
    normalized_allowed = {
        normalize_package_name(k): {normalize_package_name(v) for v in vals}
        for k, vals in allowed_missing.items()
    }
    return req in normalized_allowed.get(pkg, set())


def check_pip_check_output(
    output: str,
    allowed_missing: Mapping[str, Iterable[str]] = ALLOWED_MISSING_BY_PACKAGE,
) -> list[str]:
    """Filter `uv pip check` output and return remaining incompatibility lines."""
    problems: list[str] = []
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if _PIP_CHECK_IGNORES_RE.match(line):
            continue
        if is_allowed_pip_check_line(line, allowed_missing=allowed_missing):
            continue
        problems.append(line)
    return problems


def run_pip_check(
    pip_check_output: str | None = None,
    *,
    command: Sequence[str] = ("uv", "pip", "check", "--system"),
    allowed_missing: Mapping[str, Iterable[str]] = ALLOWED_MISSING_BY_PACKAGE,
) -> list[str]:
    """Run `uv pip check --system` (or parse provided output) and return errors."""
    if pip_check_output is not None:
        return [
            f"uv pip check: {line}"
            for line in check_pip_check_output(
                pip_check_output, allowed_missing=allowed_missing
            )
        ]

    try:
        proc = subprocess.run(
            list(command),
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        return [f"Failed to execute {' '.join(command)}: {exc}"]

    combined = "\n".join(part for part in (proc.stdout, proc.stderr) if part)
    problems = check_pip_check_output(combined, allowed_missing=allowed_missing)
    if problems:
        return [f"uv pip check: {line}" for line in problems]

    if proc.returncode != 0:
        has_allowed = any(
            is_allowed_pip_check_line(line, allowed_missing=allowed_missing)
            for line in combined.splitlines()
            if line.strip()
        )
        if not has_allowed:
            return [
                f"uv pip check failed with exit code {proc.returncode}"
                + (f": {combined.strip()}" if combined.strip() else "")
            ]

    return []


def load_locked_versions(lock_path: str | Path) -> dict[str, set[str]]:
    """Parse uv.lock with tomllib and return {normalized_package_name: {versions...}}."""
    path = Path(lock_path)
    with path.open("rb") as fh:
        data = tomllib.load(fh)

    locked: dict[str, set[str]] = {}
    for pkg in data.get("package", []):
        name = pkg.get("name")
        version = pkg.get("version")
        if isinstance(name, str) and isinstance(version, str):
            norm_name = normalize_package_name(name)
            locked.setdefault(norm_name, set()).add(version)
    return locked


def _get_locked_set(
    locked_versions: Mapping[str, str | Iterable[str]],
    package: str,
) -> set[str]:
    target = normalize_package_name(package)
    versions: set[str] = set()
    for key, raw in locked_versions.items():
        if normalize_package_name(key) != target or raw is None:
            continue
        if isinstance(raw, str):
            versions.add(raw)
        else:
            versions.update(v for v in raw if isinstance(v, str))
    return versions


def parse_expectation(spec: str) -> tuple[str, str]:
    """Parse an expectation string of the form '<package>==<version>'."""
    if "==" not in spec:
        raise ValueError(
            f"Invalid --expect value {spec!r}; expected '<package>==<version>'"
        )
    name, version = spec.split("==", 1)
    name = normalize_package_name(name.strip())
    version = version.strip()
    if not name or not version:
        raise ValueError(
            f"Invalid --expect value {spec!r}; expected '<package>==<version>'"
        )
    return name, version


def get_installed_version(package: str) -> str | None:
    """Return the installed package version, or None if not installed."""
    normalized = normalize_package_name(package)
    try:
        return importlib.metadata.version(normalized)
    except importlib.metadata.PackageNotFoundError:
        return None


def _resolve_expectations(expected: Sequence[str] | None) -> dict[str, str]:
    resolved: dict[str, str] = {}
    for spec in expected or ():
        pkg, ver = parse_expectation(spec)
        resolved[pkg] = ver
    return resolved


def check_worker_environment(
    locked_versions: Mapping[str, str | Iterable[str]],
    installed_versions: Mapping[str, str | None] | Callable[[str], str | None] | None = None,
    *,
    expected: Sequence[str] | None = None,
    key_packages: Sequence[str] = KEY_PACKAGES,
    forbidden_packages: Sequence[str] = FORBIDDEN_PACKAGES,
    pip_check: bool = False,
    pip_check_output: str | None = None,
) -> list[str]:
    """Compare installed versions against locked versions and expectations.

    Returns a list of human-readable error strings (empty when valid).
    """
    if installed_versions is None:
        lookup: Callable[[str], str | None] = get_installed_version
    elif callable(installed_versions):
        def lookup(pkg: str) -> str | None:
            norm = normalize_package_name(pkg)
            ver = installed_versions(norm)
            if ver is None and norm != pkg:
                ver = installed_versions(pkg)
            return ver
    else:
        normalized_installed = {
            normalize_package_name(k): v for k, v in installed_versions.items()
        }
        lookup = lambda pkg: normalized_installed.get(normalize_package_name(pkg))

    errors: list[str] = []

    for raw_pkg in key_packages:
        pkg = normalize_package_name(raw_pkg)
        locked_set = _get_locked_set(locked_versions, pkg)
        if not locked_set:
            errors.append(f"Required package {pkg!r} is not present in uv.lock")
            continue
        locked_display = ", ".join(sorted(locked_set))
        installed_ver = lookup(pkg)
        if installed_ver is None:
            errors.append(
                f"Required package {pkg!r} is not installed (expected locked version {locked_display})"
            )
        elif installed_ver not in locked_set:
            errors.append(
                f"Version mismatch for {pkg!r}: installed {installed_ver}, locked {locked_display}"
            )

    try:
        expectations = _resolve_expectations(expected)
    except ValueError as exc:
        errors.append(str(exc))
        expectations = {}

    for pkg, expected_ver in expectations.items():
        locked_set = _get_locked_set(locked_versions, pkg)
        if expected_ver not in locked_set:
            locked_display = ", ".join(sorted(locked_set)) if locked_set else "<missing>"
            errors.append(
                f"Locked version mismatch for {pkg!r}: uv.lock has {locked_display}, expected {expected_ver!r}"
            )
        installed_ver = lookup(pkg)
        if installed_ver != expected_ver:
            errors.append(
                f"Expected {pkg}=={expected_ver}, but installed version is {installed_ver!r}"
            )

    for raw_pkg in forbidden_packages:
        pkg = normalize_package_name(raw_pkg)
        installed_ver = lookup(pkg)
        if installed_ver is not None:
            errors.append(
                f"Forbidden package {pkg!r} must not be installed (found version {installed_ver})"
            )

    if pip_check or pip_check_output is not None:
        errors.extend(run_pip_check(pip_check_output))

    return errors


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify Seeknal worker environment packages against uv.lock."
    )
    parser.add_argument(
        "lock_path",
        type=Path,
        nargs="?",
        default=None,
        help="Path to uv.lock file.",
    )
    parser.add_argument(
        "--expect",
        action="append",
        default=[],
        metavar="PACKAGE==VERSION",
        help="Require an exact package version (e.g. pydantic-ai-slim==1.107.4).",
    )
    parser.add_argument(
        "--pip-check",
        action="store_true",
        help="Run `uv pip check --system` while allowing intentional libsql exclusions.",
    )
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    installed_versions: Mapping[str, str | None] | Callable[[str], str | None] | None = None,
    pip_check_output: str | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.lock_path is None and not args.pip_check:
        parser.error("lock_path is required unless --pip-check is specified")

    errors: list[str] = []
    locked_versions: dict[str, set[str]] = {}

    if args.lock_path is not None:
        try:
            locked_versions = load_locked_versions(args.lock_path)
        except Exception as exc:
            print(f"Failed to read lockfile {args.lock_path}: {exc}", file=sys.stderr)
            return 1

        errors.extend(
            check_worker_environment(
                locked_versions,
                installed_versions=installed_versions,
                expected=args.expect,
                pip_check=args.pip_check,
                pip_check_output=pip_check_output,
            )
        )
    else:
        errors.extend(run_pip_check(pip_check_output))

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    if args.lock_path is not None:
        summary = ", ".join(
            f"{pkg}=={'/'.join(sorted(_get_locked_set(locked_versions, pkg)))}"
            for pkg in KEY_PACKAGES
        )
        print(f"Worker environment matches uv.lock ({summary}).")
    else:
        print("Worker pip check passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
