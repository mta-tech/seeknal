#!/usr/bin/env python3
"""Verify that the Seeknal worker runtime environment matches uv.lock."""

from __future__ import annotations

import argparse
import importlib.metadata
import sys
import tomllib
from pathlib import Path
from typing import Callable, Mapping, Sequence

KEY_PACKAGES: tuple[str, ...] = (
    "pydantic-ai-slim",
    "pydantic-graph",
    "pydantic-deep",
    "google-genai",
    "openai",
    "temporalio",
)

FORBIDDEN_PACKAGES: tuple[str, ...] = ("libsql-experimental",)

DEFAULT_EXPECTATIONS: tuple[str, ...] = ("pydantic-ai-slim==1.107.4",)


def load_locked_versions(lock_path: str | Path) -> dict[str, str]:
    """Parse uv.lock with tomllib and return {package_name: version}."""
    path = Path(lock_path)
    with path.open("rb") as fh:
        data = tomllib.load(fh)

    locked: dict[str, str] = {}
    for pkg in data.get("package", []):
        name = pkg.get("name")
        version = pkg.get("version")
        if isinstance(name, str) and isinstance(version, str):
            locked[name] = version
    return locked


def parse_expectation(spec: str) -> tuple[str, str]:
    """Parse an expectation string of the form '<package>==<version>'."""
    if "==" not in spec:
        raise ValueError(
            f"Invalid --expect value {spec!r}; expected '<package>==<version>'"
        )
    name, version = spec.split("==", 1)
    name = name.strip()
    version = version.strip()
    if not name or not version:
        raise ValueError(
            f"Invalid --expect value {spec!r}; expected '<package>==<version>'"
        )
    return name, version


def get_installed_version(package: str) -> str | None:
    """Return the installed package version, or None if not installed."""
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return None


def _resolve_expectations(expected: Sequence[str] | None) -> dict[str, str]:
    resolved: dict[str, str] = {}
    for spec in DEFAULT_EXPECTATIONS:
        pkg, ver = parse_expectation(spec)
        resolved[pkg] = ver
    for spec in expected or ():
        pkg, ver = parse_expectation(spec)
        resolved[pkg] = ver
    return resolved


def check_worker_environment(
    locked_versions: Mapping[str, str],
    installed_versions: Mapping[str, str | None] | Callable[[str], str | None] | None = None,
    *,
    expected: Sequence[str] | None = None,
    key_packages: Sequence[str] = KEY_PACKAGES,
    forbidden_packages: Sequence[str] = FORBIDDEN_PACKAGES,
) -> list[str]:
    """Compare installed versions against locked versions and expectations.

    Returns a list of human-readable error strings (empty when valid).
    """
    if installed_versions is None:
        lookup: Callable[[str], str | None] = get_installed_version
    elif callable(installed_versions):
        lookup = installed_versions
    else:
        lookup = installed_versions.get

    errors: list[str] = []

    for pkg in key_packages:
        locked_ver = locked_versions.get(pkg)
        if locked_ver is None:
            errors.append(f"Required package {pkg!r} is not present in uv.lock")
            continue
        installed_ver = lookup(pkg)
        if installed_ver is None:
            errors.append(
                f"Required package {pkg!r} is not installed (expected locked version {locked_ver})"
            )
        elif installed_ver != locked_ver:
            errors.append(
                f"Version mismatch for {pkg!r}: installed {installed_ver}, locked {locked_ver}"
            )

    try:
        expectations = _resolve_expectations(expected)
    except ValueError as exc:
        errors.append(str(exc))
        expectations = {}

    for pkg, expected_ver in expectations.items():
        locked_ver = locked_versions.get(pkg)
        if locked_ver != expected_ver:
            errors.append(
                f"Locked version mismatch for {pkg!r}: uv.lock has {locked_ver!r}, expected {expected_ver!r}"
            )
        installed_ver = lookup(pkg)
        if installed_ver != expected_ver:
            errors.append(
                f"Expected {pkg}=={expected_ver}, but installed version is {installed_ver!r}"
            )

    for pkg in forbidden_packages:
        installed_ver = lookup(pkg)
        if installed_ver is not None:
            errors.append(
                f"Forbidden package {pkg!r} must not be installed (found version {installed_ver})"
            )

    return errors


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Verify Seeknal worker environment packages against uv.lock."
    )
    parser.add_argument(
        "lock_path",
        type=Path,
        help="Path to uv.lock file.",
    )
    parser.add_argument(
        "--expect",
        action="append",
        default=[],
        metavar="PACKAGE==VERSION",
        help="Require an exact package version (e.g. pydantic-ai-slim==1.107.4).",
    )
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    installed_versions: Mapping[str, str | None] | Callable[[str], str | None] | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        locked_versions = load_locked_versions(args.lock_path)
    except Exception as exc:
        print(f"Failed to read lockfile {args.lock_path}: {exc}", file=sys.stderr)
        return 1

    errors = check_worker_environment(
        locked_versions,
        installed_versions=installed_versions,
        expected=args.expect,
    )
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    summary = ", ".join(f"{pkg}=={locked_versions[pkg]}" for pkg in KEY_PACKAGES)
    print(f"Worker environment matches uv.lock ({summary}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
