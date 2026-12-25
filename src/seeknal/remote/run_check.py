"""Build an immutable Atlas ``runs:check`` request from compiled local artifacts."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import stat
import tempfile
from typing import Any

import seeknal

from seeknal.remote._contracts.bundle import bundle_sha256, normalize_mode, validate_manifest
from seeknal.remote._contracts.canonical import canonical_json, loads_strict
from seeknal.remote._contracts.errors import ContractError
from seeknal.remote._contracts.plan import plan_sha256, validate_plan
from seeknal.remote._contracts.release import format_release
from seeknal.remote._contracts.run_options import (
    check_compile_context,
    check_connection_types,
    resolve_image,
    run_options_sha256,
    validate_env_descriptor,
    validate_run_options,
)
from seeknal.remote.bundle import BundleError, build_manifest_for
from seeknal.remote.compile import compile_run_plan
from seeknal.remote.options import build_compile_context_from_public_descriptor

_GIT_SHA = re.compile(r"^[0-9a-f]{40}$")


def _utf16_length(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    try:
        return len(value.encode("utf-16-le")) // 2
    except UnicodeError:
        return None


def _snapshot(value: Any) -> Any:
    """Return a canonical JSON snapshot, rejecting non-contract value types."""
    return loads_strict(canonical_json(value))


def _manifest_matches(root: str | Path, expected: dict[str, Any]) -> bool:
    try:
        actual = build_manifest_for(root)
    except (BundleError, OSError, ValueError):
        raise ContractError("bundle_snapshot_invalid") from None
    return canonical_json(actual) == canonical_json(expected)


def _read_manifest_file(root: str | Path, entry: dict[str, Any]) -> bytes:
    """Read one manifest file without following any path component symlinks."""
    nofollow = getattr(os, "O_NOFOLLOW", None)
    directory = getattr(os, "O_DIRECTORY", None)
    if nofollow is None or directory is None:
        raise ContractError("bundle_snapshot_unsupported")
    parts = entry["path"].split("/")
    fds: list[int] = []
    try:
        current = os.open(os.fspath(root), os.O_RDONLY | directory | nofollow)
        fds.append(current)
        for part in parts[:-1]:
            current = os.open(part, os.O_RDONLY | directory | nofollow, dir_fd=current)
            fds.append(current)
        file_fd = os.open(
            parts[-1], os.O_RDONLY | nofollow | getattr(os, "O_NONBLOCK", 0),
            dir_fd=current,
        )
        fds.append(file_fd)
        info = os.fstat(file_fd)
        if not stat.S_ISREG(info.st_mode):
            raise ContractError("bundle_snapshot_invalid")
        if info.st_size != entry["size"] or normalize_mode(info.st_mode) != entry["mode"]:
            raise ContractError("bundle_snapshot_invalid")
        remaining = entry["size"] + 1
        chunks: list[bytes] = []
        while remaining:
            chunk = os.read(file_fd, min(65536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        data = b"".join(chunks)
        if len(data) != entry["size"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ContractError("bundle_snapshot_invalid")
        return data
    except (OSError, ValueError, KeyError, TypeError) as error:
        if isinstance(error, ContractError):
            raise
        raise ContractError("bundle_snapshot_invalid") from None
    finally:
        for fd in reversed(fds):
            try:
                os.close(fd)
            except OSError:
                pass


def _copy_manifest_snapshot(
    source_root: str | Path, manifest: dict[str, Any], destination: Path,
) -> None:
    """Reconstruct only the bounded, reviewed manifest files in a private root."""
    for entry in manifest["files"]:
        data = _read_manifest_file(source_root, entry)
        target = destination / entry["path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as output:
            output.write(data)
        target.chmod(int(entry["mode"], 8))


def _validate_client_git(git: Any) -> dict[str, Any]:
    if not isinstance(git, dict) or not set(git).issubset({"sha", "dirty", "branch"}):
        raise ContractError("run_check_client")
    if "sha" in git and (not isinstance(git["sha"], str) or not _GIT_SHA.fullmatch(git["sha"])):
        raise ContractError("run_check_client")
    if "dirty" in git and not isinstance(git["dirty"], bool):
        raise ContractError("run_check_client")
    if "branch" in git and (
        (branch_length := _utf16_length(git["branch"])) is None or branch_length > 255
    ):
        raise ContractError("run_check_client")
    return dict(git)


@dataclass(frozen=True, init=False)
class RunCheckRequest:
    """Canonical request snapshot and the acknowledgements it must receive."""

    bundle_sha256: str
    plan_sha256: str
    run_options_sha256: str
    _body_bytes: bytes

    def body(self) -> dict[str, Any]:
        """Return a fresh body so transport code cannot mutate the snapshot."""
        body = loads_strict(self._body_bytes)
        if not isinstance(body, dict):  # Defensive invariant; construction always stores a dict.
            raise ContractError("run_check_schema")
        return body


def _request_snapshot(
    *, body_bytes: bytes, bundle_hash: str, plan_hash: str, options_hash: str,
) -> RunCheckRequest:
    request = object.__new__(RunCheckRequest)
    object.__setattr__(request, "bundle_sha256", bundle_hash)
    object.__setattr__(request, "plan_sha256", plan_hash)
    object.__setattr__(request, "run_options_sha256", options_hash)
    object.__setattr__(request, "_body_bytes", body_bytes)
    return request


def build_run_check_request(
    *,
    bundle_dir: str | Path,
    bundle_manifest: dict[str, Any],
    env_descriptor: dict[str, Any],
    run_options: dict[str, Any],
    plan: dict[str, Any],
    max_run_minutes: int,
    release_name: str = "adhoc",
    seeknal_version: str | None = None,
    git: dict[str, Any] | None = None,
) -> RunCheckRequest:
    """Validate compiled artifacts and derive the exact Atlas preflight body.

    Digests and the release binding are always derived here. Callers cannot supply
    acknowledgement hashes that differ from the canonical request snapshot. The
    compiler reads only a private, manifest-only temporary snapshot. The source
    manifest is checked before and after snapshotting and compilation; callers must
    still prevent writers from changing and restoring files between those checks.
    Binding this preflight snapshot to a later uploaded CAS archive belongs to the
    separate upload/submit flow.
    """
    manifest_snapshot = _snapshot(bundle_manifest)
    descriptor_snapshot = _snapshot(env_descriptor)
    options_snapshot = _snapshot(run_options)
    plan_snapshot = _snapshot(plan)

    validate_manifest(manifest_snapshot)
    validate_run_options(options_snapshot)
    compile_context = options_snapshot["compile_context"]
    if "compiler_versions" in descriptor_snapshot:
        expected_context = build_compile_context_from_public_descriptor(
            descriptor_snapshot,
            compile_context["run_date"],
            compile_context["params"],
            compile_context["compiler_version"],
        )
        if canonical_json(expected_context) != canonical_json(compile_context):
            raise ContractError("env_descriptor_stale")
    else:
        validate_env_descriptor(descriptor_snapshot)
        check_compile_context(compile_context, descriptor_snapshot)
        resolve_image(descriptor_snapshot, compile_context["compiler_version"])
    validate_plan(plan_snapshot)
    check_connection_types(plan_snapshot, descriptor_snapshot)

    # Bind the request to the same local project tree that produced the reviewed
    # artifacts. Rebuild before and after compilation so ordinary file changes
    # during this operation fail closed instead of receiving remote approval.
    if not _manifest_matches(bundle_dir, manifest_snapshot):
        raise ContractError("bundle_manifest_mismatch")
    with tempfile.TemporaryDirectory(prefix="seeknal-run-check-") as snapshot_dir:
        snapshot_path = Path(snapshot_dir)
        _copy_manifest_snapshot(bundle_dir, manifest_snapshot, snapshot_path)
        if not _manifest_matches(bundle_dir, manifest_snapshot):
            raise ContractError("bundle_changed_during_compile")
        if not _manifest_matches(snapshot_path, manifest_snapshot):
            raise ContractError("bundle_snapshot_invalid")
        compiled_plan = compile_run_plan(snapshot_path, options_snapshot)
        if canonical_json(compiled_plan) != canonical_json(plan_snapshot):
            raise ContractError("compiled_plan_mismatch")
        if (
            not _manifest_matches(snapshot_path, manifest_snapshot)
            or not _manifest_matches(bundle_dir, manifest_snapshot)
        ):
            raise ContractError("bundle_changed_during_compile")

    project = descriptor_snapshot["project"]
    env = descriptor_snapshot["env"]
    if manifest_snapshot["project"] != project:
        raise ContractError("project_mismatch")
    if isinstance(max_run_minutes, bool) or not isinstance(max_run_minutes, int):
        raise ContractError("max_run_minutes")
    if not 1 <= max_run_minutes <= 1425:
        raise ContractError("max_run_minutes")

    version = seeknal_version if seeknal_version is not None else seeknal.__version__
    version_length = _utf16_length(version)
    if version_length is None or not 1 <= version_length <= 64:
        raise ContractError("run_check_client")

    bundle_hash = bundle_sha256(manifest_snapshot)
    options_hash = run_options_sha256(options_snapshot)
    plan_hash = plan_sha256(plan_snapshot)
    release = format_release(release_name, bundle_hash, options_hash)
    client: dict[str, Any] = {"seeknal_version": version}
    if git is not None:
        client["git"] = _validate_client_git(_snapshot(git))

    body = {
        "project": project,
        "env": env,
        "bundle_sha256": bundle_hash,
        "release": release,
        "run_options": options_snapshot,
        "plan": plan_snapshot,
        "plan_sha256": plan_hash,
        "max_run_minutes": max_run_minutes,
        "client": client,
    }
    body_bytes = canonical_json(body)
    return _request_snapshot(
        body_bytes=body_bytes,
        bundle_hash=bundle_hash,
        plan_hash=plan_hash,
        options_hash=options_hash,
    )
