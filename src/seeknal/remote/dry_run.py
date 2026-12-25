"""Orchestrate the bounded Atlas remote dry-run sequence."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import tempfile
from typing import Any, Callable, Protocol, cast

from seeknal.integrations.atlas_runs import (
    RunSubmitOutcomeUnknown,
    create_runs_client_from_env,
)
from seeknal.remote import WINDOWS_REMOTE_UNSUPPORTED_MESSAGE, is_windows_platform
from seeknal.remote._contracts.bundle import DEFAULT_LIMITS
from seeknal.remote._contracts.events import ULID_PATTERN
from seeknal.remote.bundle import BundleError, read_project_name, write_bundle
from seeknal.remote.compile import compile_run_plan
from seeknal.remote.options import (
    build_compile_context_from_public_descriptor,
    build_run_options,
)
from seeknal.remote.run_check import build_run_check_request


class RemoteDryRunClient(Protocol):
    def get_env_descriptor(self, project: str, env: str) -> dict[str, Any]: ...
    def upload_bundle(self, archive: bytes, manifest: dict[str, Any]) -> dict[str, Any]: ...
    def check(self, request: Any) -> dict[str, Any]: ...
    def submit(self, request: Any) -> dict[str, Any]: ...


class RemoteDryRunError(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class RemoteDryRunResult:
    bundle_sha256: str
    plan_sha256: str
    run_options_sha256: str
    denied: tuple[tuple[str, str, str], ...] = ()

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
            for value in (self.bundle_sha256, self.plan_sha256, self.run_options_sha256)
        ) or self.denied:
            raise RemoteDryRunError("invalid_remote_dry_run_result")


@dataclass(frozen=True)
class RemoteDetachedResult:
    run_id: str
    bundle_sha256: str
    plan_sha256: str

    def __post_init__(self) -> None:
        if not isinstance(self.run_id, str) or not ULID_PATTERN.fullmatch(self.run_id):
            raise RunSubmitOutcomeUnknown()
        if any(
            not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
            for value in (self.bundle_sha256, self.plan_sha256)
        ):
            raise RunSubmitOutcomeUnknown()


@dataclass(frozen=True)
class _StagedRemoteRun:
    client: RemoteDryRunClient
    request: Any


def _stage_remote_run(
    *,
    project_dir: str | Path,
    env: str,
    run_date: str | None,
    params: dict[str, Any],
    start: str | None,
    end: str | None,
    backfill: bool,
    restate: bool,
    continue_on_error: bool,
    retry: int,
    parallel: bool,
    max_workers: int,
    max_run_minutes: int,
    client_factory: Callable[[], RemoteDryRunClient | None] | None = None,
) -> _StagedRemoteRun:
    """Scan, bundle, compile and stage one canonical remote request.

    The deterministic bundle is completed before the client factory is called,
    so content denial happens before credentials are read or transport begins.
    """
    if is_windows_platform():
        raise BundleError("platform_unsupported", message=WINDOWS_REMOTE_UNSUPPORTED_MESSAGE)
    root = Path(project_dir).resolve()
    project = read_project_name(root)
    with tempfile.TemporaryDirectory(prefix="seeknal-remote-dry-run-") as temp_dir:
        bundle_path = Path(temp_dir) / "bundle.tar.gz"
        bundle = write_bundle(root, bundle_path)

        client = (client_factory or create_runs_client_from_env)()
        if client is None:
            raise RemoteDryRunError("atlas_portal_not_configured")
        descriptor = client.get_env_descriptor(project, env)
        context = build_compile_context_from_public_descriptor(
            descriptor, run_date, params,
        )
        options = build_run_options(
            full=True,
            start=start,
            end=end,
            backfill=backfill,
            restate=restate,
            continue_on_error=continue_on_error,
            retry=retry,
            parallel=parallel,
            max_workers=max_workers,
            compile_context=context,
        )
        plan = compile_run_plan(root, options)
        request = build_run_check_request(
            bundle_dir=root,
            bundle_manifest=bundle["manifest"],
            env_descriptor=descriptor,
            run_options=options,
            plan=plan,
            max_run_minutes=max_run_minutes,
        )

        compressed_cap = DEFAULT_LIMITS["max_total_bytes"]
        if bundle_path.stat().st_size > compressed_cap:
            raise RemoteDryRunError("bundle_compressed_too_large")
        with bundle_path.open("rb") as bundle_file:
            archive = bundle_file.read(compressed_cap + 1)
        if len(archive) > compressed_cap:
            raise RemoteDryRunError("bundle_compressed_too_large")
        uploaded = client.upload_bundle(archive, bundle["manifest"])
        if (
            not isinstance(uploaded, dict)
            or uploaded.get("bundle_sha256") != bundle["bundle_sha256"]
            or uploaded.get("project") != project
            or isinstance(uploaded.get("files"), bool)
            or not isinstance(uploaded.get("files"), int)
            or uploaded.get("files") != len(bundle["manifest"]["files"])
            or isinstance(uploaded.get("size"), bool)
            or not isinstance(uploaded.get("size"), int)
            or uploaded["size"] < 1
        ):
            raise RemoteDryRunError("invalid_bundle_upload_response")
        return _StagedRemoteRun(client=client, request=request)


def run_remote_dry_run(
    *,
    project_dir: str | Path,
    env: str,
    run_date: str | None,
    params: dict[str, Any],
    start: str | None,
    end: str | None,
    backfill: bool,
    restate: bool,
    continue_on_error: bool,
    retry: int,
    parallel: bool,
    max_workers: int,
    max_run_minutes: int,
    client_factory: Callable[[], RemoteDryRunClient | None] | None = None,
) -> RemoteDryRunResult:
    """Stage and check without creating a run or calling a controller."""
    staged = _stage_remote_run(
        project_dir=project_dir,
        env=env,
        run_date=run_date,
        params=params,
        start=start,
        end=end,
        backfill=backfill,
        restate=restate,
        continue_on_error=continue_on_error,
        retry=retry,
        parallel=parallel,
        max_workers=max_workers,
        max_run_minutes=max_run_minutes,
        client_factory=client_factory,
    )
    checked = staged.client.check(staged.request)
    request = staged.request
    if not isinstance(checked, dict):
        raise RemoteDryRunError("invalid_remote_dry_run_result")
    if checked.get("denied") != []:
        raise RemoteDryRunError("invalid_remote_dry_run_result")
    expected_digests = (
        request.bundle_sha256, request.plan_sha256, request.run_options_sha256,
    )
    digests = tuple(
        checked.get(key)
        for key in ("bundle_sha256", "plan_sha256", "run_options_sha256")
    )
    if digests != expected_digests or any(not isinstance(value, str) for value in digests):
        raise RemoteDryRunError("invalid_remote_dry_run_result")
    bundle_digest, plan_digest, options_digest = cast(tuple[str, str, str], digests)
    return RemoteDryRunResult(
        bundle_sha256=bundle_digest,
        plan_sha256=plan_digest,
        run_options_sha256=options_digest,
        denied=(),
    )


def run_remote_detached(
    *,
    project_dir: str | Path,
    env: str,
    run_date: str | None,
    params: dict[str, Any],
    start: str | None,
    end: str | None,
    backfill: bool,
    restate: bool,
    continue_on_error: bool,
    retry: int,
    parallel: bool,
    max_workers: int,
    max_run_minutes: int,
    client_factory: Callable[[], RemoteDryRunClient | None] | None = None,
) -> RemoteDetachedResult:
    """Stage and submit exactly once, returning only safe public identifiers."""
    staged = _stage_remote_run(
        project_dir=project_dir,
        env=env,
        run_date=run_date,
        params=params,
        start=start,
        end=end,
        backfill=backfill,
        restate=restate,
        continue_on_error=continue_on_error,
        retry=retry,
        parallel=parallel,
        max_workers=max_workers,
        max_run_minutes=max_run_minutes,
        client_factory=client_factory,
    )
    submitted = staged.client.submit(staged.request)
    if not isinstance(submitted, dict):
        raise RunSubmitOutcomeUnknown()
    run_id = submitted.get("run_id")
    bundle_digest = submitted.get("bundle_sha256")
    plan_digest = submitted.get("plan_sha256")
    if (
        not isinstance(run_id, str)
        or not isinstance(bundle_digest, str)
        or not isinstance(plan_digest, str)
        or bundle_digest != staged.request.bundle_sha256
        or plan_digest != staged.request.plan_sha256
    ):
        raise RunSubmitOutcomeUnknown()
    return RemoteDetachedResult(
        run_id=run_id,
        bundle_sha256=bundle_digest,
        plan_sha256=plan_digest,
    )
