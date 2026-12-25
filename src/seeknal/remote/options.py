"""RunOptions and CompileContext builders for remote Seeknal execution."""

from __future__ import annotations

from typing import Any, Iterable, Optional

import seeknal
from seeknal.remote._contracts.run_options import (
    COMPILER_PATTERN,
    compile_env,
    validate_compile_context,
    validate_run_options,
)
from seeknal.remote.compile import CompileError, RESERVED_PARAM_NAMES


def build_compile_context(
    env_descriptor: dict[str, Any],
    run_date: str | None,
    params: dict[str, Any],
    compiler_version: str | None = None,
) -> dict[str, Any]:
    """Build and validate CompileContext from environment descriptor and run parameters.

    Args:
        env_descriptor: Validated environment descriptor dictionary.
        run_date: ISO date string (YYYY-MM-DD) or None.
        params: User parameter mapping.
        compiler_version: Seeknal compiler version string. Defaults to seeknal.__version__.

    Returns:
        Validated compile context dictionary.

    Raises:
        CompileError: If any key in params is a reserved parameter name.
    """
    for k in params:
        if k in RESERVED_PARAM_NAMES:
            raise CompileError("param_reserved", detail=f"Parameter {k!r} is reserved")

    env = compile_env(env_descriptor)
    cc = {
        "env": env,
        "run_date": run_date,
        "params": dict(params),
        "compiler_version": compiler_version or seeknal.__version__,
    }
    validate_compile_context(cc)
    return cc


def validate_public_env_descriptor(env_descriptor: dict[str, Any]) -> None:
    """Validate the public compile-env fields plus supported version names."""
    if not isinstance(env_descriptor, dict) or set(env_descriptor) != {
        "project", "env", "warehouse", "namespace_map", "connections",
        "params_allowed", "compiler_versions",
    }:
        raise CompileError("env_descriptor_schema")
    versions = env_descriptor["compiler_versions"]
    if (
        not isinstance(versions, list)
        or not versions
        or any(
            not isinstance(value, str) or not COMPILER_PATTERN.fullmatch(value)
            for value in versions
        )
    ):
        raise CompileError("env_descriptor_schema")
    if versions != sorted(set(versions)):
        raise CompileError("env_descriptor_schema")

    # Reuse the compile-context contract for the public compileEnv projection.
    probe = {
        "env": {
            key: env_descriptor[key]
            for key in (
                "project", "env", "warehouse", "namespace_map", "connections", "params_allowed",
            )
        },
        "run_date": None,
        "params": {},
        "compiler_version": versions[0],
    }
    validate_compile_context(probe)
    connections = env_descriptor["connections"]
    params_allowed = env_descriptor["params_allowed"]
    connection_names = [item["name"] for item in connections]
    if connection_names != sorted(set(connection_names)):
        raise CompileError("env_descriptor_unsorted")
    if params_allowed != sorted(set(params_allowed)):
        raise CompileError("env_descriptor_unsorted")


def build_compile_context_from_public_descriptor(
    env_descriptor: dict[str, Any],
    run_date: str | None,
    params: dict[str, Any],
    compiler_version: str | None = None,
) -> dict[str, Any]:
    """Build context from the public Catalog descriptor projection.

    The public route exposes supported compiler versions but keeps the private
    image mapping server-side. Atlas resolves the image during ``runs:check``.
    """
    validate_public_env_descriptor(env_descriptor)
    versions = env_descriptor["compiler_versions"]
    for key in params:
        if key in RESERVED_PARAM_NAMES:
            raise CompileError("param_reserved", detail=f"Parameter {key!r} is reserved")
        if key not in env_descriptor["params_allowed"]:
            raise CompileError("param_not_allowed", detail=f"Parameter {key!r} is not in params_allowed")
    selected = compiler_version or seeknal.__version__
    if selected not in versions:
        raise CompileError("compiler_version_unsupported")
    env = {
        key: env_descriptor[key]
        for key in (
            "project", "env", "warehouse", "namespace_map", "connections", "params_allowed",
        )
    }
    cc = {
        "env": env,
        "run_date": run_date,
        "params": dict(params),
        "compiler_version": selected,
    }
    validate_compile_context(cc)
    return cc


def build_run_options(
    *,
    nodes: Iterable[str] = (),
    types: Iterable[str] = (),
    tags: Iterable[str] = (),
    exclude_tags: Iterable[str] = (),
    full: bool = True,
    start: Optional[str] = None,
    end: Optional[str] = None,
    backfill: bool = False,
    restate: bool = False,
    continue_on_error: bool = False,
    retry: int = 0,
    parallel: bool = False,
    max_workers: int = 1,
    compile_context: dict[str, Any],
) -> dict[str, Any]:
    """Build and validate RunOptions dictionary conforming to seeknal.run_options/v1.

    Args:
        nodes: Sequence or iterable of node selectors.
        types: Sequence or iterable of node kind selectors.
        tags: Sequence or iterable of tag selectors.
        exclude_tags: Sequence or iterable of excluded tag selectors.
        full: Whether to run in full refresh mode (must be True in M0).
        start: Interval start date string (YYYY-MM-DD) or None.
        end: Interval end date string (YYYY-MM-DD) or None.
        backfill: Whether to backfill missing intervals.
        restate: Whether to restate marked intervals.
        continue_on_error: Whether to continue execution after failures.
        retry: Retries count (0-10).
        parallel: Whether to execute independent nodes in parallel.
        max_workers: Max parallel worker count (1-64).
        compile_context: Validated compile context dictionary.

    Returns:
        Validated RunOptions dictionary.

    Raises:
        CompileError: If full is False or selection is non-empty in M0.
    """
    if not full:
        raise CompileError("full_required_in_m0", detail="M0 forces full=True")

    nodes_list = sorted(set(nodes))
    types_list = sorted(set(types))
    tags_list = sorted(set(tags))
    exclude_tags_list = sorted(set(exclude_tags))

    if nodes_list or types_list or tags_list or exclude_tags_list:
        raise CompileError(
            "selection_requires_incremental",
            detail="Selection cannot be combined with full=True in M0 (incremental run required)",
        )

    selection = {
        "nodes": nodes_list,
        "types": types_list,
        "tags": tags_list,
        "exclude_tags": exclude_tags_list,
    }

    ro = {
        "schema": "seeknal.run_options/v1",
        "selection": selection,
        "full": full,
        "start": start,
        "end": end,
        "backfill": backfill,
        "restate": restate,
        "continue_on_error": continue_on_error,
        "retry": retry,
        "parallel": parallel,
        "max_workers": max_workers,
        "compile_context": compile_context,
    }
    validate_run_options(ro)
    return ro
