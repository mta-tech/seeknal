"""Static and offline tests for the Seeknal worker Docker lock installation."""

from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE_WORKER = REPO_ROOT / "docker" / "Dockerfile.worker"
CHECK_SCRIPT_PATH = REPO_ROOT / "docker" / "check_worker_env.py"
WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "docker-worker.yml"
UV_LOCK_PATH = REPO_ROOT / "uv.lock"


def _load_check_worker_env_module():
    spec = importlib.util.spec_from_file_location("check_worker_env", CHECK_SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_dockerfile_pins_uv_base_image() -> None:
    content = DOCKERFILE_WORKER.read_text(encoding="utf-8")
    from_lines = [
        line.strip()
        for line in content.splitlines()
        if line.strip().startswith("FROM ")
    ]
    assert len(from_lines) == 1
    assert re.match(
        r"^FROM ghcr\.io/astral-sh/uv:\d+\.\d+\.\d+-python3\.11-bookworm-slim(\s+AS\s+\w+)?$",
        from_lines[0],
    ), f"Expected pinned uv base image, got: {from_lines[0]}"
    assert "uv:python3.11-bookworm-slim" not in content


def test_dockerfile_copies_uv_lock_and_installs_from_frozen_lock() -> None:
    content = DOCKERFILE_WORKER.read_text(encoding="utf-8")

    # uv.lock must be copied into the build context
    assert re.search(r"^COPY\s+.*\buv\.lock\b", content, re.MULTILINE)

    # Install uses uv export --frozen with temporal extra and libsql exclusions
    assert "uv export --frozen" in content
    assert "--no-dev" in content
    assert "--extra temporal" in content
    assert "--no-emit-project" in content
    assert "--no-emit-package libsql-experimental" in content
    assert "--no-emit-package sqlalchemy-libsql" in content
    assert "--no-hashes" not in content
    assert "uv pip install --system -r /tmp/seeknal-worker-requirements.txt" in content
    assert "uv pip install --system --no-deps ." in content

    # Old unpinned resolution block must be gone
    assert "importlib.metadata.requires" not in content
    assert "/tmp/seeknal-worker-deps.txt" not in content
    assert "temporalio>=1.9.0" not in content
    assert "aiohttp>=3.9.0" not in content


def test_dockerfile_runs_check_worker_env_with_expected_pydantic_ai_slim() -> None:
    content = DOCKERFILE_WORKER.read_text(encoding="utf-8")
    assert "check_worker_env.py" in content
    assert "--expect pydantic-ai-slim==1.107.4" in content


def test_check_script_parses_real_uv_lock() -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)

    assert locked["pydantic-ai-slim"] == "1.107.4"
    assert locked["pydantic-graph"] == "1.107.4"
    assert "temporalio" in locked
    for pkg in mod.KEY_PACKAGES:
        assert pkg in locked, f"Expected key package {pkg} in uv.lock"


def test_check_script_passes_on_synthetic_match(capsys: pytest.CaptureFixture[str]) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)
    fake_installed = {pkg: locked[pkg] for pkg in mod.KEY_PACKAGES}

    errors = mod.check_worker_environment(
        locked,
        installed_versions=fake_installed,
        expected=["pydantic-ai-slim==1.107.4"],
    )
    assert errors == []

    rc = mod.main(
        [str(UV_LOCK_PATH), "--expect", "pydantic-ai-slim==1.107.4"],
        installed_versions=fake_installed,
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "pydantic-ai-slim==1.107.4" in captured.out


def test_check_script_fails_on_synthetic_version_mismatch(
    capsys: pytest.CaptureFixture[str],
) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)
    fake_installed = {pkg: locked[pkg] for pkg in mod.KEY_PACKAGES}
    fake_installed["pydantic-ai-slim"] = "1.108.0"

    errors = mod.check_worker_environment(
        locked,
        installed_versions=fake_installed,
        expected=["pydantic-ai-slim==1.107.4"],
    )
    assert errors
    assert any("pydantic-ai-slim" in err and "1.108.0" in err for err in errors)

    rc = mod.main(
        [str(UV_LOCK_PATH), "--expect", "pydantic-ai-slim==1.107.4"],
        installed_versions=fake_installed,
    )
    assert rc != 0
    captured = capsys.readouterr()
    assert "pydantic-ai-slim" in captured.err


def test_check_script_fails_when_libsql_experimental_is_installed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)
    fake_installed = {pkg: locked[pkg] for pkg in mod.KEY_PACKAGES}
    fake_installed["libsql-experimental"] = "0.0.55"

    errors = mod.check_worker_environment(
        locked,
        installed_versions=fake_installed,
        expected=["pydantic-ai-slim==1.107.4"],
    )
    assert errors
    assert any("libsql-experimental" in err for err in errors)

    rc = mod.main(
        [str(UV_LOCK_PATH), "--expect", "pydantic-ai-slim==1.107.4"],
        installed_versions=fake_installed,
    )
    assert rc != 0
    captured = capsys.readouterr()
    assert "libsql-experimental" in captured.err


def test_workflow_triggers_on_uv_lock_changes() -> None:
    workflow = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    on_section = workflow.get("on") or workflow.get(True)
    assert isinstance(on_section, dict)

    pr_paths = on_section["pull_request"]["paths"]
    push_paths = on_section["push"]["paths"]

    assert "uv.lock" in pr_paths
    assert "uv.lock" in push_paths
