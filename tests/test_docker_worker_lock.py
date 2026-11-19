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


def _single_version(versions: set[str]) -> str:
    assert len(versions) == 1
    return next(iter(versions))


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


def test_dockerfile_copies_uv_lock_and_installs_from_locked_export() -> None:
    content = DOCKERFILE_WORKER.read_text(encoding="utf-8")

    # uv.lock must be copied into the build context, and docs/cli must not be required
    assert re.search(r"^COPY\s+.*\buv\.lock\b", content, re.MULTILINE)
    assert "docs/cli" not in content

    # Install uses uv export --locked with temporal extra and libsql exclusions
    assert "uv export --locked" in content
    assert "--frozen" not in content
    assert "uv sync" not in content
    assert "--no-dev" in content
    assert "--extra temporal" in content
    assert "--no-emit-project" in content
    assert "--no-emit-package libsql-experimental" in content
    assert "--no-emit-package sqlalchemy-libsql" in content
    assert "--no-hashes" not in content

    req_install = "uv pip install --system -r /tmp/seeknal-worker-requirements.txt"
    proj_install = "uv pip install --system --no-deps ."
    filtered_check = "python /tmp/check_worker_env.py /opt/seeknal/uv.lock --pip-check"
    assert req_install in content
    assert proj_install in content
    assert filtered_check in content
    assert "uv pip check" not in content
    assert content.index(req_install) < content.index(proj_install) < content.index(filtered_check)

    # Old unpinned resolution block must be gone
    assert "importlib.metadata.requires" not in content
    assert "/tmp/seeknal-worker-deps.txt" not in content
    assert "temporalio>=1.9.0" not in content
    assert "aiohttp>=3.9.0" not in content


def test_dockerfile_runs_check_worker_env_without_expect() -> None:
    content = DOCKERFILE_WORKER.read_text(encoding="utf-8")
    assert "python /tmp/check_worker_env.py /opt/seeknal/uv.lock --pip-check" in content
    assert "--expect" not in content


def test_check_script_parses_real_uv_lock() -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)

    assert locked["pydantic-ai-slim"] == {"1.107.4"}
    assert locked["pydantic-graph"] == {"1.107.4"}
    assert locked["pyiceberg"] == {"0.11.1"}
    assert "temporalio" in locked
    for pkg in mod.KEY_PACKAGES:
        assert pkg in locked and locked[pkg], f"Expected key package {pkg} in uv.lock"


def test_pep503_name_normalisation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_check_worker_env_module()

    assert mod.normalize_package_name("Pydantic_AI.Slim") == "pydantic-ai-slim"
    assert mod.normalize_package_name("pydantic--ai__slim..test") == "pydantic-ai-slim-test"

    # Non-normalized lock names, installed names, and --expect names all normalize via PEP 503
    custom_lock = tmp_path / "uv.lock"
    raw_names = {
        "pydantic-ai-slim": "Pydantic_AI.Slim",
        "pydantic-graph": "Pydantic.Graph",
        "pydantic-deep": "pydantic_deep",
        "google-genai": "Google__GenAI",
        "openai": "OpenAI",
        "temporalio": "TemporalIO",
    }
    base_locked = mod.load_locked_versions(UV_LOCK_PATH)
    lines = ["version = 1", "revision = 5"]
    for pkg in mod.KEY_PACKAGES:
        ver = _single_version(base_locked[pkg])
        lines.extend(["[[package]]", f'name = "{raw_names[pkg]}"', f'version = "{ver}"'])
    custom_lock.write_text("\n".join(lines) + "\n", encoding="utf-8")

    parsed = mod.load_locked_versions(custom_lock)
    assert parsed["pydantic-ai-slim"] == {"1.107.4"}

    unnormalized_installed = {
        raw_names[pkg]: _single_version(base_locked[pkg])
        for pkg in mod.KEY_PACKAGES
    }

    errors = mod.check_worker_environment(
        parsed,
        installed_versions=unnormalized_installed,
        expected=["Pydantic_AI.Slim==1.107.4"],
    )
    assert errors == []

    rc = mod.main(
        [str(custom_lock), "--expect", "Pydantic_AI.Slim==1.107.4"],
        installed_versions=unnormalized_installed,
    )
    assert rc == 0
    assert "pydantic-ai-slim==1.107.4" in capsys.readouterr().out


def test_check_script_passes_on_synthetic_match(capsys: pytest.CaptureFixture[str]) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)
    fake_installed = {pkg: _single_version(locked[pkg]) for pkg in mod.KEY_PACKAGES}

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
    fake_installed = {pkg: _single_version(locked[pkg]) for pkg in mod.KEY_PACKAGES}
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


def test_expect_fails_when_lock_or_installed_differs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)

    # Case 1: lock and installed both have a newer version (e.g. 1.200.0),
    # but --expect pydantic-ai-slim==1.107.4 is passed -> must fail.
    bumped_lock = tmp_path / "uv.lock"
    lines = ["version = 1", "revision = 5"]
    for pkg in mod.KEY_PACKAGES:
        ver = "1.200.0" if pkg == "pydantic-ai-slim" else _single_version(locked[pkg])
        lines.extend(["[[package]]", f'name = "{pkg}"', f'version = "{ver}"'])
    bumped_lock.write_text("\n".join(lines) + "\n", encoding="utf-8")

    bumped_installed = {
        pkg: ("1.200.0" if pkg == "pydantic-ai-slim" else _single_version(locked[pkg]))
        for pkg in mod.KEY_PACKAGES
    }

    rc_lock_differs = mod.main(
        [str(bumped_lock), "--expect", "pydantic-ai-slim==1.107.4"],
        installed_versions=bumped_installed,
    )
    assert rc_lock_differs != 0
    err_lock = capsys.readouterr().err
    assert "pydantic-ai-slim" in err_lock and "1.107.4" in err_lock

    # Case 2: lock has 1.107.4, installed has 1.200.0, --expect pydantic-ai-slim==1.107.4 -> must fail.
    rc_installed_differs = mod.main(
        [str(UV_LOCK_PATH), "--expect", "pydantic-ai-slim==1.107.4"],
        installed_versions=bumped_installed,
    )
    assert rc_installed_differs != 0
    err_installed = capsys.readouterr().err
    assert "pydantic-ai-slim" in err_installed and "1.200.0" in err_installed


def test_without_expect_different_but_matching_lock_and_installed_passes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_check_worker_env_module()
    assert not hasattr(mod, "DEFAULT_EXPECTATIONS")

    locked = mod.load_locked_versions(UV_LOCK_PATH)
    bumped_lock = tmp_path / "uv.lock"
    lines = ["version = 1", "revision = 5"]
    for pkg in mod.KEY_PACKAGES:
        ver = "1.200.0" if pkg == "pydantic-ai-slim" else _single_version(locked[pkg])
        lines.extend(["[[package]]", f'name = "{pkg}"', f'version = "{ver}"'])
    bumped_lock.write_text("\n".join(lines) + "\n", encoding="utf-8")

    bumped_installed = {
        pkg: ("1.200.0" if pkg == "pydantic-ai-slim" else _single_version(locked[pkg]))
        for pkg in mod.KEY_PACKAGES
    }

    errors = mod.check_worker_environment(
        mod.load_locked_versions(bumped_lock),
        installed_versions=bumped_installed,
    )
    assert errors == []

    rc = mod.main([str(bumped_lock)], installed_versions=bumped_installed)
    assert rc == 0
    out = capsys.readouterr().out
    assert "pydantic-ai-slim==1.200.0" in out


def test_multi_version_package_entries_in_uv_lock(tmp_path: Path) -> None:
    mod = _load_check_worker_env_module()
    base_locked = mod.load_locked_versions(UV_LOCK_PATH)

    multi_lock = tmp_path / "uv.lock"
    lines = ["version = 1", "revision = 5"]
    for pkg in mod.KEY_PACKAGES:
        if pkg == "openai":
            for ver in ("2.31.0", "2.32.0"):
                lines.extend(["[[package]]", f'name = "{pkg}"', f'version = "{ver}"'])
        else:
            ver = _single_version(base_locked[pkg])
            lines.extend(["[[package]]", f'name = "{pkg}"', f'version = "{ver}"'])
    multi_lock.write_text("\n".join(lines) + "\n", encoding="utf-8")

    parsed = mod.load_locked_versions(multi_lock)
    assert parsed["openai"] == {"2.31.0", "2.32.0"}

    # Installed version matching the first locked entry is accepted
    installed_first = {
        pkg: ("2.31.0" if pkg == "openai" else _single_version(base_locked[pkg]))
        for pkg in mod.KEY_PACKAGES
    }
    assert mod.check_worker_environment(parsed, installed_versions=installed_first) == []

    # Installed version matching the second locked entry is accepted
    installed_second = {
        pkg: ("2.32.0" if pkg == "openai" else _single_version(base_locked[pkg]))
        for pkg in mod.KEY_PACKAGES
    }
    assert mod.check_worker_environment(parsed, installed_versions=installed_second) == []

    # Installed version matching neither locked entry is rejected
    installed_other = {
        pkg: ("2.99.0" if pkg == "openai" else _single_version(base_locked[pkg]))
        for pkg in mod.KEY_PACKAGES
    }
    errors = mod.check_worker_environment(parsed, installed_versions=installed_other)
    assert any("openai" in err and "2.99.0" in err for err in errors)


def test_check_script_fails_when_libsql_experimental_is_installed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)
    fake_installed = {pkg: _single_version(locked[pkg]) for pkg in mod.KEY_PACKAGES}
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


def test_pip_check_filtering(capsys: pytest.CaptureFixture[str]) -> None:
    mod = _load_check_worker_env_module()
    locked = mod.load_locked_versions(UV_LOCK_PATH)
    fake_installed = {pkg: _single_version(locked[pkg]) for pkg in mod.KEY_PACKAGES}

    allowed_only_output = (
        "Checked 162 packages in 8ms\n"
        "Found 2 incompatibilities\n"
        "The package `seeknal` requires `libsql-experimental>=0.0.41`, but it's not installed\n"
        "The package `seeknal` requires `sqlalchemy-libsql>=0.1.0`, but it's not installed\n"
    )
    assert mod.check_pip_check_output(allowed_only_output) == []
    assert (
        mod.check_worker_environment(
            locked,
            installed_versions=fake_installed,
            pip_check=True,
            pip_check_output=allowed_only_output,
        )
        == []
    )
    rc_allowed = mod.main(
        [str(UV_LOCK_PATH), "--pip-check"],
        installed_versions=fake_installed,
        pip_check_output=allowed_only_output,
    )
    assert rc_allowed == 0
    capsys.readouterr()

    # Normalised package name matching (not version text)
    normalized_variant_output = (
        "The package `Seeknal` requires `LibSQL_Experimental>=99.0`, but it's not installed\n"
        "The package `seeknal` requires `SQLAlchemy.LibSQL~=0.9.0`, but it's not installed\n"
    )
    assert mod.check_pip_check_output(normalized_variant_output) == []

    # Empty output -> pass
    assert mod.check_pip_check_output("") == []
    rc_empty = mod.main(
        [str(UV_LOCK_PATH), "--pip-check"],
        installed_versions=fake_installed,
        pip_check_output="",
    )
    assert rc_empty == 0
    capsys.readouterr()

    # Allowed lines plus another missing dependency -> fail
    extra_missing_output = (
        allowed_only_output
        + "The package `seeknal` requires `pydantic>=2.0.0`, but it's not installed\n"
    )
    missing_problems = mod.check_pip_check_output(extra_missing_output)
    assert len(missing_problems) == 1
    assert "pydantic>=2.0.0" in missing_problems[0]
    rc_missing = mod.main(
        [str(UV_LOCK_PATH), "--pip-check"],
        installed_versions=fake_installed,
        pip_check_output=extra_missing_output,
    )
    assert rc_missing != 0
    assert "pydantic>=2.0.0" in capsys.readouterr().err

    # Allowed lines plus a version conflict -> fail
    conflict_output = (
        allowed_only_output
        + "The package `pydantic-ai-slim` requires `pydantic-graph==1.107.4`, but `1.100.0` is installed\n"
    )
    conflict_problems = mod.check_pip_check_output(conflict_output)
    assert len(conflict_problems) == 1
    assert "pydantic-graph==1.107.4" in conflict_problems[0]
    rc_conflict = mod.main(
        [str(UV_LOCK_PATH), "--pip-check"],
        installed_versions=fake_installed,
        pip_check_output=conflict_output,
    )
    assert rc_conflict != 0
    assert "pydantic-graph==1.107.4" in capsys.readouterr().err

    # Version conflict on an excluded package (installed with wrong version instead of not installed) -> fail
    libsql_conflict_output = (
        "The package `seeknal` requires `libsql-experimental>=0.0.41`, but `0.0.30` is installed\n"
    )
    assert len(mod.check_pip_check_output(libsql_conflict_output)) == 1

    # Different package requiring libsql-experimental -> fail
    other_pkg_missing_libsql = (
        "The package `other-package` requires `libsql-experimental>=0.0.41`, but it's not installed\n"
    )
    assert len(mod.check_pip_check_output(other_pkg_missing_libsql)) == 1


def test_workflow_triggers_on_uv_lock_changes() -> None:
    workflow = yaml.safe_load(WORKFLOW_PATH.read_text(encoding="utf-8"))
    on_section = workflow.get("on") or workflow.get(True)
    assert isinstance(on_section, dict)

    pr_paths = on_section["pull_request"]["paths"]
    push_paths = on_section["push"]["paths"]

    assert "uv.lock" in pr_paths
    assert "uv.lock" in push_paths
