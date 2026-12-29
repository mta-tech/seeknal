"""Subprocess sandbox for executing Python code in isolation.

Generates a runner script that:
1. Opens a fresh DuckDB connection
2. Auto-registers all project parquet files as views
3. Executes agent-generated code with AST last-expression capture
4. Returns results as JSON on stdout

Uses sys.executable for subprocess isolation — packages come from the
current venv, so no dependency download is needed at runtime.
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Optional

from seeknal.ask.egress import atlas_rows_allowed
from seeknal.integrations.atlas_config import withhold_atlas


def _find_seeknal_src() -> str:
    """Find the seeknal source root for sys.path injection."""
    import seeknal
    return str(Path(seeknal.__file__).parent.parent)


_RUNNER_TEMPLATE = '''\
import ast
import json
import os
import sys
import tempfile
import traceback
from io import StringIO
from pathlib import Path

# Add seeknal to sys.path so we can import helpers
sys.path.insert(0, {seeknal_src!r})


def _strip_sensitive_env():
    """Remove secrets that imports/config loaders may have introduced."""
    for key in list(os.environ.keys()):
        key_lower = key.lower()
        if key == "SEEKNAL_CREDENTIALS_PATH" and os.environ.get("SEEKNAL_ASK_ATLAS_WITHHELD"):
            continue  # here it names a place without a login
        if any(
            marker in key_lower
            for marker in ("api_key", "secret", "token", "password", "credential")
        ):
            del os.environ[key]

# --- Data loading ---

def load_project_data(project_path: str):
    """Create a DuckDB connection with all project data registered."""
    root = Path(project_path)
    try:
        # Use the same REPL auto-registration path as execute_sql so Python
        # analysis sees both Seeknal-managed parquet outputs and read-only
        # attached database sources (for example warehouse.analytics.orders).
        from seeknal.cli.repl import REPL
        from seeknal.ask.security import configure_safe_connection

        repl = REPL(project_path=root, skip_history=True, atlas_rows=atlas_rows)
        configure_safe_connection(repl.conn)
        return repl.conn
    except Exception:
        # Fallback keeps the sandbox useful even if a project profile points at
        # an unavailable external service.
        import duckdb

        from seeknal.utils.duckdb_compat import avoid_stale_file_reads

        conn = duckdb.connect(":memory:")
        avoid_stale_file_reads(conn)
        conn.execute("SET memory_limit='256MB'")
        conn.execute("SET threads=2")

        # Register intermediate parquets (transform_*, source_*, etc.)
        intermediate = root / "target" / "intermediate"
        if intermediate.exists():
            for pq in intermediate.rglob("*.parquet"):
                safe_path = str(pq.resolve()).replace("'", "''")
                view = pq.stem.replace('"', '""')
                try:
                    conn.execute(
                        f'CREATE VIEW "{{view}}" AS '
                        f"SELECT * FROM read_parquet('{{safe_path}}')"
                    )
                except Exception:
                    pass

        # Register legacy cache parquets
        cache = root / "target" / "cache"
        if cache.exists():
            registered = {{pq.stem for pq in intermediate.rglob("*.parquet")}} if intermediate.exists() else set()
            for pq in cache.rglob("*.parquet"):
                if pq.stem not in registered:
                    safe_path = str(pq.resolve()).replace("'", "''")
                    view = pq.stem.replace('"', '""')
                    try:
                        conn.execute(
                            f'CREATE VIEW "{{view}}" AS '
                            f"SELECT * FROM read_parquet('{{safe_path}}')"
                        )
                    except Exception:
                        pass

        # Register consolidated entity parquets
        feature_store = root / "target" / "feature_store"
        if feature_store.exists():
            for entity_dir in feature_store.iterdir():
                if entity_dir.is_dir():
                    features_pq = entity_dir / "features.parquet"
                    if features_pq.exists():
                        view = f"entity_{{entity_dir.name}}".replace('"', '""')
                        safe_path = str(features_pq.resolve()).replace("'", "''")
                        try:
                            conn.execute(
                                f'CREATE VIEW "{{view}}" AS '
                                f"SELECT * FROM read_parquet('{{safe_path}}')"
                            )
                        except Exception:
                            pass

        return conn


def _split_last_expression(code):
    """Split code into body and optional last expression for eval."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return code, None

    if not tree.body:
        return code, None

    last_node = tree.body[-1]
    if not isinstance(last_node, ast.Expr):
        return code, None

    body = tree.body[:-1]
    if body:
        body_module = ast.Module(body=body, type_ignores=[])
        ast.fix_missing_locations(body_module)
        body_code = compile(body_module, "<agent>", "exec")
    else:
        body_code = None

    expr_node = ast.Expression(body=last_node.value)
    ast.fix_missing_locations(expr_node)
    expr_code = compile(expr_node, "<agent>", "eval")
    return body_code, expr_code


def _capture_plots(plot_dir):
    """Save open matplotlib figures to plot_dir."""
    try:
        import matplotlib.pyplot as plt
    except ImportError:
        return []

    fig_nums = plt.get_fignums()
    if not fig_nums:
        return []

    paths = []
    for i, fig_num in enumerate(fig_nums):
        fig = plt.figure(fig_num)
        path = os.path.join(plot_dir, f"plot_{{i}}.png")
        fig.savefig(path, dpi=150, bbox_inches="tight", facecolor="white")
        paths.append(path)

    plt.close("all")
    return paths


# --- Main execution ---

project_path = {project_path!r}
atlas_rows = {atlas_rows!r}
plot_dir = {plot_dir!r}
os.makedirs(plot_dir, exist_ok=True)

# Set up namespace
_raw_conn = load_project_data(project_path)
_strip_sensitive_env()
from seeknal.ask.agents.tools._safe_connection import SafeConnection
conn = SafeConnection(_raw_conn)

try:
    import pandas as pd
except ImportError:
    pd = None

try:
    import numpy as np
except ImportError:
    np = None

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    plt = None
    matplotlib = None

try:
    import sklearn
except ImportError:
    sklearn = None

try:
    import scipy
except ImportError:
    scipy = None

namespace = {{
    "conn": conn,
    "pd": pd,
    "np": np,
    "plt": plt,
    "matplotlib": matplotlib,
    "sklearn": sklearn,
    "scipy": scipy,
}}

# The agent code to execute
agent_code = {agent_code!r}

# Execute with output capture
captured = StringIO()
namespace["print"] = lambda *a, **kw: print(*a, file=captured, **kw)

value = None
error = None
plots = []

body_code, expr_code = _split_last_expression(agent_code)

try:
    if isinstance(body_code, str):
        exec(compile(body_code, "<agent>", "exec"), namespace)
    else:
        if body_code is not None:
            exec(body_code, namespace)
        if expr_code is not None:
            value = eval(expr_code, namespace)
except Exception:
    error = traceback.format_exc()

# Capture plots
try:
    plots = _capture_plots(plot_dir)
except Exception:
    pass

# Format value
value_str = None
if error is None and value is not None:
    value_str = repr(value) if not isinstance(value, str) else value
    if len(value_str) > 5000:
        value_str = value_str[:5000] + "\\n... (truncated)"

# Output result as JSON on stdout
result = {{
    "value": value_str,
    "stdout": captured.getvalue(),
    "error": error,
    "plots": plots,
}}
json.dump(result, sys.stdout)
'''


def execute_in_sandbox(
    code: str,
    project_path: Path,
    timeout: int = 30,
) -> str:
    """Execute Python code in an isolated subprocess.

    Uses sys.executable to run a generated script in a separate process,
    providing process isolation with killable timeout. Packages come from
    the current venv — no dependency download needed.

    Args:
        code: Python code to execute.
        project_path: Path to the seeknal project root.
        timeout: Maximum execution time in seconds.

    Returns:
        Formatted result string for the agent.
    """
    if not code or not code.strip():
        return "No code provided."

    # Resolve to absolute so paths work correctly with cwd
    project_path = project_path.resolve()

    # Set up session-scoped paths (avoids conflicts between concurrent sessions)
    from seeknal.ask.agents.tools._context import get_tool_context

    try:
        session_id = get_tool_context().session_id
    except RuntimeError:
        session_id = "default"

    target_dir = project_path / "target"
    runner_dir = target_dir / f".ask_sandbox_{session_id}"
    runner_dir.mkdir(parents=True, exist_ok=True)
    plot_dir = str(target_dir / f".ask_plots_{session_id}")

    # Generate runner script
    runner_path = runner_dir / "_runner.py"
    script_content = _RUNNER_TEMPLATE.format(
        seeknal_src=_find_seeknal_src(),
        project_path=str(project_path),
        atlas_rows=atlas_rows_allowed(),
        plot_dir=plot_dir,
        agent_code=code,
    )
    runner_path.write_text(script_content, encoding="utf-8")

    # Execute in isolated subprocess
    try:
        result = subprocess.run(
            [sys.executable, str(runner_path)],
            cwd=str(project_path),
            capture_output=True,
            text=True,
            timeout=timeout,
            env=_get_code_env(runner_dir),
        )
    except subprocess.TimeoutExpired:
        return f"Execution timed out after {timeout} seconds."
    except OSError as e:
        return f"Error launching subprocess: {e}"

    # Parse output
    if result.returncode != 0:
        # Check if there's JSON on stdout (code error, not process error)
        if result.stdout.strip():
            try:
                data = json.loads(result.stdout)
                if data.get("error"):
                    return _format_output(data)
            except json.JSONDecodeError:
                pass
        # Process-level error
        stderr = result.stderr.strip()
        if len(stderr) > 2000:
            stderr = stderr[-2000:]
        return f"Error:\n{stderr}" if stderr else f"Process exited with code {result.returncode}"

    # Parse JSON result from stdout
    try:
        data = json.loads(result.stdout)
    except json.JSONDecodeError:
        # Fallback: raw stdout
        return result.stdout[:5000] if result.stdout else "Code executed (no output)."

    return _format_output(data)


def _format_output(data: dict) -> str:
    """Format the JSON output from the subprocess into a string."""
    parts: list[str] = []

    stdout = data.get("stdout", "")
    if stdout:
        parts.append(stdout.rstrip())

    error = data.get("error")
    value = data.get("value")

    if error:
        parts.append(f"Error:\n{error}")
    elif value is not None:
        parts.append(value)

    plots = data.get("plots", [])
    if plots:
        plot_list = "\n".join(f"- {p}" for p in plots)
        parts.append(f"Plots saved:\n{plot_list}")

    return "\n\n".join(parts) if parts else "Code executed successfully (no output)."


def _get_sandbox_env() -> dict[str, str]:
    """Build environment for the sandbox subprocess.

    Passes through essential env vars but strips sensitive ones.
    """
    env = os.environ.copy()
    # Remove sensitive variables the LLM code shouldn't access
    for key in list(env.keys()):
        if key == "SEEKNAL_CREDENTIALS_PATH":
            # A path, not a secret. A stored login decides which Iceberg catalogs the
            # runner attaches. It drops the variable before the agent's code runs.
            continue
        key_lower = key.lower()
        if any(s in key_lower for s in ("api_key", "secret", "token", "password", "credential")):
            del env[key]
    # A project's module path would run its code inside the sandbox runner.
    from seeknal.utils.project_env import set_by_project

    if set_by_project("PYTHONPATH"):
        env.pop("PYTHONPATH", None)
    return env


def _get_code_env(folder: Path) -> dict[str, str]:
    """The sandbox environment, without Atlas when its rows may not reach the model."""
    env = _get_sandbox_env()
    if not atlas_rows_allowed():
        withhold_atlas(env, folder)
    return env


# ---------------------------------------------------------------------------
# Async variant with auto-background support
# ---------------------------------------------------------------------------

async def async_execute_in_sandbox(
    code: str,
    project_path: Path,
    timeout: int = 30,
) -> str:
    """Async version of :func:`execute_in_sandbox` with auto-background.

    If the subprocess runs longer than the configured background threshold,
    it is moved to a background task and the tool returns immediately.
    """
    if not code or not code.strip():
        return "No code provided."

    project_path = project_path.resolve()

    from seeknal.ask.agents.tools._context import get_tool_context

    try:
        ctx = get_tool_context()
        session_id = ctx.session_id
        registry = ctx.background_registry
    except RuntimeError:
        session_id = "default"
        registry = None

    target_dir = project_path / "target"
    runner_dir = target_dir / f".ask_sandbox_{session_id}"
    runner_dir.mkdir(parents=True, exist_ok=True)
    plot_dir = str(target_dir / f".ask_plots_{session_id}")

    # Generate runner script (same as sync version)
    runner_path = runner_dir / "_runner.py"
    script_content = _RUNNER_TEMPLATE.format(
        seeknal_src=_find_seeknal_src(),
        project_path=str(project_path),
        atlas_rows=atlas_rows_allowed(),
        plot_dir=plot_dir,
        agent_code=code,
    )
    runner_path.write_text(script_content, encoding="utf-8")

    cmd = [sys.executable, str(runner_path)]
    env = _get_code_env(runner_dir)

    # Use auto-background if registry is available
    if registry is not None:
        from seeknal.ask.agents.tools._context import get_tool_context
        from seeknal.ask.background import run_with_auto_background

        result = await run_with_auto_background(
            cmd,
            tool_name="execute_python",
            description=f"Python code ({len(code)} chars)",
            registry=registry,
            cwd=str(project_path),
            env=env,
            timeout=timeout,
            background_threshold=get_tool_context().background_threshold,
        )
        if isinstance(result, str):
            # Backgrounded — return the placeholder
            return result
        stdout, stderr, returncode = result
    else:
        # Fallback: sync-style (no registry)
        try:
            result = subprocess.run(
                cmd, cwd=str(project_path), capture_output=True,
                text=True, timeout=timeout, env=env,
            )
            stdout, stderr, returncode = result.stdout, result.stderr, result.returncode
        except subprocess.TimeoutExpired:
            return f"Execution timed out after {timeout} seconds."
        except OSError as e:
            return f"Error launching subprocess: {e}"

    # Parse output (same logic as sync version)
    if returncode != 0:
        if stdout.strip():
            try:
                data = json.loads(stdout)
                if data.get("error"):
                    return _format_output(data)
            except json.JSONDecodeError:
                pass
        stderr_trimmed = stderr.strip()
        if len(stderr_trimmed) > 2000:
            stderr_trimmed = stderr_trimmed[-2000:]
        return f"Error:\n{stderr_trimmed}" if stderr_trimmed else f"Process exited with code {returncode}"

    try:
        data = json.loads(stdout)
    except json.JSONDecodeError:
        return stdout[:5000] if stdout else "Code executed (no output)."

    return _format_output(data)
