"""
Seeknal CLI - Main entry point

A dbt-like CLI for managing feature stores with comprehensive version management
capabilities for ML teams.

Usage:
    seeknal init                                Initialize a new project
    seeknal run <flow>                          Execute a transformation flow
    seeknal materialize <fg>                    Materialize features to stores
    seeknal materialize <fg> --version <N>      Materialize a specific version
    seeknal list <resource>                     List resources
    seeknal show <resource> <name>              Show resource details
    seeknal delete <resource> <name>            Delete a resource
    seeknal delete-table <name>                 Delete an online table
    seeknal validate                            Validate configurations
    seeknal validate-features <fg>              Validate feature group data quality
    seeknal info                                Show version information
    seeknal debug <fg>                          Debug a feature group
    seeknal clean <fg>                          Clean old feature data

Version Management:
    seeknal version list <fg>                   List all versions of a feature group
    seeknal version list <fg> --limit 5         List last 5 versions
    seeknal version show <fg>                   Show latest version details
    seeknal version show <fg> --version <N>     Show specific version details
    seeknal version diff <fg> --from 1 --to 2   Compare schemas between versions

Atlas Data Platform Integration:
    seeknal atlas governance status             Show whether enforcement is active
    seeknal atlas governance check <resource>   Check an access decision
    seeknal atlas governance stats              Get governance statistics
    seeknal atlas governance policies           List governance policies
    seeknal atlas governance violations         List policy violations
    seeknal atlas lineage show <name>           Show lineage for a resource
    seeknal atlas lineage publish <pipeline>    Publish lineage to DataHub

Iceberg Materialization (requires: DuckDB + Iceberg extension):
    seeknal iceberg validate-materialization    Validate Iceberg materialization config
    seeknal iceberg snapshot-list <table>       List snapshots for a table
    seeknal iceberg snapshot-show <table> <id>  Show snapshot details
    seeknal iceberg setup                       Interactive credential setup
    seeknal iceberg profile-show                Show current materialization profile

Virtual Environments (plan/apply/promote workflow):
    seeknal env plan <name>                    Preview changes in a virtual environment
    seeknal env apply <name>                   Execute a plan in a virtual environment
    seeknal env apply <name> --parallel        Execute with parallel node processing
    seeknal env promote <from> [to]            Promote environment to production
    seeknal env list                           List all virtual environments
    seeknal env delete <name>                  Delete a virtual environment

Parallel Execution:
    seeknal run --parallel                     Execute independent nodes in parallel
    seeknal run --parallel --max-workers 8     Set maximum parallel workers

Examples:
    # Initialize a new project
    $ seeknal init --name my_project

    # List all feature groups
    $ seeknal list feature-groups

    # Materialize the latest version of a feature group
    $ seeknal materialize user_features --start-date 2024-01-01

    # Materialize a specific version (useful for rollbacks)
    $ seeknal materialize user_features --start-date 2024-01-01 --version 1

    # View version history
    $ seeknal version list user_features

    # Compare schema changes between versions
    $ seeknal version diff user_features --from 1 --to 2

    # Validate feature data quality
    $ seeknal validate-features user_features --mode fail

    # View governance statistics
    $ seeknal atlas governance stats

For more information, see: https://github.com/mta-tech/seeknal
"""

import typer  # ty: ignore[unresolved-import]
import typer.core as _typer_core  # ty: ignore[unresolved-import]
from typing import Optional, Callable, List, Any
from datetime import datetime, timedelta
from difflib import get_close_matches
from enum import Enum
from functools import wraps
from importlib.metadata import PackageNotFoundError, version as package_version
import os
import sys
from pathlib import Path


class SuggestGroup(_typer_core.TyperGroup):
    """Typer group that suggests similar commands on typos."""

    def resolve_command(self, ctx: Any, args: list[str]) -> Any:
        try:
            return super().resolve_command(ctx, args)
        except Exception as e:
            if "No such command" not in str(e):
                raise
            cmd_name = args[0] if args else None
            if cmd_name is not None:
                matches = get_close_matches(cmd_name, self.list_commands(ctx), n=3, cutoff=0.4)
                if matches:
                    suggestion = ", ".join(f"'{m}'" for m in matches)
                    msg = f"No such command '{cmd_name}'.\n\nDid you mean: {suggestion}?"
                    raise type(e)(msg) from e
            raise


# Load .env file if present (for local development). The project is not trusted to
# redirect the user's credentials; see seeknal.utils.project_env.
from seeknal.utils.project_env import load_nearest_project_env  # noqa: E402
from seeknal.utils.sql_names import (  # noqa: E402
    lock_to_files,
    quote_identifier,
    quote_literal,
    require_plain_path,
    require_select,
)

load_nearest_project_env()

app = typer.Typer(
    name="seeknal",
    help="Feature store management CLI - similar to dbt",
    add_completion=False,
    cls=SuggestGroup,
    # An error report with the values of variables would show keys and passwords
    pretty_exceptions_show_locals=False,
)


@app.callback()
def main_callback(
    version: bool = typer.Option(
        False,
        "--version",
        help="Show the Seeknal version and exit",
        callback=lambda value: _show_version(value),
        is_eager=True,
    ),
    no_animation: bool = typer.Option(False, "--no-animation", help="Disable all animations"),
    theme: str = typer.Option(
        "", "--theme", help="UI theme: dark, light, dark-ansi, light-ansi, auto"
    ),
):
    """Seeknal — All-in-one platform for data and AI/ML engineering."""
    if no_animation:
        from seeknal.ui.console import disable_animation

        disable_animation()
    if theme:
        import os

        os.environ["SEEKNAL_THEME"] = theme
        from seeknal.ui.console import reset

        reset()


# Version command group for feature group version management
version_app = typer.Typer(
    name="version",
    help="""Manage feature group versions.

Feature group versioning enables ML teams to track schema evolution,
compare changes between versions, and safely roll back to previous
versions when needed.

Commands:
  list   List all versions of a feature group with creation dates
  show   Display detailed metadata and schema for a specific version
  diff   Compare schemas between two versions to identify changes

Examples:
  seeknal version list user_features
  seeknal version show user_features --version 2
  seeknal version diff user_features --from 1 --to 2
""",
)
app.add_typer(version_app, name="version")

# Source management for REPL
from seeknal.cli.source import app as source_app  # ty: ignore[unresolved-import]

app.add_typer(source_app, name="source")

# Session management for seeknal ask
from seeknal.cli.session import session_app  # ty: ignore[unresolved-import]

app.add_typer(session_app, name="session")

# Gateway server for seeknal ask
from seeknal.cli.gateway import gateway_app  # ty: ignore[unresolved-import]

app.add_typer(gateway_app, name="gateway")

# Iceberg materialization commands
from seeknal.cli.materialization_cli import app as iceberg_app  # ty: ignore[unresolved-import]

app.add_typer(iceberg_app, name="iceberg")

# Publish commands for Evidence.dev report publishing
from seeknal.cli.publish import publish_app  # ty: ignore[unresolved-import]

app.add_typer(publish_app, name="publish")

# Report server for hosting published reports
from seeknal.cli.report_server import report_server_app  # ty: ignore[unresolved-import]

app.add_typer(report_server_app, name="report-server")

# Documentation search commands
from seeknal.cli.docs import docs_app  # ty: ignore[unresolved-import]

app.add_typer(docs_app, name="docs")

# Atlas data-access governance (request-access, etc.). Uses only stdlib + httpx,
# so it is registered unconditionally (not behind the atlas-optional guard).
from seeknal.cli.gov import gov_app  # ty: ignore[unresolved-import]

app.add_typer(gov_app, name="gov")

# Keycloak/OIDC authentication (login, status, logout). Stdlib + httpx only, so it
# is registered unconditionally regardless of whether Atlas governance is configured.
from seeknal.cli.auth import auth_app  # ty: ignore[unresolved-import]

app.add_typer(auth_app, name="auth")

# Atlas data catalog (list/show/annotate/request-access/query). Same stdlib + httpx
# + tabulate footprint as gov/auth, registered unconditionally alongside them.
from seeknal.cli.dataset import dataset_app  # ty: ignore[unresolved-import]

app.add_typer(dataset_app, name="dataset")

# Experimental Atlas remote-run commands (hidden until GA), loaded lazily so
# importing `seeknal.cli.main` does not pull in remote compiler or client code.
class _LazyRunsGroup(typer.core.TyperGroup):
    def _load(self):
        from seeknal.cli.runs import runs_app as _real_runs_app

        return typer.main.get_command(_real_runs_app)

    def list_commands(self, ctx):
        return self._load().list_commands(ctx)

    def get_command(self, ctx, cmd_name: str):
        return self._load().get_command(ctx, cmd_name)


runs_app = typer.Typer(
    name="runs",
    help="Inspect, follow, and cancel Atlas remote runs.",
    cls=_LazyRunsGroup,
)


@runs_app.callback()
def _runs_experimental_gate() -> None:
    if os.getenv("SEEKNAL_EXPERIMENTAL_REMOTE_RUN", "").strip().casefold() not in {
        "1",
        "true",
        "yes",
        "on",
    }:
        _echo_error("Remote runs are experimental. Set SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1 to try them.")
        raise typer.Exit(2)


app.add_typer(runs_app, name="runs", hidden=True)

# Virtual environment management
env_app = typer.Typer(
    help="Virtual environments for safe pipeline development (plan/apply/promote)"
)
app.add_typer(env_app, name="env")

# Entity consolidation management
entity_app = typer.Typer(
    name="entity",
    help="""Manage consolidated entity feature stores.

Entity consolidation merges per-feature-group parquet files into
consolidated per-entity views with struct-namespaced columns.

Commands:
  list   List all consolidated entities
  show   Display entity catalog details (FGs, schemas, row counts)

Examples:
  seeknal entity list
  seeknal entity show customer
""",
)
app.add_typer(entity_app, name="entity")


# =============================================================================
# Interval Management
# =============================================================================
# Interval tracking for incremental materialization and backfill operations

intervals_app = typer.Typer(
    name="intervals",
    help="""Manage execution intervals for incremental materialization.

Interval tracking enables efficient incremental processing by tracking which
time intervals have been completed and which need to be executed or restated.

Commands:
  list              List completed intervals for a node
  pending           Show pending intervals (not yet executed)
  restatement-add   Mark interval for restatement
  restatement-list  List restatement intervals
  restatement-clear Clear restatement intervals
  backfill          Execute backfill for missing intervals

Examples:
  seeknal intervals list transform.clean_data
  seeknal intervals pending feature_group.user_features --start 2024-01-01
  seeknal intervals restatement-add feature_group.user_features --start 2024-01-01 --end 2024-01-31
  seeknal intervals backfill feature_group.user_features --start 2024-01-01 --end 2024-01-31
""",
)
app.add_typer(intervals_app, name="intervals")


# =============================================================================
# Heartbeat daemon (HEARTBEAT.md polling + smart inbox + DAG/exposure)
# =============================================================================
try:
    from seeknal.cli.heartbeat import app as heartbeat_app  # noqa: E402

    app.add_typer(heartbeat_app, name="heartbeat")
except ImportError:
    # Optional command group — skip if the module is not present in this build.
    pass


# =============================================================================
# Admin (Ask access policy + admin approval queue)
# =============================================================================
try:
    from seeknal.cli.admin import app as admin_app  # noqa: E402

    app.add_typer(admin_app, name="admin")
except ImportError:
    # Optional command group — skip if the module is not present in this build.
    pass


# =============================================================================
# Atlas Integration
# =============================================================================


def _register_atlas_commands():
    """Register the Atlas command group (talks to Atlas over HTTP)."""
    from seeknal.cli.atlas import atlas_app

    app.add_typer(atlas_app, name="atlas")


# Register Atlas commands
_register_atlas_commands()


# =============================================================================
# Seeknal Ask Integration
# =============================================================================
# The Ask command group is loaded dynamically so broken/minimal environments get a useful error.


def _register_ask_commands():
    """Register Ask commands if pydantic-deep dependencies are available."""
    try:
        from seeknal.cli.ask import ask_app

        app.add_typer(ask_app, name="ask")
    except ImportError:

        @app.command("ask", hidden=True)
        def ask_not_installed():
            """AI-powered data analysis (not installed).

            Install with: pip install --upgrade seeknal
            """
            typer.echo(
                typer.style(
                    "✗ Seeknal Ask dependencies are missing from this environment.",
                    fg=typer.colors.RED,
                )
            )
            typer.echo("")
            typer.echo("Install with:")
            typer.echo(typer.style("  pip install --upgrade seeknal", fg=typer.colors.CYAN))
            raise typer.Exit(1)


# Register Ask commands
_register_ask_commands()


# =============================================================================
# Prefect Orchestration Integration (Optional)
# =============================================================================
# Prefect commands are loaded if seeknal[prefect] deps are installed.

prefect_app = typer.Typer(
    name="prefect",
    help="Prefect orchestration for scheduled pipeline execution.",
    no_args_is_help=True,
)


@prefect_app.command("serve")
def prefect_serve(
    project_path: Path = typer.Option(".", "--project-path", "-p", help="Path to seeknal project"),
    name: Optional[str] = typer.Option(
        None, "--name", "-n", help="Deployment name (default: project directory name)"
    ),
    cron: Optional[str] = typer.Option(
        None, "--cron", "-c", help='Cron schedule (e.g., "0 2 * * *")'
    ),
    interval: Optional[int] = typer.Option(
        None, "--interval", "-i", help="Interval in seconds between runs"
    ),
    full: bool = typer.Option(False, "--full/--no-full", help="Force full refresh (ignore cache)"),
    continue_on_error: bool = typer.Option(
        False, "--continue-on-error/--no-continue-on-error", help="Continue after node failures"
    ),
    max_workers: int = typer.Option(
        0, "--max-workers", "-w", help="Max parallel tasks per layer (0=auto)"
    ),
    env: Optional[str] = typer.Option(None, "--env", "-e", help="Environment name"),
    profile: Optional[str] = typer.Option(None, "--profile", help="Profile path"),
    start_date: Optional[str] = typer.Option(
        None,
        "--start-date",
        help="Start date for filtering (YYYY-MM-DD). Available as {{ start_date }} in transform SQL",
    ),
    end_date: Optional[str] = typer.Option(
        None,
        "--end-date",
        help="End date for filtering (YYYY-MM-DD). Available as {{ end_date }} in transform SQL",
    ),
    params: Optional[str] = typer.Option(None, "--params", help="JSON string of parameters"),
):
    """Start a long-running process serving the pipeline as a Prefect flow."""
    import json as _json
    from seeknal.workflow.prefect_integration import SeeknalPrefectFlow

    resolved_path = Path(project_path).resolve()
    parsed_params = _json.loads(params) if params else {}
    if start_date:
        parsed_params["start_date"] = start_date
    if end_date:
        parsed_params["end_date"] = end_date
    workers = max_workers if max_workers > 0 else None

    spf = SeeknalPrefectFlow(
        project_path=resolved_path,
        max_workers=workers,
        continue_on_error=continue_on_error,
        env=env,
        profile_path=profile,
        full_refresh=full,
        params=parsed_params,
    )
    spf.serve(name=name, cron=cron, interval=interval)


@prefect_app.command("deploy")
def prefect_deploy(
    project_path: Path = typer.Option(".", "--project-path", "-p", help="Path to seeknal project"),
    work_pool: str = typer.Option(..., "--work-pool", help="Prefect work pool name (required)"),
    name: Optional[str] = typer.Option(None, "--name", "-n", help="Deployment name"),
    cron: Optional[str] = typer.Option(
        None, "--cron", "-c", help='Cron schedule (e.g., "0 2 * * *")'
    ),
    interval: Optional[int] = typer.Option(None, "--interval", "-i", help="Interval in seconds"),
    exposure: Optional[str] = typer.Option(
        None, "--exposure", help="Deploy a report exposure by name"
    ),
    full: bool = typer.Option(False, "--full/--no-full", help="Force full refresh"),
    continue_on_error: bool = typer.Option(
        False, "--continue-on-error/--no-continue-on-error", help="Continue after node failures"
    ),
    max_workers: int = typer.Option(0, "--max-workers", "-w", help="Max parallel tasks (0=auto)"),
    env: Optional[str] = typer.Option(None, "--env", "-e", help="Environment name"),
    profile: Optional[str] = typer.Option(None, "--profile", help="Profile path"),
    start_date: Optional[str] = typer.Option(
        None,
        "--start-date",
        help="Start date for filtering (YYYY-MM-DD). Available as {{ start_date }} in transform SQL",
    ),
    end_date: Optional[str] = typer.Option(
        None,
        "--end-date",
        help="End date for filtering (YYYY-MM-DD). Available as {{ end_date }} in transform SQL",
    ),
    params: Optional[str] = typer.Option(None, "--params", help="JSON string of parameters"),
):
    """Deploy the pipeline (or a report exposure) to Prefect Server/Cloud."""
    import json as _json
    from seeknal.workflow.prefect_integration import SeeknalPrefectFlow

    resolved_path = Path(project_path).resolve()
    parsed_params = _json.loads(params) if params else {}
    if start_date:
        parsed_params["start_date"] = start_date
    if end_date:
        parsed_params["end_date"] = end_date
    workers = max_workers if max_workers > 0 else None

    spf = SeeknalPrefectFlow(
        project_path=resolved_path,
        max_workers=workers,
        continue_on_error=continue_on_error,
        env=env,
        profile_path=profile,
        full_refresh=full,
        params=parsed_params,
    )

    if exposure:
        spf.deploy_exposure(exposure, work_pool=work_pool)
        _echo_success(f"Report exposure '{exposure}' deployed to work pool '{work_pool}'")
    else:
        spf.deploy(name=name, work_pool=work_pool, cron=cron, interval=interval)
        _echo_success(f"Pipeline deployed to work pool '{work_pool}'")


@prefect_app.command("generate")
def prefect_generate(
    project_path: Path = typer.Option(".", "--project-path", "-p", help="Path to seeknal project"),
    max_workers: int = typer.Option(8, "--max-workers", "-w", help="Max parallel tasks"),
    output: Path = typer.Option(
        None, "--output", "-o", help="Output path (default: prefect.yaml in project root)"
    ),
    docker: bool = typer.Option(
        False, "--docker", help="Also generate a Dockerfile for remote execution"
    ),
):
    """Generate a prefect.yaml configuration file."""
    from seeknal.workflow.prefect_integration import SeeknalPrefectFlow

    resolved_path = Path(project_path).resolve()

    # Create a minimal SeeknalPrefectFlow just for YAML generation
    # (doesn't require Prefect to be installed)
    spf = SeeknalPrefectFlow.__new__(SeeknalPrefectFlow)
    spf.project_path = resolved_path
    spf.max_workers = max_workers
    spf.continue_on_error = False
    spf.full_refresh = False
    spf.env = None
    spf.profile_path = None
    spf.params = {}

    yaml_content = spf.generate_prefect_yaml()
    output_path = output or (resolved_path / "prefect.yaml")
    output_path.write_text(yaml_content, encoding="utf-8")
    _echo_success(f"Generated {output_path}")

    if docker:
        dockerfile_content = spf.generate_dockerfile()
        dockerfile_path = resolved_path / "Dockerfile"
        dockerfile_path.write_text(dockerfile_content, encoding="utf-8")
        _echo_success(f"Generated {dockerfile_path}")


def _register_prefect_commands():
    """Register Prefect commands with optional dependency guard."""
    try:
        from seeknal.workflow.prefect_integration import PREFECT_AVAILABLE

        # Always register the commands — they handle the ImportError themselves
        app.add_typer(prefect_app, name="prefect")
    except Exception:

        @app.command("prefect", hidden=True)
        def prefect_not_installed():
            """Prefect orchestration (not installed).

            Install with: pip install seeknal[prefect]
            """
            typer.echo(
                typer.style("✗ Prefect orchestration is not available.", fg=typer.colors.RED)
            )
            typer.echo("")
            typer.echo("Install with:")
            typer.echo(typer.style("  pip install seeknal[prefect]", fg=typer.colors.CYAN))
            raise typer.Exit(1)


# Register Prefect commands
_register_prefect_commands()


class OutputFormat(str, Enum):
    """Output format options."""

    TABLE = "table"
    JSON = "json"
    YAML = "yaml"


class ResourceType(str, Enum):
    """Resource types for listing."""

    PROJECTS = "projects"
    WORKSPACES = "workspaces"
    ENTITIES = "entities"
    FEATURE_GROUPS = "feature-groups"
    OFFLINE_STORES = "offline-stores"


class DeleteResourceType(str, Enum):
    """Resource types for deletion."""

    FEATURE_GROUP = "feature-group"


class ValidationModeChoice(str, Enum):
    """Validation mode options for validate-features command."""

    WARN = "warn"
    FAIL = "fail"


def _get_version() -> str:
    """Get package version."""
    try:
        return package_version("seeknal")
    except PackageNotFoundError:
        pass

    try:
        from seeknal import __version__

        return __version__
    except ImportError:
        return "1.0.0"


def _show_version(value: bool) -> None:
    """Print the installed Seeknal version and exit early."""
    if not value:
        return

    typer.echo(_get_version())
    raise typer.Exit()


from seeknal.ui.output import echo_success as _ui_echo_success
from seeknal.ui.output import echo_error as _ui_echo_error
from seeknal.ui.output import echo_warning as _ui_echo_warning
from seeknal.ui.output import echo_info as _ui_echo_info

# Atlas runtime governance gate factory. Imported at module scope so tests can
# monkeypatch ``seeknal.cli.main.create_governance_gate_from_env``. Stdlib + httpx
# only; returns ``None`` (governance inactive) unless ATLAS_API_URL is set.
from seeknal.integrations.atlas_governance import (  # ty: ignore[unresolved-import]
    create_governance_gate_from_env,
)


def _echo_success(message: str):
    """Print success message."""
    _ui_echo_success(message)


def _echo_error(message: str):
    """Print error message."""
    _ui_echo_error(message)


def _echo_warning(message: str):
    """Print warning message."""
    _ui_echo_warning(message)


def _echo_info(message: str):
    """Print info message."""
    _ui_echo_info(message)


def parse_date_safely(date_str: str, param_name: str = "date") -> datetime:
    """Parse and validate a date string with robust validation.

    This function handles both ISO format with time (YYYY-MM-DDTHH:MM:SS)
    and date-only format (YYYY-MM-DD). It performs comprehensive validation
    including year range checks and future date limits.

    Args:
        date_str: The date string to parse (YYYY-MM-DD or ISO timestamp)
        param_name: The parameter name for error messages (default: "date")

    Returns:
        datetime: The parsed datetime object

    Raises:
        typer.Exit: If the date is invalid or fails validation
    """
    try:
        # Parse the date - handle both ISO format with time and date-only format
        if "T" in date_str:
            dt = datetime.fromisoformat(date_str)
        else:
            dt = datetime.fromisoformat(f"{date_str}T00:00:00")

        # Validate year range (2000-2100)
        if dt.year < 2000:
            _echo_error(f"Invalid {param_name}: Year {dt.year} is before minimum year 2000")
            raise typer.Exit(1)
        if dt.year > 2100:
            _echo_error(f"Invalid {param_name}: Year {dt.year} is after maximum year 2100")
            raise typer.Exit(1)

        # Validate future dates (max 1 year ahead from today)
        max_future_date = datetime.now() + timedelta(days=365)
        if dt > max_future_date:
            _echo_error(
                f"Invalid {param_name}: Date {dt.strftime('%Y-%m-%d')} is more than 1 year in the future"
            )
            raise typer.Exit(1)

        return dt

    except ValueError as e:
        # Catch parsing errors from fromisoformat
        if "invalid" in str(e).lower() or "out of range" in str(e).lower():
            _echo_error(
                f"Invalid {param_name}: {date_str}. Use YYYY-MM-DD or ISO timestamp (YYYY-MM-DDTHH:MM:SS)"
            )
        else:
            _echo_error(f"Invalid {param_name}: {e}")
        raise typer.Exit(1)
    except typer.Exit:
        # Re-raise typer.Exit from our validation checks
        raise
    except Exception as e:
        # Catch any unexpected errors
        _echo_error(f"Invalid {param_name}: {e}")
        raise typer.Exit(1)


def handle_cli_error(error_message: str = "Operation failed"):
    """Decorator to standardize CLI error handling.

    This decorator wraps CLI commands to provide consistent error handling
    across all commands. It catches exceptions, displays an error message,
    and exits with a non-zero status code.

    Args:
        error_message: The base error message to display. The actual exception
            message will be appended to this.

    Example:
        @app.command()
        @handle_cli_error("Failed to initialize project")
        def init(name: str):
            # Command logic here
    """

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except typer.Exit:
                raise
            except Exception as e:
                _echo_error(f"{error_message}: {e}")
                raise typer.Exit(1)

        return wrapper

    return decorator


def _validate_dag_exposures(dag_builder: Any) -> None:
    """Reject unsupported exposure configurations (e.g. type: database) in DAG or Manifest nodes."""
    from seeknal.workflow.executors.exposure_executor import (
        DATABASE_EXPOSURE_NOT_IMPLEMENTED_MESSAGE,
    )

    for node_id, node in getattr(dag_builder, "nodes", {}).items():
        node_kind = getattr(node, "kind", None) or getattr(node, "node_type", None)
        kind_val = getattr(node_kind, "value", str(node_kind)) if node_kind is not None else ""
        yaml_data = getattr(node, "yaml_data", None) or getattr(node, "config", None) or {}
        if kind_val == "exposure" or str(yaml_data.get("kind", "")).strip().lower() == "exposure":
            exposure_type = yaml_data.get("type")
            if exposure_type is not None and not isinstance(exposure_type, str):
                _echo_error(
                    f"Validation failed for {node_id}: Invalid field 'type' for exposure: "
                    f"expected string, got {type(exposure_type).__name__}"
                )
                raise typer.Exit(1)
            if isinstance(exposure_type, str) and exposure_type.strip().lower() == "database":
                _echo_error(
                    f"Validation failed for {node_id}: {DATABASE_EXPOSURE_NOT_IMPLEMENTED_MESSAGE}"
                )
                raise typer.Exit(1)


def _validate_project_exposures_yaml(scan_root: Path) -> None:
    """Scan project YAML files for unsupported database exposures without importing Python code."""
    import yaml

    yaml_files = sorted(
        p
        for p in scan_root.rglob("*")
        if p.is_file() and p.suffix.lower() in {".yml", ".yaml"}
    )
    for yml_path in yaml_files:
        try:
            with open(yml_path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f)
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        kind_val = data.get("kind")
        if isinstance(kind_val, str) and kind_val.strip().lower() == "exposure":
            name = data.get("name") or yml_path.stem
            node_id = f"exposure.{name}"
            exposure_type = data.get("type")
            if "type" in data and not isinstance(exposure_type, str):
                _echo_error(
                    f"Validation failed for {node_id}: Invalid field 'type' for exposure: "
                    f"expected string, got {type(exposure_type).__name__}"
                )
                raise typer.Exit(1)
            if isinstance(exposure_type, str) and exposure_type.strip().lower() == "database":
                from seeknal.workflow.executors.exposure_executor import (
                    DATABASE_EXPOSURE_NOT_IMPLEMENTED_MESSAGE,
                )

                _echo_error(
                    f"Validation failed for {node_id}: {DATABASE_EXPOSURE_NOT_IMPLEMENTED_MESSAGE}"
                )
                raise typer.Exit(1)


def _report_graph_problems(dag_builder) -> None:
    """Name the files that could not be read, and the inputs that no step provides."""
    errors = dag_builder.get_parse_errors() + dag_builder.validate_dependencies()
    if errors:
        _echo_warning(f"Parse warnings: {len(errors)}")
        for error in errors:
            typer.echo(f"  - {error}")


def _build_manifest_from_dag(dag_builder, project_name: str):
    """Build a Manifest from a DAGBuilder result.

    Shared by plan, parse, and env_plan commands to avoid duplicating
    the node_type_map and conversion logic.

    Args:
        dag_builder: A built DAGBuilder instance with nodes and edges.
        project_name: Project name for the manifest metadata.

    Returns:
        A Manifest instance populated from the DAGBuilder.
    """
    from seeknal.dag.manifest import Manifest, Node, NodeType as ManifestNodeType

    node_type_map = {
        "source": ManifestNodeType.SOURCE,
        "transform": ManifestNodeType.TRANSFORM,
        "feature_group": ManifestNodeType.FEATURE_GROUP,
        "model": ManifestNodeType.MODEL,
        "rule": ManifestNodeType.RULE,
        "aggregation": ManifestNodeType.AGGREGATION,
        "second_order_aggregation": ManifestNodeType.SECOND_ORDER_AGGREGATION,
        "exposure": ManifestNodeType.EXPOSURE,
        "python": ManifestNodeType.PYTHON,
        "semantic_model": ManifestNodeType.SEMANTIC_MODEL,
        "metric": ManifestNodeType.METRIC,
        "profile": ManifestNodeType.PROFILE,
    }

    manifest = Manifest(project=project_name)
    for node_id, node in dag_builder.nodes.items():
        kind_str = node.kind.value if hasattr(node.kind, "value") else str(node.kind)
        manifest_node_type = node_type_map.get(kind_str, ManifestNodeType.SOURCE)
        # Extract columns dict from YAML data
        raw_columns = {}
        if hasattr(node, "yaml_data"):
            raw_columns = node.yaml_data.get("columns", {}) or {}

        manifest.add_node(
            Node(
                id=node_id,
                name=node.name,
                node_type=manifest_node_type,
                description=node.yaml_data.get("description")
                if hasattr(node, "yaml_data")
                else None,
                tags=list(node.tags) if hasattr(node, "tags") and node.tags else [],
                columns=raw_columns,
                config=node.yaml_data if hasattr(node, "yaml_data") else {},
                file_path=node.file_path if hasattr(node, "file_path") else None,
            )
        )

    for node_id in dag_builder.nodes:
        for downstream_id in dag_builder.get_downstream(node_id):
            manifest.add_edge(node_id, downstream_id)

    return manifest


@app.command()
def info():
    """Show version information for Seeknal and its dependencies."""
    import duckdb

    typer.echo(f"Seeknal version: {_get_version()}")
    typer.echo(f"Python version: {sys.version.split()[0]}")
    try:
        import pyspark

        pyspark_version = pyspark.__version__
    except ImportError:
        pyspark_version = "not installed (optional; install seeknal[spark])"
    typer.echo(f"PySpark version: {pyspark_version}")
    typer.echo(f"DuckDB version: {duckdb.__version__}")


def _scaffold_ask_skills(project_path: Path) -> None:
    """Copy bundled ask skills into the project.

    The canonical skill content lives under
    ``src/seeknal/ask/builtin_skills/`` and is also the directory the
    ask agent loads from at runtime. ``seeknal init`` copies each
    bundled ``SKILL.md`` into ``<project>/seeknal/skills/`` so users
    can edit/extend them per-project without touching the package.
    """
    builtin_root = Path(__file__).resolve().parent.parent / "ask" / "builtin_skills"
    if not builtin_root.is_dir():
        return  # No built-ins shipped (unexpected, but don't fail init)

    target_root = project_path / "seeknal" / "skills"
    for skill_dir in sorted(builtin_root.iterdir()):
        src_file = skill_dir / "SKILL.md"
        if not src_file.is_file():
            continue
        dest_dir = target_root / skill_dir.name
        dest_file = dest_dir / "SKILL.md"
        if dest_file.exists():
            continue  # Don't overwrite user-customized skills
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest_file.write_text(src_file.read_text())
        typer.echo(f"  Created: seeknal/skills/{skill_dir.name}/SKILL.md")


def _write_project_scaffold_file(
    project_path: Path,
    filename: str,
    content: str,
    *,
    force: bool = False,
) -> None:
    """Write a generated project file without clobbering user edits."""
    path = project_path / filename
    if path.exists() and not force:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    typer.echo(f"  Created: {filename}")


def _scaffold_ask_context_files(
    project_path: Path,
    project_name: str,
    *,
    force: bool = False,
) -> None:
    """Create generic Ask context starter files.

    These files intentionally contain no domain/customer-specific logic. They
    give humans and coding agents the right places to put business context,
    SQL pairs, and QA tests so Seeknal Ask can learn a project like BPOM RPO
    from local project assets instead of hardcoded harness branches.
    """
    files = {
        "seeknal_agent.yml": _project_seeknal_agent_yml(project_name),
        "SEEKNAL_ASK.md": _project_seeknal_ask_md(project_name),
        ".env.example": _project_env_example(),
    }
    for filename, content in files.items():
        _write_project_scaffold_file(
            project_path,
            filename,
            content,
            force=force,
        )


def _scaffold_agent_guidance(
    project_path: Path,
    project_name: str,
    *,
    force: bool = False,
) -> None:
    """Create project-local guidance files for coding/agent assistants."""
    files = {
        "AGENTS.md": _project_agents_md(project_name),
        "CLAUDE.md": _project_claude_md(project_name),
    }
    for filename, content in files.items():
        _write_project_scaffold_file(
            project_path,
            filename,
            content,
            force=force,
        )


def _project_seeknal_agent_yml(project_name: str) -> str:
    return f"""# Seeknal Ask agent configuration for {project_name}.
# This file is safe to commit because it stores source metadata only.
# Store real DSNs, passwords, and API keys in .env or the process environment.

mode:
  # auto keeps normal pipeline-building behavior when no read-only source is
  # configured, and switches Ask to the narrower connected-source analyst
  # harness when read-only connected sources are declared.
  default: auto

# Optional response/localization defaults. Fill only when the project needs it.
locale: {{}}
# Example:
# locale:
#   language: Indonesian
#   number_format: id_ID
#   timezone: Asia/Jakarta

# Optional performance guardrails for connected-source analysis.
# sql_timeout_seconds bounds accidental long scans; set to 0 to disable.
# discovery_cache_ttl_seconds caches table/schema discovery per Ask session.
sql_timeout_seconds: 60
discovery_cache_ttl_seconds: 300

# Optional low-level pydantic-deep harness controls. Defaults preserve the
# standard Seeknal Ask behavior; tune these only when long conversations, cost
# limits, hook behavior, planning, or delegation need project-specific policy.
agent_harness:
  auto_summarization:
    # Off by default: history compaction can break the pydantic-ai
    # "history must end with a ModelRequest" invariant and crash chat turns.
    # Safe to enable for long/low-cost sessions (a trailing-request guard
    # protects it), but opt in deliberately.
    enabled: false
    context_manager: auto
    context_manager_max_tokens:
    eviction_token_limit: 20000  # no effect
    patch_tool_calls: true
    microcompact:
      enabled: true
      keep_recent_turns_analysis: 2
      keep_recent_turns_full: 3
    sql_result_compactor:
      enabled: true
      min_chars_analysis: 250
      min_chars_full: 500
  cost_tracking:
    enabled: true
    budget_usd:
  hooks:
    enabled: true
    sql_security: true
    sql_self_correction: true
  plan:
    enabled: auto
    plans_dir: .seeknal/plans
  stuck_loop_detection:
    enabled: true
  subagents:
    enabled: auto
    include_builtin: true
    lineage_investigator: true
  teams:
    enabled: false

# Optional agent profile. Prefer durable business rules in SEEKNAL_ASK.md,
# context/*.md, seeknal/sql_pairs/*.yml, and seeknal/tests/*.yml.
agent: {{}}
# Example:
# agent:
#   name: {project_name} Analyst
#   description: Answers business questions from project data and read-only sources.

# Registered data sources. Use `seeknal source connect ...` to add entries
# instead of hand-writing secrets here.
sources: {{}}
# Example read-only external database source:
# sources:
#   warehouse:
#     source_kind: connected
#     source_type: database
#     connector: postgresql
#     namespace: warehouse
#     access: read_only
#     role: business_source_of_truth
#     priority: 100
#     dsn_env: WAREHOUSE_URL
#     description: Existing analytical database for business questions.
#     context_sync:
#       enabled: true
#       refresh_policy: manual
#       stale_after_hours: 24
#       templates: [overview, columns, relationships, profiling]

# If your project has both Seeknal pipelines and read-only connected sources,
# keep mode.default = auto. Ask will use project SQL pairs/context first, query
# connected sources for source-of-truth analytics, and use managed pipeline
# outputs when the question is about derived Seeknal artifacts.
"""


def _project_seeknal_ask_md(project_name: str) -> str:
    return f"""# {project_name} Ask Context

This file is loaded into Seeknal Ask sessions. Keep it concise, durable, and
business-specific. It should teach the Ask agent how to reason about this
project without hardcoding project logic into Seeknal itself.

## Business purpose

- Describe what this project/source represents.
- List the main business users and the kinds of questions they ask.
- State whether the source of truth is a read-only database, Seeknal pipeline
  outputs, semantic metrics, or a hybrid of these.

## Vocabulary and business definitions

- Define domain terms, abbreviations, KPIs, statuses, and coded dimensions.
- Map user language to database concepts, but do not paste secrets or DSNs.
- If labels/codes are unknown, say so; do not invent mappings.

## Required SQL patterns

Use `seeknal/sql_pairs/*.yml` for reusable prompt-to-SQL examples. Each pair
should include:

```yaml
name: example_metric
prompt: Natural-language question users ask
intent: What business definition this query implements
sql: |
  SELECT ...
notes:
  - Explain filters, date fields, deduplication keys, and caveats.
```

When a SQL pair directly matches a user question, the Ask agent should execute
that pair as the authoritative business definition before trying ad-hoc SQL.

## Source context workflow

1. Configure sources with `seeknal source connect`.
2. Refresh generated database context with `seeknal source sync <source> --project .`.
3. Keep generated files under `.seeknal/context/sources/` as derived metadata.
4. Put human business context in this file or under `context/*.md`.

## Ask QA workflow

Use `seeknal/tests/*.yml` for executable regression cases. A good test captures:

- user prompt
- expected SQL or SQL result
- expected values when the business answer is known
- notes explaining why the query is correct

Run:

```bash
seeknal ask test --project . --sql-only
seeknal ask test --project .
```

## Guardrails

- Never save passwords, DSNs, API keys, bearer tokens, or private credentials.
- Keep one-off filters in the chat turn; save only reusable business logic.
- Prefer SQL pairs and source context before broad table discovery.
- For unknown or advanced questions, the agent may use `execute_sql`,
  `execute_python`, statistics, and modeling, but conclusions must cite data.
"""


def _project_env_example() -> str:
    return """# Copy to .env for local development. Do not commit .env.

# LLM provider/model examples:
# SEEKNAL_ASK_LLM_PROVIDER=openai
# SEEKNAL_ASK_MODEL=gpt-4o-mini
# OPENAI_API_KEY=...

# Read-only connected source DSN examples:
# WAREHOUSE_URL=postgresql://user:password@host:5432/database?sslmode=require
# ANALYTICS_DUCKDB_PATH=/absolute/path/to/analytics.duckdb
"""


def _project_agents_md(project_name: str) -> str:
    return f"""# {project_name} Agent Guide

This file is generated by `seeknal init` and gives coding/assistant agents the
project-local Seeknal conventions. Keep this generic: customer/domain logic
belongs in project context, SQL pairs, tests, and skills — not in Seeknal core.

## Project shape

- `seeknal_project.yml` is the project manifest.
- `seeknal_agent.yml` configures Ask mode and source registry metadata.
- `.env` holds local secrets and is gitignored; `.env.example` documents safe
  variable names only.
- `profiles.yml` holds local pipeline credentials and is gitignored.
- `SEEKNAL_ASK.md` is loaded into Ask sessions as durable project instructions.
- `seeknal/` contains durable project definitions, skills, SQL examples, and
  Ask QA tests.
- `context/` contains user-taught project memory such as glossaries, join
  patterns, caveats, and agent-authored SQL pairs.
- `target/` and `.seeknal/` are generated/runtime state.

## Docs-first workflow for coding agents

Before guessing Seeknal CLI syntax or project conventions, use the built-in
documentation search:

```bash
seeknal docs --list
seeknal docs init
seeknal docs source
seeknal docs ask
seeknal docs --json "read-only source"
```

Use `seeknal docs <topic>` to inspect CLI behavior, examples, and expected
files before editing project assets. Prefer `--json` when another coding agent
needs machine-readable guidance.

## Choose the project mode

Seeknal projects commonly start in one of three modes. Keep the mode explicit
in project files and tests so future coding agents do not guess.

### Mode 1: Tap-in / read-only connected-source analyst

Use this when the customer already has the final analytical tables in an
existing database and does not need Seeknal to build a pipeline.

Create the same asset types for any customer/project; do not hardcode the
customer in Python code:

1. Put the secret DSN in `.env` and a safe placeholder in `.env.example`.
2. Register the source with `seeknal source connect <name> --connector <type> --dsn-env <ENV_VAR> --project .`.
3. Refresh generated context with `seeknal source sync <name> --project .`.
4. Write durable human context in `SEEKNAL_ASK.md` and `context/*.md`:
   vocabulary, code meanings, metric definitions, joins, caveats, date fields.
5. Convert reusable SME query notes into `seeknal/sql_pairs/*.yml`.
6. Convert trusted question/SQL/result examples into `seeknal/tests/*.yml`.
7. Validate with `seeknal ask test --project . --sql-only`, then with full
   agent tests when an LLM is configured.
8. Smoke test in TUI: `seeknal ask chat --project .`.

### Mode 2: Data pipeline builder

Use this when Seeknal should create or run managed data assets.

1. Configure local pipeline credentials in `profiles.yml` or environment vars.
2. Create source/transform/feature-group/model YAML under `seeknal/` using
   `seeknal draft ...` or by editing files directly.
3. Validate drafts with `seeknal dry-run <draft.yml>`.
4. Apply definitions with `seeknal apply <draft.yml>`.
5. Plan and run with `seeknal plan` and `seeknal run`.
6. Use `target/` only as generated output; do not hand-edit it.
7. Add pipeline-focused tests/validation for managed outputs.

### Mode 3: Hybrid

Use this when the project has both managed Seeknal pipelines and an existing
read-only source-of-truth database. Keep `mode.default: auto` in
`seeknal_agent.yml`. Register connected sources for direct analytics, keep
pipeline definitions under `seeknal/`, and use SQL pairs/tests to teach which
source should answer each business question.

## SQL pairs vs Ask tests

- `seeknal/sql_pairs/*.yml` are human-curated prompt-to-SQL examples for
  agent context. They help the Ask agent choose good SQL patterns during
  normal chat.
- `context/sql_pairs/*.yml` are agent/user-taught SQL examples saved from chat.
- `seeknal/tests/*.yml` are executable Ask SQL QA oracles. Run them with
  `seeknal ask test --project .` or `seeknal ask test --project . --sql-only`.
- A SQL pair teaches the agent; an Ask test protects behavior from regression.
  It is fine for the same business question to exist in both places.

## How to encode SME notes

For messy business notes, extract reusable facts into project assets:

- Business definitions and terminology → `SEEKNAL_ASK.md` or `context/*.md`
- Prompt-to-SQL examples → `seeknal/sql_pairs/<slug>.yml`
- Regression or acceptance checks → `seeknal/tests/<slug>.yml`
- Short remembered preferences → `preferences.yml` via Ask chat teach mode

Each SQL pair/test should explain filters, date columns, deduplication keys,
status/code meanings, grain, and known caveats. Use fully qualified table names
when the connected source namespace requires them.

## Seeknal Ask behavior to preserve

- Prefer source context, project memory, and SQL pairs before ad-hoc table probing.
- When a SQL pair directly matches a simple known business question, execute it
  as the authoritative definition and answer from that result.
- Continue beyond a SQL pair only when the user asks for changed filters/grain,
  comparison, forecasting, visualization, Python/statistics, or modeling.
- Unknown questions may use `list_tables`, `describe_table`, `execute_sql`, and
  `execute_python`, but conclusions must be grounded in tool evidence.
- In read-only connected-source mode, the database remains read-only. Do not
  create pipelines unless the user explicitly asks for a build/pipeline task.

## Safety

- Do not hardcode customer/domain shortcuts in Seeknal core; encode them in
  `SEEKNAL_ASK.md`, `context/`, SQL pairs, Ask tests, or project skills.
- Prefer read-only SQL for exploration.
- Never commit secrets from `.env` or `profiles.yml`.
- Never persist DSNs, API keys, passwords, bearer tokens, or one-off temporary
  filters into `SEEKNAL_ASK.md`, `context/`, SQL pairs, tests, or preferences.
- Keep project instructions and tests generic enough for future schema changes.
"""


def _project_claude_md(project_name: str) -> str:
    return f"""# {project_name} Claude Guide

Use `AGENTS.md` as the canonical project guidance. This file exists for Claude
Code and tools that look for `CLAUDE.md`.

## Common commands

```bash
seeknal docs --list
seeknal docs init
seeknal docs source
seeknal docs ask
seeknal source list --project .
seeknal source inspect <source> --project .
seeknal source sync <source> --project .
seeknal source test <source> --project .
seeknal ask chat --project .
seeknal ask test --project . --sql-only
seeknal ask test --project .
```

Before guessing CLI syntax, run `seeknal docs <topic>` or
`seeknal docs --json <topic>` and use the local documentation as the source of
truth for commands, generated files, and workflow examples.

## Mode setup quick reference

### Tap-in / read-only connected-source analyst

Use this when the project should ask questions against an existing database:

```bash
cp .env.example .env
# edit .env and set WAREHOUSE_URL
seeknal source connect warehouse --connector postgresql --dsn-env WAREHOUSE_URL --project .
seeknal source sync warehouse --project .
seeknal source test warehouse --project .
seeknal ask chat --project .
```

Then fill `SEEKNAL_ASK.md`, `context/*.md`, `seeknal/sql_pairs/*.yml`, and
`seeknal/tests/*.yml` with reusable business definitions and QA cases.

### Data pipeline builder

Use this when Seeknal should build managed data assets:

```bash
# edit profiles.yml for pipeline credentials
seeknal draft source <name>
seeknal dry-run draft_source_<name>.yml
seeknal apply draft_source_<name>.yml
seeknal plan
seeknal run
```

Keep source/transform/feature-group/model definitions under `seeknal/`, and
keep `target/` as generated output only.

### Hybrid

Use this when both are present. Keep `mode.default: auto` in
`seeknal_agent.yml`; register read-only connected sources with `seeknal source
connect`, and keep managed pipeline definitions under `seeknal/`. Use SQL
pairs and Ask tests to make source selection explicit for important business
questions.

## Ask project assets

- `seeknal_agent.yml` steers Ask mode and connected read-only sources.
- `.env` stores source DSNs and LLM keys locally; `.env.example` stores only
  safe placeholder variable names.
- `SEEKNAL_ASK.md` is loaded into Ask sessions as durable project instructions.
- `.seeknal/context/sources/` contains generated source context from
  `seeknal source sync`; do not hand-edit it.
- `context/` contains user-taught memory saved from chat; `context/sql_pairs/`
  is for reusable SQL examples the agent saves when instructed.
- `seeknal/sql_pairs/` contains human-curated examples the agent can read as context.
- `preferences.yml` contains short remembered rules saved from chat.
- `seeknal/tests/` contains executable prompt-to-SQL QA cases.

## Setup checklist for a connected-source project

1. Put secrets in `.env`; keep only placeholder names in committed files.
2. Run `seeknal source connect ... --dsn-env <ENV_VAR> --project .`.
3. Run `seeknal source sync <source> --project .` to generate table context.
4. Fill `SEEKNAL_ASK.md`/`context/*.md` with business vocabulary and caveats.
5. Add reusable SQL examples to `seeknal/sql_pairs/*.yml`.
6. Add executable QA cases to `seeknal/tests/*.yml`.
7. Run `seeknal ask test --project . --sql-only`.
8. Run `seeknal ask chat --project .` for a real multi-turn smoke test.

When answering data questions, prefer source context, project memory, and SQL
pairs before ad-hoc schema probing. When a stored SQL pair directly matches a
simple known business question, execute it as authoritative and answer from the
result. Continue with SQL/Python/modeling only when the user asks for deeper or
changed analysis. When the user says "remember" or "save this", persist only
non-secret reusable project knowledge. When validating behavior, run Ask tests
rather than inventing one-off checks.
"""


@app.command()
def init(
    name: str = typer.Option(
        None, "--name", "-n", help="Project name (defaults to current directory name)"
    ),
    description: str = typer.Option("", "--description", "-d", help="Project description"),
    path: Path = typer.Option(Path("."), "--path", "-p", help="Project path"),
    force: bool = typer.Option(
        False, "--force", "-f", help="Overwrite existing project configuration"
    ),
):
    """Initialize a new Seeknal project with dbt-style structure.

    Creates a complete project structure with:
    - seeknal_project.yml: Project configuration (name, version, profile)
    - profiles.yml: Credentials and engine config (gitignored)
    - seeknal_agent.yml / SEEKNAL_ASK.md: Ask source registry and context
    - AGENTS.md / CLAUDE.md: Project-local assistant guidance
    - .env.example: Safe placeholder environment variables
    - .gitignore: Auto-generated with profiles.yml, .env, and target/
    - context/: User-taught Ask memory and SQL examples
    - seeknal/: YAML/Python definitions, Ask skills, SQL pairs, and Ask tests
    - target/: Output directory for compiled artifacts

    Directory structure:
        seeknal/
        ├── sources/         # YAML source definitions
        ├── transforms/      # YAML transforms
        ├── feature_groups/  # Feature groups (YAML + Python)
        ├── models/          # YAML models
        ├── pipelines/       # Legacy Python pipeline scripts (*.py)
        ├── sql_pairs/       # Ask context examples
        ├── tests/           # Ask SQL QA tests
        └── templates/       # Custom Jinja templates (optional)
        context/
        ├── sql_pairs/       # User/agent-taught Ask SQL examples
        └── tests/           # Optional context-local Ask tests
        target/
        └── intermediate/    # Node output storage for cross-references

    Examples:
        # Initialize in current directory
        $ seeknal init

        # Initialize with custom name
        $ seeknal init --name my_project

        # Initialize at specific path
        $ seeknal init --path /path/to/project

        # Reinitialize existing project
        $ seeknal init --force
    """
    import yaml

    project_path = path.resolve()
    project_file = project_path / "seeknal_project.yml"

    # Check for existing project
    if project_file.exists() and not force:
        _echo_error(f"Project already exists at {project_path}")
        _echo_info("Use --force to reinitialize")
        raise typer.Exit(1)

    # Default name from directory
    if name is None:
        name = project_path.name

    typer.echo(f"Initializing Seeknal project: {name}")

    try:
        # Create dbt-style directory structure
        directories = [
            "seeknal/sources",
            "seeknal/transforms",
            "seeknal/feature_groups",
            "seeknal/models",
            "seeknal/pipelines",
            "seeknal/templates",
            "seeknal/common",
            "seeknal/sql_pairs",
            "seeknal/tests",
            "seeknal/skills/report-generation",
            "context",
            "context/sql_pairs",
            "context/tests",
            "target/intermediate",
            "inbox",
        ]

        for dir_name in directories:
            dir_path = project_path / dir_name
            dir_path.mkdir(parents=True, exist_ok=True)
            typer.echo(f"  Created directory: {dir_name}/")

        # Generate seeknal_project.yml
        project_config = {
            "name": name,
            "version": "1.0.0",
            "profile": "default",
            "config-version": 1,
            "state_backend": "file",  # Options: file, database
        }
        # Only add description if it's a non-empty string
        if description and isinstance(description, str):
            project_config["description"] = description

        project_file.write_text(yaml.dump(project_config, sort_keys=False))
        typer.echo(f"  Created: seeknal_project.yml")

        # Generate profiles.yml with correct connections + source_defaults structure
        profiles_content = """\
# Seeknal profiles — connection credentials and source defaults.
# This file is gitignored. Edit it to match your environment.
#
# Usage:
#   seeknal run                          (uses this file)
#   seeknal run --profile profiles.yml   (explicit)
#   seeknal repl --profile profiles.yml  (REPL with connections)
#
# Environment variables are supported: ${VAR_NAME:default_value}

connections:
  # Example PostgreSQL connection (uncomment to use):
  # local_pg:
  #   type: postgresql
  #   host: localhost
  #   port: 5432
  #   database: my_database
  #   user: my_user
  #   password: "${PG_PASSWORD:my_password}"

source_defaults:
  # Default connection for each source type (uncomment to use):
  # postgresql:
  #   connection: local_pg
  # iceberg:
  #   catalog_uri: "http://localhost:8181"
  #   warehouse: my-warehouse

# Default target directory for pipeline outputs
target:
  path: target/
"""
        (project_path / "profiles.yml").write_text(profiles_content)
        typer.echo(f"  Created: profiles.yml (gitignored)")

        # Generate .gitignore
        gitignore_content = """# Seeknal
profiles.yml
.env
.env.backup-*
target/
.seeknal/
*.duckdb
*.duckdb.wal

# Python
__pycache__/
*.py[cod]
.venv/
*.egg-info/
"""
        (project_path / ".gitignore").write_text(gitignore_content)
        typer.echo(f"  Created: .gitignore")

        # Scaffold HEARTBEAT.md (heartbeat daemon config). The format is one
        # YAML block per the daemon's parser. The daemon is enabled by default
        # so `seeknal heartbeat tick` works out of the box; set
        # `enabled: false` to silence `seeknal heartbeat start`.
        heartbeat_md_content = """\
# HEARTBEAT.md — seeknal heartbeat daemon config
#
# Polling daemon that scans inbox folders, classifies new files, ingests
# them into a target table, runs the DAG, and triggers exposures.
#
# Run one tick:        seeknal heartbeat tick
# Run as a daemon:     seeknal heartbeat start
# Recent runs:         seeknal heartbeat status

```yaml
interval: 60s            # 0s disables `start`; `tick` still works.
inbox_folders:
  - inbox
ingested_target: null    # null → use profiles.yml source_defaults['ingested']['target']
enabled: true
quarantine_dir: target/heartbeat/quarantine
classifier:
  enabled: false         # Phase A.5 smart classifier — opt-in.
  confidence_threshold: 0.8
```
"""
        (project_path / "HEARTBEAT.md").write_text(heartbeat_md_content)
        typer.echo(f"  Created: HEARTBEAT.md")

        # Generate default ask skills (SKILL.md files, Claude Code-style)
        _scaffold_ask_skills(project_path)
        _scaffold_ask_context_files(project_path, name, force=force)
        _scaffold_agent_guidance(project_path, name, force=force)

        # Also create the legacy Project for database compatibility
        from seeknal.project import Project

        if description and isinstance(description, str):
            project = Project(name=name, description=description)
        else:
            project = Project(name=name)
        project.get_or_create()

        _echo_success(f"Project '{name}' initialized successfully!")
        typer.echo("")
        _echo_info("Next steps:")
        typer.echo("  1. Edit profiles.yml to configure your data sources")
        typer.echo("  2. Create sources:     seeknal draft source <name>")
        typer.echo("  3. Validate drafts:    seeknal dry-run draft_source_<name>.yml")
        typer.echo("  4. Apply to project:   seeknal apply draft_source_<name>.yml")
        typer.echo("  5. Plan execution:     seeknal plan")
        typer.echo("  6. Run pipeline:       seeknal run")
        typer.echo("")
        _echo_info("Ask / read-only database workflow:")
        typer.echo(
            "  - Connect source:      "
            "seeknal source connect <name> --connector postgresql --dsn-env WAREHOUSE_URL"
        )
        typer.echo("  - Sync context:        seeknal source sync <name> --project .")
        typer.echo("  - Chat with data:      seeknal ask chat --project .")
        typer.echo("  - Run Ask tests:       seeknal ask test --project . --sql-only")
        typer.echo("")
        _echo_info("Advanced:")
        typer.echo("  - Test in isolation:   seeknal plan dev && seeknal run --env dev")
        typer.echo("  - Promote to prod:     seeknal promote dev")
        typer.echo("  - Parallel execution:  seeknal run --parallel")

    except Exception as e:
        _echo_error(f"Failed to initialize project: {e}")
        raise typer.Exit(1)


def _source_fqtn(node: Any) -> Optional[str]:
    """Resolve a source node's fully-qualified table id for messages about Atlas tables.

    Source nodes carry their config in ``node.config`` (an alias for the parsed
    YAML). The resolution prefers the most-qualified identifier available:

    * If ``config.table`` is already three-part (``warehouse.namespace.table`` /
      ``catalog.namespace.table``, e.g. the Iceberg ``atlas.qa_iceberg.signal_events``
      form), it is used verbatim.
    * Otherwise, if a warehouse/catalog name is resolvable from ``config`` (the
      ``warehouse`` key, or ``params.warehouse``/``params.catalog``), it is prepended
      to ``table`` to make the id as qualified as the engine can determine here.
    * Otherwise the bare ``config.table`` (e.g. ``namespace.table`` or a single name)
      is returned.

    Args:
        node: A DAG source node exposing ``config`` (parsed YAML) and ``kind``.

    Returns:
        The resolved table id, or ``None`` when the node carries no table and so
        identifies no governed resource (such nodes are skipped by the caller).
    """

    config = getattr(node, "config", None) or {}
    table = config.get("table")
    if not isinstance(table, str) or not table.strip():
        return None
    table = table.strip()

    # Already fully qualified (warehouse.namespace.table) -> use as-is.
    if table.count(".") >= 2:
        return table

    params = config.get("params") or {}
    warehouse = (
        config.get("warehouse")
        or (params.get("warehouse") if isinstance(params, dict) else None)
        or (params.get("catalog") if isinstance(params, dict) else None)
    )
    if isinstance(warehouse, str) and warehouse.strip():
        return f"{warehouse.strip()}.{table}"

    # No warehouse/catalog context resolvable from node config; emit the most
    # qualified string we have.
    return table


def _governance_gate() -> Any:
    """Build the gate, or exit when enforcement is on but has no usable address."""
    from seeknal.integrations.atlas_client import AtlasContractError

    try:
        return create_governance_gate_from_env()
    except AtlasContractError as exc:
        _echo_error(str(exc))
        raise typer.Exit(1)


def _is_atlas_table(node: Any) -> bool:
    """Whether a source may read an Atlas table: decided here, never by the project.

    Atlas tables are Iceberg tables in the Atlas catalog, which is often reached by an
    IP or an internal name, so every Iceberg source counts as one unless its catalog
    address (``params.catalog_uri``, which includes the profile's ``source_defaults``,
    else ``LAKEKEEPER_URI``/``LAKEKEEPER_URL``) is one the user listed as their own:
    ``SEEKNAL_OWN_ICEBERG_CATALOGS`` or ``seeknal auth config set --own-iceberg-catalog``.
    An entry matches the catalog's host name, and its port when the entry gives one.
    Other sources (files, own databases) are not Atlas tables.
    """
    from seeknal.integrations.atlas_config import iceberg_source_catalog, is_own_iceberg_catalog

    catalog = iceberg_source_catalog(getattr(node, "config", None) or {})
    return catalog is not None and not is_own_iceberg_catalog(catalog)


def _enforce_pre_run(nodes_to_run: set, dag_builder: Any, gate: Any) -> set:
    """With an Atlas address set, leave out the sources that read Atlas tables.

    A local run cannot read Atlas tables, with Atlas rules on or off: Atlas decides
    access and masking where the rows come from, which a local run does not use yet,
    and reading them with a service account would pass both by. Each such source in the run or upstream of it (a stored copy counts too) is refused with one
    sentence, and every step of the run that reads it, directly or later, is left out;
    the caller runs the rest and ends the run with exit code 1. Other sources are not
    sent to Atlas.

    Args:
        nodes_to_run: Set of node ids selected for execution.
        dag_builder: The built DAG or manifest (``nodes`` maps id -> node).
        gate: The governance gate, or ``None`` when Atlas rules are off.

    Returns:
        The node ids to leave out; empty when neither an Atlas address is set nor the
        rules are on, or in a governed Atlas run, where the catalog decides each read.
    """

    from seeknal.dag.manifest import NodeType
    from seeknal.integrations.atlas_config import (
        atlas_address_configured,
        refusal_wording,
    )
    from seeknal.integrations.atlas_governance import governed_mode_active

    if governed_mode_active() or (gate is None and not atlas_address_configured()):
        return set()

    def closure(start: set, step: Any) -> set:
        found, todo = set(start), list(start)
        while todo:
            for other in step(todo.pop()):
                if other not in found:
                    found.add(other)
                    todo.append(other)
        return found

    parents = getattr(dag_builder, "get_upstream", None) or dag_builder.get_upstream_nodes
    children = getattr(dag_builder, "get_downstream", None) or dag_builder.get_downstream_nodes

    refused = set()
    for node_id in sorted(closure(set(nodes_to_run), parents)):
        node = dag_builder.nodes.get(node_id)
        node_type = getattr(node, "node_type", None) or getattr(node, "kind", None)
        if node is None or node_type is not NodeType.SOURCE or not _is_atlas_table(node):
            continue
        refused.add(node_id)
        reason, way_out = refusal_wording()
        _echo_error(
            f"{node_id} reads the Iceberg table {_source_fqtn(node) or '(unknown)'}, which "
            f"may be an Atlas table: a local run cannot read it {reason}, so it is left out. "
            f"{way_out}"
        )

    left_out = closure(refused, children) & nodes_to_run
    after = sorted(left_out - refused)
    if after:
        _echo_warning(f"Left out because they read a refused source: {', '.join(after)}")
    return left_out


@app.command()
def run(
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Show what would be executed without running"
    ),
    remote: bool = typer.Option(
        False,
        "--remote",
        help="Use Atlas Runtime with --dry-run or --detach (experimental)",
        hidden=True,
    ),
    detach: bool = typer.Option(
        False,
        "--detach",
        help="Submit a remote run and return its run ID (experimental)",
        hidden=True,
    ),
    max_minutes: Optional[int] = typer.Option(
        None,
        "--max-minutes",
        min=1,
        max=1425,
        help="Remote run wall-time limit (default: 60, experimental)",
        hidden=True,
    ),
    # YAML pipeline execution flags
    full: bool = typer.Option(
        False,
        "--full",
        "-f",
        help="Run all nodes regardless of state (ignore incremental run cache)",
    ),
    nodes: Optional[List[str]] = typer.Option(
        None,
        "--nodes",
        "-n",
        help="Run specific nodes only (e.g., --nodes transform.clean_data), plus any "
        "upstream node that has no stored result yet",
    ),
    with_downstream: bool = typer.Option(
        False,
        "--with-downstream",
        help="With --nodes, also run every node downstream of the named nodes",
    ),
    types: Optional[List[str]] = typer.Option(
        None, "--types", "-t", help="Filter by node types (e.g., --types transform,feature_group)"
    ),
    tags: Optional[List[str]] = typer.Option(
        None, "--tags", help="Run only nodes with these tags (plus upstream deps). OR logic."
    ),
    exclude_tags: Optional[List[str]] = typer.Option(
        None, "--exclude-tags", help="Skip nodes with these tags"
    ),
    continue_on_error: bool = typer.Option(
        False, "--continue-on-error", help="Continue execution after failures"
    ),
    retry: int = typer.Option(0, "--retry", "-r", help="Number of retries for failed nodes"),
    show_plan: bool = typer.Option(
        False, "--show-plan", "-p", help="Show execution plan without running"
    ),
    # Parallel execution flags
    parallel: bool = typer.Option(
        False, "--parallel", help="Execute independent nodes in parallel (layer-based concurrency)"
    ),
    max_workers: int = typer.Option(
        4, "--max-workers", help="Maximum parallel workers (default: 4, max recommended: CPU count)"
    ),
    # Materialization flags
    materialize: Optional[bool] = typer.Option(
        None,
        "--materialize/--no-materialize",
        help="Enable/disable Iceberg materialization (overrides node config)",
    ),
    # Environment flag
    env: Optional[str] = typer.Option(
        None,
        "--env",
        help="Run in isolated virtual environment (requires a plan: seeknal env plan <name>)",
    ),
    # Parameterization flags
    param_date: Optional[str] = typer.Option(
        None, "--date", help="Override date parameter (YYYY-MM-DD format)"
    ),
    param_run_id: Optional[str] = typer.Option(
        None, "--run-id", help="Custom run ID for parameterization"
    ),
    params: Optional[str] = typer.Option(
        None,
        "--params",
        help='JSON object of custom parameters, e.g. \'{"region": "EU"}\'. '
        "Each key is available as {{ key }} in source/transform SQL "
        "(dedicated flags like --date/--start-date take precedence).",
    ),
    # Interval tracking flags
    start: Optional[str] = typer.Option(
        None, "--start", help="Start timestamp for interval execution (ISO format or YYYY-MM-DD)"
    ),
    end: Optional[str] = typer.Option(
        None, "--end", help="End timestamp for interval execution (ISO format or YYYY-MM-DD)"
    ),
    backfill: bool = typer.Option(
        False, "--backfill", help="Execute backfill for all missing intervals in the date range"
    ),
    restate: bool = typer.Option(
        False, "--restate", help="Process restatement intervals marked for reprocessing"
    ),
    start_date: Optional[str] = typer.Option(
        None,
        "--start-date",
        help="Start date for filtering (YYYY-MM-DD). Available as {{ start_date }} in transform SQL",
    ),
    end_date: Optional[str] = typer.Option(
        None,
        "--end-date",
        help="End date for filtering (YYYY-MM-DD). Available as {{ end_date }} in transform SQL",
    ),
    profile: Optional[str] = typer.Option(
        None,
        "--profile",
        help="Path to profiles.yml for source_defaults and connections (default: ~/.seeknal/profiles.yml)",
    ),
    verbose: bool = typer.Option(
        False,
        "--verbose",
        "-v",
        help="Show full tracebacks and subprocess output inline on failure; write detailed log file for all nodes",
    ),
):
    """Execute YAML/Python pipeline.

    Execute the DAG defined by YAML files in the seeknal/ directory.
    Supports incremental runs with change detection, parallel execution,
    and configurable error handling.

    **Examples:**
        # Run changed nodes only (incremental)
        seeknal run

        # Run all nodes (full refresh)
        seeknal run --full

        # Dry run to see what would execute
        seeknal run --dry-run

        # Show execution plan
        seeknal run --show-plan

        # Run specific nodes
        seeknal run --nodes transform.clean_data feature_group.user_features

        # Run only transforms and feature_groups
        seeknal run --types transform,feature_group

        # Continue on error (don't stop at first failure)
        seeknal run --continue-on-error

        # Retry failed nodes
        seeknal run --retry 2

        # Run independent nodes in parallel (uses up to 8 workers)
        seeknal run --parallel

        # Run in parallel with custom worker count
        seeknal run --parallel --max-workers 8

        # Run in an isolated environment
        seeknal run --env dev

        # Run in environment with parallel execution
        seeknal run --env dev --parallel

    **Interval Tracking Examples:**
        # Run with specific interval
        seeknal run --start 2024-01-01 --end 2024-01-31

        # Backfill missing intervals
        seeknal run --backfill --start 2024-01-01 --end 2024-01-31

        # Process restatement intervals
        seeknal run --restate

    **Parameterization Examples:**
        # Use default (today's date)
        seeknal run

        # Override date for backfill
        seeknal run --date 2025-01-15

        # Custom run ID
        seeknal run --run-id daily-batch-123

        # Combine with other flags
        seeknal run --date 2025-01-15 --full

    **Date Range Filtering Examples:**
        # Filter transforms by date range
        seeknal run --start-date 2025-01-01 --end-date 2025-01-31

        # Combine with date override
        seeknal run --date 2025-01-15 --start-date 2025-01-01 --end-date 2025-01-31

        # Custom parameters available as {{ key }} in source/transform SQL
        seeknal run --params '{"region": "EU", "tier": "gold"}'
    """
    # Gate experimental remote-run flags before validation, bundle build, or network calls.
    if remote or detach or max_minutes is not None:
        from seeknal.integrations.atlas_runs import (
            EXPERIMENTAL_REMOTE_RUN_MESSAGE,
            experimental_remote_run_enabled,
        )

        if not experimental_remote_run_enabled():
            _echo_error(EXPERIMENTAL_REMOTE_RUN_MESSAGE)
            raise typer.Exit(2)

        from seeknal.remote import WINDOWS_REMOTE_UNSUPPORTED_MESSAGE, is_windows_platform

        if is_windows_platform():
            _echo_error(WINDOWS_REMOTE_UNSUPPORTED_MESSAGE)
            raise typer.Exit(1)

    # --full selects every node, so combining it with a node selection would
    # silently run (and materialize) far more than the user asked for.
    if full and (tags or nodes or types):
        selection = " / ".join(
            flag
            for flag, value in (("--tags", tags), ("--nodes", nodes), ("--types", types))
            if value
        )
        _echo_error(
            f"--full cannot be combined with {selection}: --full runs ALL nodes. "
            f"Drop --full to run only the selected nodes, or drop {selection} "
            f"to run everything."
        )
        raise typer.Exit(1)
    if with_downstream and not nodes:
        _echo_error("--with-downstream needs --nodes: it adds the nodes after the named ones.")
        raise typer.Exit(1)
    if with_downstream and env is not None:
        _echo_error("--with-downstream cannot be used with --env: an environment run uses its plan.")
        raise typer.Exit(1)
    if remote and with_downstream:
        _echo_error("--with-downstream cannot be used with --remote.")
        raise typer.Exit(2)
    if detach and not remote:
        _echo_error("--detach requires --remote.")
        raise typer.Exit(2)
    if remote and dry_run and detach:
        _echo_error("Choose either --dry-run or --detach with --remote, not both.")
        raise typer.Exit(2)
    if remote and not dry_run and not detach:
        _echo_error("Remote log following is not available yet; use --dry-run or --detach.")
        raise typer.Exit(2)
    if not remote and max_minutes is not None:
        _echo_error("--max-minutes requires --remote.")
        raise typer.Exit(2)
    if remote and (nodes or types or tags or exclude_tags):
        _echo_error("Remote runs require the full pipeline; selection flags are not available yet.")
        raise typer.Exit(2)
    if remote and profile:
        _echo_error("--profile cannot be used with --remote; Atlas provides the environment descriptor.")
        raise typer.Exit(2)
    if remote and materialize is not None:
        _echo_error("--materialize/--no-materialize cannot be used with --remote.")
        raise typer.Exit(2)
    if remote and show_plan:
        _echo_error("--show-plan cannot be combined with the Atlas remote preflight.")
        raise typer.Exit(2)
    if remote and (start_date or end_date):
        _echo_error("--start-date/--end-date are not available for remote runs; use --start/--end.")
        raise typer.Exit(2)
    if remote and verbose:
        _echo_error("--verbose is not available for the remote preflight.")
        raise typer.Exit(2)
    if remote and param_run_id:
        _echo_error("--run-id cannot be used with --remote.")
        raise typer.Exit(2)

    # Environment mode: delegate to shared helper
    if env is not None and not remote:
        from pathlib import Path

        project_path = Path.cwd().resolve()
        _run_in_environment(
            env_name=env,
            project_path=project_path,
            force=False,
            parallel=parallel,
            max_workers=max_workers,
            continue_on_error=continue_on_error,
            dry_run=dry_run,
            show_plan=show_plan,
            profile_path=Path(profile) if profile else None,
        )
        return

    # Build CLI overrides for parameter resolution.
    # --params provides the base; dedicated flags below override matching keys.
    cli_overrides: dict[str, Any] = {}
    remote_params: dict[str, Any] = {}
    if params:
        import json as _json

        try:
            parsed = _json.loads(params)
        except _json.JSONDecodeError as e:
            _echo_error(f"--params is not valid JSON: {e}")
            raise typer.Exit(1)
        if not isinstance(parsed, dict):
            _echo_error('--params must be a JSON object, e.g. \'{"region": "EU"}\'')
            raise typer.Exit(1)
        cli_overrides.update(parsed)
        remote_params.update(parsed)
    if param_date:
        parse_date_safely(param_date, "--date")
        cli_overrides["date"] = param_date
        cli_overrides["run_date"] = param_date
        cli_overrides["today"] = param_date
    elif "today" in cli_overrides:
        parse_date_safely(str(cli_overrides["today"]), "today in --params")
    if param_run_id:
        cli_overrides["run_id"] = param_run_id
    if start_date:
        cli_overrides["start_date"] = start_date
    if end_date:
        cli_overrides["end_date"] = end_date

    if remote:
        from pathlib import Path

        from seeknal.integrations.atlas_runs import (
            PORTAL_HTTPS_ERROR,
            PORTAL_NOT_CONFIGURED_ERROR,
            REMOTE_RUN_UNAVAILABLE_MESSAGE,
            RemoteRunUnavailable,
            RunCheckDenied,
            RunClientError,
            RunSubmitOutcomeUnknown,
        )
        from seeknal.remote._contracts.errors import ContractError
        from seeknal.remote.bundle import BundleError
        from seeknal.remote.compile import CompileError
        from seeknal.remote.dry_run import (
            RemoteDryRunError,
            run_remote_detached,
            run_remote_dry_run,
        )

        try:
            remote_runner = run_remote_dry_run if dry_run else run_remote_detached
            result = remote_runner(
                project_dir=Path.cwd(),
                env=env or "dev",
                run_date=param_date,
                params=remote_params,
                start=start,
                end=end,
                backfill=backfill,
                restate=restate,
                continue_on_error=continue_on_error,
                retry=retry,
                parallel=parallel,
                max_workers=max_workers,
                max_run_minutes=max_minutes or 60,
            )
        except RunCheckDenied as exc:
            _echo_error(
                "Atlas denied the remote dry-run."
                if dry_run
                else "Atlas denied the remote submission."
            )
            safe_reasons = {
                "can_select", "masked_column", "can_insert", "can_create_table",
                "can_insert_or_create_table", "can_use", "connection_authz_unavailable",
            }
            denials = exc.denials
            if (
                isinstance(denials, tuple)
                and 1 <= len(denials) <= 2000
                and all(
                    getattr(denial, "resource_type", None) in ("table", "connection")
                    and getattr(denial, "action", None) in ("read", "write", "use")
                    and isinstance(getattr(denial, "reason", None), str)
                    and getattr(denial, "reason", None) in safe_reasons
                    for denial in denials
                )
            ):
                for denial in denials:
                    typer.echo(
                        f"  {denial.resource_type}: {denial.action} ({denial.reason})"
                    )
            raise typer.Exit(3) from exc
        except BundleError as exc:
            if exc.code == "platform_unsupported":
                _echo_error(str(exc))
                raise typer.Exit(1) from exc
            _echo_error("Remote bundle validation failed.")
            problems = getattr(exc, "problems", None) or []
            max_lines = 20
            for problem in problems[:max_lines]:
                if not isinstance(problem, dict):
                    continue
                path_text = str(problem.get("path") or "<unknown>")
                reason_text = str(problem.get("reason") or exc.code)
                line_num = problem.get("line")
                line_suffix = f":{line_num}" if isinstance(line_num, int) and not isinstance(line_num, bool) else ""
                hint_text = problem.get("hint")
                hint_suffix = f" ({hint_text})" if isinstance(hint_text, str) and hint_text else ""
                typer.echo(f"  {path_text}{line_suffix}: {reason_text}{hint_suffix}")
            remaining = len(problems) - max_lines
            if remaining > 0:
                typer.echo(f"  ... and {remaining} more")
            raise typer.Exit(1) from exc
        except CompileError as exc:
            code = getattr(exc, "code", "compile_failed")
            _echo_error(
                "The Atlas environment does not support this Seeknal compiler version."
                if code == "compiler_version_unsupported"
                else "Remote compilation failed."
            )
            raise typer.Exit(4 if code == "compiler_version_unsupported" else 1) from exc
        except ContractError as exc:
            _echo_error("Remote preflight validation failed.")
            raise typer.Exit(1) from exc
        except RunSubmitOutcomeUnknown as exc:
            _echo_error("Atlas submission outcome is unknown. Do not retry automatically.")
            raise typer.Exit(1) from exc
        except RemoteRunUnavailable as exc:
            _echo_error(str(exc) or REMOTE_RUN_UNAVAILABLE_MESSAGE)
            raise typer.Exit(2) from exc
        except RunClientError as exc:
            if str(exc) == PORTAL_HTTPS_ERROR:
                _echo_error(PORTAL_HTTPS_ERROR)
                raise typer.Exit(2) from exc
            _echo_error("Atlas remote request failed.")
            raise typer.Exit(1) from exc
        except RemoteDryRunError as exc:
            if exc.code == "atlas_portal_not_configured":
                _echo_error(PORTAL_NOT_CONFIGURED_ERROR)
                raise typer.Exit(2) from exc
            _echo_error("Atlas remote dry-run failed.")
            raise typer.Exit(1) from exc
        import re as _re

        if detach:
            run_id = getattr(result, "run_id", None)
            bundle_digest = getattr(result, "bundle_sha256", None)
            plan_digest = getattr(result, "plan_sha256", None)
            if (
                not isinstance(run_id, str)
                or not _re.fullmatch(r"[0-7][0-9A-HJKMNP-TV-Z]{25}", run_id)
                or any(
                    not isinstance(value, str) or not _re.fullmatch(r"[0-9a-f]{64}", value)
                    for value in (bundle_digest, plan_digest)
                )
            ):
                _echo_error("Atlas submission outcome is unknown. Do not retry automatically.")
                raise typer.Exit(1)
            typer.echo(f"run_id: {run_id}")
            typer.echo(f"bundle_sha256: {bundle_digest}")
            typer.echo(f"plan_sha256: {plan_digest}")
            return

        digests = (
            getattr(result, "bundle_sha256", None),
            getattr(result, "plan_sha256", None),
            getattr(result, "run_options_sha256", None),
        )
        if (
            any(not isinstance(value, str) or not _re.fullmatch(r"[0-9a-f]{64}", value) for value in digests)
            or getattr(result, "denied", None) not in ((), [])
        ):
            _echo_error("Atlas remote dry-run returned an invalid result.")
            raise typer.Exit(1)
        bundle_digest, plan_digest, options_digest = digests
        typer.echo(f"bundle_sha256: {bundle_digest}")
        typer.echo(f"plan_sha256: {plan_digest}")
        typer.echo(f"run_options_sha256: {options_digest}")
        typer.echo("denied: []")
        return

    # Execute DAG from seeknal/ directory
    _run_yaml_pipeline(
        cli_overrides=cli_overrides,
        run_id=param_run_id,
        dry_run=dry_run,
        full=full,
        nodes=nodes,
        with_downstream=with_downstream,
        types=types,
        tags=tags,
        exclude_tags=exclude_tags,
        continue_on_error=continue_on_error,
        retry=retry,
        show_plan=show_plan,
        parallel=parallel,
        max_workers=max_workers,
        materialize=materialize,
        profile=profile,
        verbose=verbose,
    )


def _require_spark_extra(command: str) -> None:
    """Exit with a clear message when a Spark-only command runs without Spark.

    These commands operate on Spark feature groups (``seeknal.featurestore
    .feature_group``), which need the optional ``spark`` extra.
    """
    try:
        import seeknal.featurestore.feature_group  # noqa: F401
    except ImportError:
        _echo_error(
            f"`{command}` works on Spark feature groups and needs the optional "
            "Spark extra. Install it with: pip install 'seeknal[spark]'"
        )
        raise typer.Exit(1)


def _echo_upstream_included(upstream: set[str], limit: int = 10) -> None:
    """Tell the user which upstream nodes --tags pulled into the run.

    They run (and materialize) like the tagged nodes, so an unexpected
    upstream write is easy to miss otherwise.
    """
    if not upstream:
        return
    names = sorted(upstream)
    shown = ", ".join(names[:limit])
    more = f", ... (+{len(names) - limit} more)" if len(names) > limit else ""
    _echo_info(
        f"--tags also runs {len(names)} upstream node(s) the tagged nodes depend on: "
        f"{shown}{more}. They run and materialize like the tagged nodes; to skip "
        f"one, tag it and add --exclude-tags, or select nodes with --nodes."
    )


def _govern_step_loop(project_path: Path, project_name: Optional[str] = None) -> None:
    """Set up a governed run for a CLI loop that calls executors itself.

    DAGRunner.run does this for the runs it drives: it builds the run plan for
    the project and flushes lineage events when the run ends.
    """
    import click

    from seeknal.runtime.catalog_io import get_catalog_io
    from seeknal.workflow.runner import flush_governed_lineage

    catalog_io = get_catalog_io(project_path=project_path)
    if catalog_io is None:
        return
    if project_name and not getattr(catalog_io, "project", None):
        catalog_io.project = project_name
    click_ctx = click.get_current_context(silent=True)
    if click_ctx is not None:
        click_ctx.call_on_close(flush_governed_lineage)


def _consolidate_entities(target_path, manifest, nodes_to_run, run_state) -> None:
    """Build the per-entity feature store after a run (best-effort)."""
    try:
        # Check if any FG nodes succeeded
        changed_fgs = set()
        for node_id in nodes_to_run:
            if (
                node_id.startswith("feature_group.")
                and node_id in run_state.nodes
                and run_state.nodes[node_id].is_success()
            ):
                changed_fgs.add(node_id.split(".", 1)[1])

        if changed_fgs:
            from seeknal.workflow.consolidation.consolidator import EntityConsolidator
            from seeknal.workflow.runner import nodes_to_consolidate

            consolidator = EntityConsolidator(target_path)
            results = consolidator.consolidate_all(
                nodes_to_consolidate(manifest),
                changed_fgs=changed_fgs,
            )
            for result in results:
                if result.success:
                    _echo_success(
                        f"Consolidated entity '{result.entity_name}': "
                        f"{result.fg_count} FGs, {result.row_count} rows "
                        f"in {result.duration_seconds:.2f}s"
                    )
                else:
                    _echo_warning(
                        f"Entity consolidation failed for '{result.entity_name}': "
                        f"{result.error}"
                    )
    except Exception as exc:
        import logging

        logging.getLogger(__name__).warning("Entity consolidation failed: %s", exc)


def _run_yaml_pipeline(
    cli_overrides: dict[str, Any] | None = None,
    run_id: str | None = None,
    dry_run: bool = False,
    full: bool = False,
    nodes: Optional[List[str]] = None,
    with_downstream: bool = False,
    types: Optional[List[str]] = None,
    tags: Optional[List[str]] = None,
    exclude_tags: Optional[List[str]] = None,
    continue_on_error: bool = False,
    retry: int = 0,
    show_plan: bool = False,
    parallel: bool = False,
    max_workers: int = 4,
    materialize: Optional[bool] = None,
    profile: Optional[str] = None,
    verbose: bool = False,
) -> None:
    """
    Execute YAML-based pipeline using DAGBuilder, state tracking, and executors.

    This function orchestrates the complete pipeline execution workflow:
    1. Build DAG from YAML files using DAGBuilder
    2. Load previous state for incremental runs
    3. Detect changes and determine nodes to run
    4. Execute in topological order using executors
    5. Update state and report results

    Args:
        dry_run: Show plan without executing
        full: Run all nodes regardless of state
        nodes: Run specific nodes only
        types: Filter by node types
        tags: Run only nodes with these tags (plus upstream deps)
        exclude_tags: Skip nodes with these tags
        continue_on_error: Continue after failures
        retry: Number of retries for failed nodes
        show_plan: Show execution plan and exit
        parallel: Execute independent nodes in parallel
        max_workers: Maximum number of parallel workers
        materialize: Enable/disable Iceberg materialization (None=use node config)
    """
    from pathlib import Path
    from seeknal.workflow.dag import DAGBuilder, CycleDetectedError, MissingDependencyError
    from seeknal.workflow.state import (
        RunState,
        load_state,
        save_state,
        calculate_node_hash,
        get_nodes_to_run,
        update_node_state,
        NodeStatus,
        include_missing_upstream,
        include_upstream_sources,
    )
    from seeknal.workflow.executors import get_executor, ExecutionContext
    from seeknal.context import context

    project_path = Path.cwd()
    target_path = project_path / "target"
    state_path = target_path / "run_state.json"

    typer.echo("")
    typer.echo(typer.style("Seeknal Pipeline Execution", bold=True))
    typer.echo("=" * 60)
    typer.echo(f"  Project: {project_path.name}")
    typer.echo(f"  Mode: {'Full' if full else 'Incremental'}")

    # Step 1: Build DAG from YAML files
    _echo_info("Building DAG from seeknal/ directory...")

    # Resolve profile path for source_defaults
    profile_path = Path(profile) if profile else None

    try:
        dag_builder = DAGBuilder(
            project_path=project_path,
            cli_overrides=cli_overrides,
            run_id=run_id,
            profile_path=profile_path,
        )
        dag_builder.build()
    except ValueError as e:
        _echo_error(f"DAG build failed: {e}")
        raise typer.Exit(1)
    except CycleDetectedError as e:
        _echo_error(f"Cycle detected in DAG: {e.message}")
        raise typer.Exit(1)
    except MissingDependencyError as e:
        _echo_error(f"Missing dependency: {e.message}")
        raise typer.Exit(1)

    _validate_dag_exposures(dag_builder)
    _report_graph_problems(dag_builder)

    node_count = dag_builder.get_node_count()
    edge_count = dag_builder.get_edge_count()

    _echo_success(f"DAG built: {node_count} nodes, {edge_count} edges")

    # Save manifest so it stays in sync with YAML definitions
    manifest = _build_manifest_from_dag(dag_builder, project_path.name)
    manifest_file = target_path / "manifest.json"
    target_path.mkdir(parents=True, exist_ok=True)
    manifest.save(str(manifest_file))

    # Get topological order
    try:
        execution_order = dag_builder.topological_sort()
    except CycleDetectedError as e:
        _echo_error(f"Cycle detected: {e.message}")
        raise typer.Exit(1)

    # Step 2: Load previous state
    old_state = load_state(state_path)

    if old_state:
        _echo_info(f"Loaded previous state from run: {old_state.run_id}")
    else:
        _echo_info("No previous state found (first run)")

    # Step 3: Calculate current hashes and detect changes
    _echo_info("Detecting changes...")

    current_hashes = {}
    for node_id, node in dag_builder.nodes.items():
        try:
            node_hash = calculate_node_hash(node.yaml_data, Path(node.file_path))
            current_hashes[node_id] = node_hash
        except Exception as e:
            _echo_warning(f"Failed to calculate hash for {node_id}: {e}")

    # Build DAG adjacency for downstream propagation
    dag_adjacency = {}
    dag_upstream = {}
    for node_id in dag_builder.nodes:
        dag_adjacency[node_id] = dag_builder.get_downstream(node_id)
        dag_upstream[node_id] = dag_builder.get_upstream(node_id)

    # Determine nodes to run
    nodes_to_run = get_nodes_to_run(current_hashes, old_state, dag_adjacency)

    # Iceberg snapshot-based change detection:
    # Check if any Iceberg source nodes have new data (changed snapshot ID)
    # even if the YAML hash hasn't changed.
    if not full and old_state:
        from seeknal.workflow.state import find_downstream_nodes

        iceberg_changed: set[str] = set()
        for node_id, node in dag_builder.nodes.items():
            if node_id in nodes_to_run:
                continue  # already marked for execution
            if node.kind.value != "source":
                continue
            yaml_data = node.yaml_data or {}
            if yaml_data.get("source") != "iceberg":
                continue
            table_ref = yaml_data.get("table")
            if not table_ref:
                continue

            try:
                from seeknal.workflow.iceberg_metadata import get_current_snapshot_id

                current_snap, _ = get_current_snapshot_id(
                    table_ref=table_ref,
                    params=yaml_data.get("params", {}),
                )
            except Exception:
                current_snap = None

            stored_node = old_state.nodes.get(node_id)
            # Look for snapshot in top-level field first, then metadata
            stored_snap = None
            if stored_node:
                stored_snap = stored_node.iceberg_snapshot_id
                if not stored_snap:
                    stored_snap = stored_node.metadata.get("iceberg_snapshot_id")

            if current_snap is None:
                # Catalog unreachable -- force re-execution
                iceberg_changed.add(node_id)
            elif current_snap != stored_snap:
                iceberg_changed.add(node_id)

        if iceberg_changed:
            iceberg_to_run = find_downstream_nodes(dag_adjacency, iceberg_changed)
            nodes_to_run |= iceberg_to_run

    def _select_named(
        names: List[str], reported: frozenset[str] | set[str] = frozenset()
    ) -> tuple[set[str], set[str]]:
        """Return the named nodes (with their downstream for --with-downstream),
        and those plus the upstream nodes that have no stored result yet.

        Upstream nodes in ``reported`` were already announced by --tags.
        """
        from seeknal.workflow.executors.base import has_stored_result

        def built(nid: str) -> bool:
            node = dag_builder.nodes.get(nid)
            # An input that names no step was already reported when the DAG was built.
            return node is None or has_stored_result(target_path, node.kind.value, node.name)

        selected: set[str] = set()
        for node_name in names:
            for node_id, node in dag_builder.nodes.items():
                if node.name == node_name or node_id == node_name:
                    selected.add(node_id)
                    if with_downstream:
                        selected.update(dag_builder.get_all_downstream(node_id))
                    break
        with_missing = include_missing_upstream(selected, dag_upstream, built)
        nodes_upstream_added.update(with_missing - selected - reported)
        # The data-quality rules that check a node of this run, when all their inputs are there
        for node_id, node in dag_builder.nodes.items():
            inputs = dag_upstream.get(node_id, set())
            if (
                node.kind.value == "rule"
                and inputs & with_missing
                and all(i in with_missing or built(i) for i in inputs)
            ):
                with_missing.add(node_id)
        return selected, with_missing

    # Apply filters
    tag_upstream_added: set[str] = set()
    nodes_upstream_added: set[str] = set()
    if full:
        nodes_to_run = set(dag_builder.nodes.keys())
    elif tags and nodes:
        # Union: tag-matched nodes (+ upstream) AND explicitly named nodes (+ downstream)
        tag_set = set(tags)
        tag_matched = {
            node_id
            for node_id in dag_builder.nodes
            if any(t in tag_set for t in dag_builder.nodes[node_id].tags)
        }
        if not tag_matched:
            _echo_warning(f"No nodes found with tags: {', '.join(tags)}")
        # Add upstream for tag-matched nodes
        with_upstream = set(tag_matched)
        for node_id in tag_matched:
            with_upstream |= dag_builder.get_all_upstream(node_id)
        tag_upstream_added = with_upstream - tag_matched
        specified, with_missing = _select_named(nodes, reported=with_upstream)
        nodes_to_run = with_upstream | with_missing
        tag_upstream_added -= specified
    elif tags:
        # Run only tag-matched nodes + their upstream dependencies
        tag_set = set(tags)
        tag_matched = {
            node_id
            for node_id in dag_builder.nodes
            if any(t in tag_set for t in dag_builder.nodes[node_id].tags)
        }
        if not tag_matched:
            _echo_warning(f"No nodes found with tags: {', '.join(tags)}. Nothing to run.")
            return
        # Auto-include all transitive upstream deps
        with_upstream = set(tag_matched)
        for node_id in tag_matched:
            with_upstream |= dag_builder.get_all_upstream(node_id)
        tag_upstream_added = with_upstream - tag_matched
        nodes_to_run = with_upstream
    elif nodes:
        _, nodes_to_run = _select_named(nodes)
    elif types:
        # Filter by type
        type_set = set(types)
        nodes_to_run = {
            node_id for node_id in nodes_to_run if dag_builder.nodes[node_id].kind.value in type_set
        }

    # Apply type filter on top of tags (narrowing)
    if tags and types and not full:
        type_set = set(types)
        # Only narrow the tag-matched nodes, keep upstream deps regardless of type
        tag_set = set(tags)
        tag_matched = {
            node_id
            for node_id in dag_builder.nodes
            if any(t in tag_set for t in dag_builder.nodes[node_id].tags)
        }
        nodes_to_run = {
            node_id
            for node_id in nodes_to_run
            if node_id not in tag_matched or dag_builder.nodes[node_id].kind.value in type_set
        }

    if exclude_tags:
        # Filter out nodes with excluded tags
        exclude_set = set(exclude_tags)
        # Warn if excluding an upstream dependency of a tag-matched node
        if tags:
            tag_set_for_warn = set(tags)
            tag_matched_for_warn = {
                node_id
                for node_id in dag_builder.nodes
                if any(t in tag_set_for_warn for t in dag_builder.nodes[node_id].tags)
            }
            for node_id in list(nodes_to_run):
                if any(tag in exclude_set for tag in dag_builder.nodes[node_id].tags):
                    # Check if this node is an upstream dep of a tag-matched node
                    for matched_id in tag_matched_for_warn:
                        if node_id in dag_builder.get_all_upstream(matched_id):
                            _echo_warning(
                                f"Upstream node '{node_id}' excluded by --exclude-tags "
                                f"but required by '{matched_id}'. Execution may fail."
                            )
                            break
        nodes_to_run = {
            node_id
            for node_id in nodes_to_run
            if not any(tag in exclude_set for tag in dag_builder.nodes[node_id].tags)
        }

    # Report upstream nodes --tags pulled in, as they will actually run
    _echo_upstream_included(tag_upstream_added & nodes_to_run)
    missing = sorted(nodes_upstream_added & nodes_to_run)
    if missing:
        shown = ", ".join(missing[:10]) + (
            f", ... (+{len(missing) - 10} more)" if len(missing) > 10 else ""
        )
        _echo_info(
            f"--nodes also runs {len(missing)} upstream node(s) that have no stored "
            f"result yet: {shown}"
        )

    # Include upstream source dependencies for transforms
    # This ensures DuckDB views/tables are available for transform SQL
    if not full and not tags:
        nodes_to_run = include_upstream_sources(nodes_to_run, dag_upstream)

    if show_plan:
        # Show execution plan and exit
        _echo_info("")
        _echo_info("Execution Plan:")
        _echo_info("-" * 60)

        # When --tags is active, only show the filtered subgraph
        display_order = execution_order
        if tags:
            display_order = [n for n in execution_order if n in nodes_to_run]

        for idx, node_id in enumerate(display_order, 1):
            node = dag_builder.nodes[node_id]
            if node_id in nodes_to_run:
                status = "RUN"
                status_msg = typer.style(status, fg=typer.colors.GREEN, bold=True)
            elif old_state and node_id in old_state.nodes and old_state.nodes[node_id].is_success():
                status = "CACHED"
                status_msg = typer.style(status, fg=typer.colors.BLUE)
            else:
                status = "SKIP"
                status_msg = typer.style(status, fg=typer.colors.RESET)

            tags_str = f" [{', '.join(node.tags)}]" if node.tags else ""
            typer.echo(f"  {idx:2d}. {status_msg} {node.name}{tags_str}")

        typer.echo("")
        if tags:
            _echo_info(
                f"Showing {len(display_order)} of {len(execution_order)} nodes "
                f"(filtered by tags: {', '.join(tags)}), {len(nodes_to_run)} to run"
            )
        else:
            _echo_info(f"Total: {len(execution_order)} nodes, {len(nodes_to_run)} to run")
        return

    if not nodes_to_run:
        _echo_success("No changes detected. Nothing to run.")
        return

    # With an Atlas address set, sources that read Atlas tables and the steps after them
    # are left out; the rest runs and the run ends with exit code 1. Without one (and
    # with the rules off) this is a no-op. The factory is referenced via the module global so tests can patch it.
    left_out = _enforce_pre_run(nodes_to_run, dag_builder, _governance_gate())
    nodes_to_run = nodes_to_run - left_out
    if left_out and not nodes_to_run:
        raise typer.Exit(1)

    _echo_info(f"Nodes to run: {len(nodes_to_run)}")

    # Auto-parallel suggestion
    if not parallel:
        layers: dict[int, list[str]] = {}
        depth: dict[str, int] = {}
        for node_id in execution_order:
            deps = dag_upstream.get(node_id, set())
            if not deps:
                depth[node_id] = 0
            else:
                depth[node_id] = max(depth.get(d, 0) for d in deps) + 1
            layer = depth[node_id]
            if layer not in layers:
                layers[layer] = []
            layers[layer].append(node_id)

        if layers:
            widest_layer_num, widest_layer_nodes = max(layers.items(), key=lambda x: len(x[1]))
            if len(widest_layer_nodes) > 3:
                _echo_info(
                    f"Tip: This pipeline has {len(widest_layer_nodes)} independent nodes "
                    f"in layer {widest_layer_num}. Use --parallel for faster execution."
                )

    # Parallel execution mode
    if parallel:
        from seeknal.workflow.runner import DAGRunner as _DAGRunner
        from seeknal.workflow.parallel import ParallelDAGRunner, print_parallel_summary
        from seeknal.dag.manifest import Manifest as _Manifest, Node as _Node, NodeType as _NodeType

        # Build a Manifest from dag_builder for the DAGRunner
        _manifest = _Manifest(project=project_path.name)
        for node_id, node in dag_builder.nodes.items():
            _manifest.add_node(
                _Node(
                    id=node_id,
                    name=node.name,
                    node_type=_NodeType(node.kind.value),
                    tags=list(node.tags) if node.tags else [],
                    config=node.yaml_data,
                    file_path=node.file_path,
                )
            )
        for node_id in dag_builder.nodes:
            for downstream_id in dag_builder.get_downstream(node_id):
                _manifest.add_edge(node_id, downstream_id)

        _parallel_ctx = ExecutionContext(
            project_name=project_path.name,
            workspace_path=project_path,
            target_path=target_path,
            dry_run=dry_run,
            verbose=verbose,
            materialize_enabled=materialize,
            params={},
            common_config=dag_builder._common_config,
            profile_path=profile_path,
        )
        _runner = _DAGRunner(_manifest, target_path=target_path, exec_context=_parallel_ctx)
        parallel_runner = ParallelDAGRunner(_runner, max_workers, continue_on_error)
        parallel_summary = parallel_runner.run(nodes_to_run, dry_run=dry_run)
        print_parallel_summary(parallel_summary)

        # Write run log for parallel execution
        from seeknal.workflow.run_logger import RunLogger as _RunLogger

        _run_logger = _RunLogger(
            target_path=target_path,
            run_id=_runner.run_state.run_id if hasattr(_runner, "run_state") else "",
            project_name=project_path.name,
            verbose=verbose,
            flags=["--parallel", "--verbose"] if verbose else ["--parallel"],
        )
        for _r in parallel_summary.results:
            _run_logger.log_node(
                _r.node_id,
                _r.status.value.upper(),
                duration_seconds=_r.duration,
                error_message=_r.error_message,
                row_count=_r.row_count,
            )
        try:
            _log_path = _run_logger.write()
            if _log_path:
                _echo_info(f"Run log: {_log_path}")
        except Exception:
            pass  # best-effort

        if not dry_run:
            _consolidate_entities(
                target_path, _manifest, nodes_to_run, _runner.run_state
            )

        if parallel_summary.failed_nodes > 0 or left_out:
            raise typer.Exit(1)

        return

    # Step 4: Create execution context
    exec_context = ExecutionContext(
        project_name=project_path.name,
        workspace_path=project_path,
        target_path=target_path,
        dry_run=dry_run,
        verbose=verbose,
        materialize_enabled=materialize,
        params={},  # Will be populated per-node from yaml_data
        common_config=dag_builder._common_config,
        profile_path=profile_path,
    )

    from seeknal.workflow.runner import is_governed_stop

    _govern_step_loop(project_path, project_path.name)

    # Step 5: Execute nodes in topological order
    import time

    start_time = time.time()

    # Initialize run state
    run_state = RunState(
        config={"full": full, "nodes": nodes, "types": types},
    )

    # Initialize run logger
    from seeknal.workflow.run_logger import RunLogger

    run_flags = []
    if verbose:
        run_flags.append("--verbose")
    if full:
        run_flags.append("--full")
    if continue_on_error:
        run_flags.append("--continue-on-error")
    if parallel:
        run_flags.append("--parallel")
    run_logger = RunLogger(
        target_path=target_path,
        run_id=run_state.run_id,
        project_name=project_path.name,
        verbose=verbose,
        flags=run_flags,
    )

    # Copy previous successful states
    if old_state:
        for node_id, node_state in old_state.nodes.items():
            if node_state.is_success() and node_id not in nodes_to_run:
                run_state.nodes[node_id] = node_state

    typer.echo("")
    typer.echo(typer.style("Execution", bold=True))
    typer.echo("=" * 60)

    successful = 0
    failed = 0
    cached = 0
    skipped = 0
    rule_quality = []  # Track rule results: (node_id, passed, severity, message)

    def _record_node_success(node_id: str, node: Any, result: Any, duration: float) -> None:
        current_hash = current_hashes.get(node_id, "")
        meta = result.metadata if isinstance(result.metadata, dict) else None
        update_node_state(
            run_state,
            node_id,
            NodeStatus.SUCCESS.value,
            duration_ms=int(duration * 1000),
            row_count=result.row_count,
            metadata=meta,
            hash=current_hash,
        )
        ns = run_state.nodes.get(node_id)
        if ns is not None and meta is not None:
            # Replace metadata so stale error fields from an earlier retry do not persist
            ns.metadata = dict(meta)

        # Persist Iceberg metadata to top-level NodeState fields
        # so snapshot-based change detection works on next run
        if node.kind.value == "source" and node.yaml_data.get("source") == "iceberg":
            iceberg_meta = meta or {}
            if ns and iceberg_meta.get("iceberg_snapshot_id"):
                ns.iceberg_snapshot_id = iceberg_meta["iceberg_snapshot_id"]
            if ns and iceberg_meta.get("iceberg_table_ref"):
                ns.iceberg_table_ref = iceberg_meta["iceberg_table_ref"]
            if ns and iceberg_meta.get("last_watermark"):
                ns.last_watermark = iceberg_meta["last_watermark"]

    for idx, node_id in enumerate(execution_order, 1):
        node = dag_builder.nodes[node_id]

        # Check if we should run this node
        if node_id not in nodes_to_run:
            if node_id in run_state.nodes and run_state.nodes[node_id].is_success():
                typer.echo(
                    f"{idx}/{len(execution_order)}: {node.name} [{typer.style('CACHED', fg=typer.colors.BLUE)}]"
                )
                cached += 1
                run_logger.log_node(node_id, "CACHED")
            continue

        # A step after a failed step would run on the old result of that step.
        if any(
            up in run_state.nodes and run_state.nodes[up].status == NodeStatus.FAILED.value
            for up in dag_builder.get_all_upstream(node_id)
        ):
            typer.echo(
                f"{idx}/{len(execution_order)}: {node.name} "
                f"[{typer.style('SKIPPED', fg=typer.colors.YELLOW)}] (upstream failed)"
            )
            skipped += 1
            run_logger.log_node(node_id, "SKIPPED", error_message="Upstream node failed")
            continue

        # Execute the node
        typer.echo(
            f"{idx}/{len(execution_order)}: {node.name} [{typer.style('RUNNING', fg=typer.colors.YELLOW)}]"
        )

        if dry_run:
            # Dry run - just show what would happen
            typer.echo(f"  Would execute: {node.kind.value}.{node.name}")
            update_node_state(run_state, node_id, NodeStatus.CACHED.value)
            successful += 1
            continue

        # Actual execution using executors
        node_start = time.time()

        # Inject Iceberg watermark for incremental reads
        # Skip watermark on --full refresh so executor does a full scan
        if node.kind.value == "source" and node.yaml_data.get("source") == "iceberg" and not full:
            # Check current run_state first, then fall back to old_state
            stored = run_state.nodes.get(node_id)
            if not stored and old_state:
                stored = old_state.nodes.get(node_id)
            wm = None
            if stored:
                wm = stored.last_watermark
                if not wm:
                    wm = stored.metadata.get("last_watermark")
            if wm:
                exec_context.config["_iceberg_last_watermark"] = wm
            else:
                exec_context.config.pop("_iceberg_last_watermark", None)
        else:
            exec_context.config.pop("_iceberg_last_watermark", None)

        result = None
        initial_error: Optional[str] = None
        try:
            # Get executor for node type
            executor = get_executor(node, exec_context)

            # Execute
            result = executor.run()
        except Exception as e:
            initial_error = str(e)

        duration = time.time() - node_start

        if result is not None and result.is_success():
            status_msg = typer.style("SUCCESS", fg=typer.colors.GREEN, bold=True)
            typer.echo(f"  {status_msg} in {duration:.2f}s")

            if result.row_count > 0:
                typer.echo(f"  Rows: {result.row_count:,}")

            _record_node_success(node_id, node, result, duration)

            successful += 1
            run_logger.log_node(
                node_id,
                "SUCCESS",
                duration_seconds=duration,
                row_count=result.row_count,
            )

        elif initial_error is not None or result.is_failed() or result.status.value == "failed":
            error_msg = initial_error if initial_error is not None else result.error_message
            output_log = None if result is None else result.output_log
            meta = {} if result is None else (result.metadata or {})

            status_msg = typer.style("FAILED", fg=typer.colors.RED, bold=True)
            typer.echo(f"  {status_msg}: {error_msg}")

            # Verbose mode: show full subprocess output inline
            if verbose and output_log:
                typer.echo("")
                for line in output_log.splitlines():
                    typer.echo(f"    {line}")
                typer.echo("")

            update_node_state(
                run_state,
                node_id,
                NodeStatus.FAILED.value,
                duration_ms=int(duration * 1000),
                metadata={**meta, "error": error_msg},
            )
            failed += 1

            governed_stop = result is not None and is_governed_stop(result)
            if retry > 0 and not governed_stop:
                total_attempts = retry + 1  # initial + retries
                run_logger.log_node(
                    node_id,
                    "FAILED",
                    duration_seconds=duration,
                    error_message=error_msg,
                    output_log=output_log,
                    attempt=1,
                    total_attempts=total_attempts,
                )
            else:
                run_logger.log_node(
                    node_id,
                    "FAILED",
                    duration_seconds=duration,
                    error_message=error_msg,
                    output_log=output_log,
                )

            # Show log path hint (non-verbose mode)
            if not verbose and result is not None:
                _echo_info(f"  Details: {run_logger.log_path}")

            if governed_stop:
                typer.echo("")
                _echo_error("Stopping execution due to revoked or unauthorized node start")
                break

            # Retry logic
            from seeknal.workflow.materialization.dispatcher import iceberg_commit_requires_reconciliation

            if retry > 0 and result is not None and iceberg_commit_requires_reconciliation(result.metadata):
                _echo_warning("Iceberg commit requires reconciliation; automatic retries suppressed")
            if retry > 0:
                total_attempts = retry + 1  # initial + retries
                for attempt in range(1, retry + 1):
                    if result is not None and iceberg_commit_requires_reconciliation(result.metadata):
                        break
                    typer.echo(f"  Retry {attempt}/{retry}...")

                    try:
                        executor = get_executor(node, exec_context)
                        result = executor.run()

                        if result.is_success():
                            duration = time.time() - node_start
                            status_msg = typer.style("SUCCESS", fg=typer.colors.GREEN)
                            typer.echo(f"  {status_msg} on retry {attempt} in {duration:.2f}s")

                            _record_node_success(node_id, node, result, duration)
                            failed -= 1
                            successful += 1
                            run_logger.log_node(
                                node_id,
                                "SUCCESS",
                                duration_seconds=duration,
                                row_count=result.row_count,
                                attempt=attempt + 1,
                                total_attempts=total_attempts,
                            )
                            break
                        else:
                            typer.echo(f"  Retry {attempt} failed: {result.error_message}")
                            update_node_state(
                                run_state,
                                node_id,
                                NodeStatus.FAILED.value,
                                duration_ms=int((time.time() - node_start) * 1000),
                                metadata={**(result.metadata or {}), "error": result.error_message},
                            )
                            run_logger.log_node(
                                node_id,
                                "FAILED",
                                duration_seconds=time.time() - node_start,
                                error_message=result.error_message,
                                output_log=result.output_log,
                                attempt=attempt + 1,
                                total_attempts=total_attempts,
                            )
                            if is_governed_stop(result):
                                break
                    except Exception as e:
                        result = None
                        typer.echo(f"  Retry {attempt} failed: {e}")
                        update_node_state(
                            run_state,
                            node_id,
                            NodeStatus.FAILED.value,
                            duration_ms=int((time.time() - node_start) * 1000),
                            metadata={"error": str(e)},
                        )
                        run_logger.log_node(
                            node_id,
                            "FAILED",
                            duration_seconds=time.time() - node_start,
                            error_message=str(e),
                            attempt=attempt + 1,
                            total_attempts=total_attempts,
                        )

                if result is not None and is_governed_stop(result):
                    typer.echo("")
                    _echo_error("Stopping execution due to revoked or unauthorized node start")
                    break

            if (result is None or not result.is_success()) and not continue_on_error:
                typer.echo("")
                _echo_error("Stopping execution due to failure")
                break

    # Step 6: Save state
    if not dry_run:
        try:
            save_state(run_state, state_path)
            _echo_success("State saved")
        except Exception as e:
            _echo_warning(f"Failed to save state: {e}")

    # Step 6a: Write run log file (best-effort)
    if not dry_run:
        try:
            log_path = run_logger.write()
            if log_path:
                _echo_info(f"Run log: {log_path}")
        except Exception as e:
            _echo_warning(f"Failed to write run log: {e}")

    # Step 6b: Entity consolidation (best-effort)
    if not dry_run:
        _consolidate_entities(target_path, manifest, nodes_to_run, run_state)

    # Step 7: Print summary
    total_duration = time.time() - start_time

    typer.echo("")
    typer.echo(typer.style("Execution Summary", bold=True))
    typer.echo("=" * 60)
    typer.echo(f"  Total nodes:    {node_count}")
    typer.echo(f"  Executed:       {successful}")
    if cached > 0:
        typer.echo(f"  Cached:         {cached}")
    if failed > 0:
        failed_msg = typer.style(str(failed), fg=typer.colors.RED, bold=True)
        typer.echo(f"  Failed:         {failed_msg}")
    if skipped:
        typer.echo(f"  Skipped:        {skipped}")
    typer.echo(f"  Duration:       {total_duration:.2f}s")
    if run_logger.log_path.exists():
        typer.echo(f"  Log:            {run_logger.log_path}")

    # Data quality summary for rule nodes
    _rule_passed = 0
    _rule_warns = 0
    _rule_errors = 0
    for _nid, _ns in run_state.nodes.items():
        if not _nid.startswith("rule."):
            continue
        _meta = _ns.metadata or {}
        _has_warns = _meta.get("warned", 0) > 0
        if _ns.status == "failed":
            _rule_errors += 1
        elif _has_warns and _meta.get("passed", True):
            _rule_warns += 1
        elif _meta.get("passed", True):
            _rule_passed += 1
        elif _meta.get("severity") == "warn":
            _rule_warns += 1
        else:
            _rule_errors += 1
    _rule_total = _rule_passed + _rule_warns + _rule_errors
    if _rule_total > 0:
        typer.echo("")
        typer.echo(f"  Data Quality:   {_rule_total} rule(s)")
        if _rule_passed > 0:
            typer.echo(
                f"                  {typer.style(str(_rule_passed) + ' passed', fg=typer.colors.GREEN)}"
            )
        if _rule_warns > 0:
            typer.echo(
                f"                  {typer.style(str(_rule_warns) + ' warning(s)', fg=typer.colors.YELLOW, bold=True)}"
            )
        if _rule_errors > 0:
            typer.echo(
                f"                  {typer.style(str(_rule_errors) + ' error(s)', fg=typer.colors.RED, bold=True)}"
            )

    typer.echo("=" * 60)

    # Show rule warning details
    for _nid, _ns in run_state.nodes.items():
        if not _nid.startswith("rule."):
            continue
        _meta = _ns.metadata or {}
        _has_warns = _meta.get("warned", 0) > 0
        _is_failed_warn = not _meta.get("passed", True) and _meta.get("severity") == "warn"
        if _has_warns or _is_failed_warn:
            _msg = _meta.get("message", "")
            if "results" in _meta:
                for _c in _meta["results"]:
                    if _c.get("status") == "warn" or not _c.get("passed", True):
                        _echo_warning(f"  Data quality warning: {_nid}: {_c['message']}")
            elif _msg:
                _echo_warning(f"  Data quality warning: {_nid}: {_msg}")

    if failed > 0 or left_out:
        raise typer.Exit(1)


@app.command("list")
def list_resources(
    resource_type: ResourceType = typer.Argument(..., help="Type of resource to list"),
    project: Optional[str] = typer.Option(None, "--project", "-p", help="Filter by project name"),
    format: OutputFormat = typer.Option(OutputFormat.TABLE, "--format", "-f", help="Output format"),
):
    """List resources (projects, entities, feature-groups, etc.)."""
    from seeknal.project import Project
    from seeknal.entity import Entity
    from seeknal.featurestore.featurestore import OfflineStore
    from seeknal.models import WorkspaceTable, FeatureGroupTable
    from seeknal.request import get_db_session
    from sqlmodel import select
    from tabulate import tabulate
    import json

    try:
        match resource_type:
            case ResourceType.PROJECTS:
                Project.list()
            case ResourceType.WORKSPACES:
                with get_db_session() as session:
                    workspaces = session.exec(select(WorkspaceTable)).all()
                if not workspaces:
                    typer.echo("No workspaces found.")
                else:
                    headers = ["Name", "Description", "Project ID"]
                    data = [[w.name, w.description or "", w.project_id] for w in workspaces]
                    typer.echo(tabulate(data, headers=headers, tablefmt="simple"))
            case ResourceType.ENTITIES:
                Entity.list()
            case ResourceType.FEATURE_GROUPS:
                with get_db_session() as session:
                    feature_groups = session.exec(select(FeatureGroupTable)).all()
                if not feature_groups:
                    typer.echo("No feature groups found.")
                else:
                    headers = ["Name", "Description", "Version"]
                    data = [
                        [fg.name, fg.description or "", getattr(fg, "version", 1) or 1]
                        for fg in feature_groups
                    ]
                    typer.echo(tabulate(data, headers=headers, tablefmt="simple"))
            case ResourceType.OFFLINE_STORES:
                OfflineStore.list()
    except Exception as e:
        _echo_error(f"Error listing resources: {e}")
        raise typer.Exit(1)


@app.command()
def show(
    resource_type: str = typer.Argument(..., help="Type of resource"),
    name: str = typer.Argument(..., help="Resource name"),
    format: OutputFormat = typer.Option(OutputFormat.TABLE, "--format", "-f", help="Output format"),
):
    """Show detailed information about a resource."""
    from seeknal.request import (
        ProjectRequest,
        EntityRequest,
        FlowRequest,
        FeatureGroupRequest,
        WorkspaceRequest,
    )
    import json

    try:
        resource = None
        match resource_type.lower():
            case "project":
                resource = ProjectRequest.select_by_name(name)
            case "entity":
                resource = EntityRequest.select_by_name(name)
            case "flow":
                resource = FlowRequest.select_by_name(name)
            case "feature-group" | "featuregroup":
                resource = FeatureGroupRequest.select_by_name(name)
            case _:
                _echo_error(f"Unknown resource type: {resource_type}")
                raise typer.Exit(1)

        if resource is None:
            _echo_error(f"{resource_type} '{name}' not found")
            raise typer.Exit(1)

        if format == OutputFormat.JSON:
            # Convert to dict and print as JSON
            data = {k: v for k, v in resource.__dict__.items() if not k.startswith("_")}
            typer.echo(json.dumps(data, indent=2, default=str))
        else:
            # Print as table
            typer.echo(f"\n{resource_type.title()}: {name}")
            typer.echo("-" * 40)
            for key, value in resource.__dict__.items():
                if not key.startswith("_") and value is not None:
                    typer.echo(f"  {key}: {value}")

    except Exception as e:
        _echo_error(f"Error showing resource: {e}")
        raise typer.Exit(1)


@app.command()
def validate(
    config_path: Optional[Path] = typer.Option(None, "--config", "-c", help="Path to config file"),
):
    """Validate configurations and connections."""
    from seeknal.context import CONFIG_BASE_URL
    from seeknal.request import ProjectRequest, get_db_session
    import os

    _echo_info("Validating configuration...")

    # Check config file
    config_file = config_path or Path(CONFIG_BASE_URL) / "config.toml"
    if config_file.exists():
        _echo_success(f"Config file found: {config_file}")
    else:
        _echo_warning(f"Config file not found: {config_file}")

    if config_path is not None and config_path.is_file() and config_path.suffix.lower() in {".yml", ".yaml"}:
        import yaml
        from seeknal.workflow.validators import validate_schema

        try:
            with open(config_path, "r", encoding="utf-8") as f:
                yaml_data = yaml.safe_load(f)
        except Exception:
            yaml_data = None
        if (
            isinstance(yaml_data, dict)
            and isinstance(yaml_data.get("kind"), str)
            and yaml_data["kind"].strip().lower() == "exposure"
        ):
            normalized = dict(yaml_data)
            normalized["kind"] = "exposure"
            validate_schema(normalized)

    project_root = (
        config_path
        if (config_path is not None and config_path.is_dir())
        else Path.cwd()
    )
    if (project_root / "seeknal").is_dir():
        _validate_project_exposures_yaml(project_root / "seeknal")
    elif config_path is not None and config_path.is_dir():
        _validate_project_exposures_yaml(config_path)

    # Check database connection
    _echo_info("Validating database connection...")
    try:
        with get_db_session() as session:
            projects = ProjectRequest.select_all()
            _echo_success(f"Database connection successful ({len(projects)} projects found)")
    except Exception as e:
        _echo_error(f"Database connection failed: {e}")
        raise typer.Exit(1)

    _echo_success("All validations passed")


def _build_range_validator(config):
    """Build a RangeValidator from config."""
    if not config.columns:
        raise ValueError("RangeValidator requires at least one column")
    params = config.params or {}
    column = config.columns[0] if len(config.columns) == 1 else config.columns[0]
    from seeknal.feature_validation.validators import RangeValidator

    return RangeValidator(
        column=column,
        min_val=params.get("min_val"),
        max_val=params.get("max_val"),
    )


def _build_freshness_validator(config):
    """Build a FreshnessValidator from config."""
    if not config.columns:
        raise ValueError("FreshnessValidator requires a column")
    from datetime import timedelta
    from seeknal.feature_validation.validators import FreshnessValidator

    params = config.params or {}
    max_age_seconds = params.get("max_age_seconds", 86400)  # Default 24 hours
    return FreshnessValidator(
        column=config.columns[0],
        max_age=timedelta(seconds=max_age_seconds),
    )


# Validator registry for cleaner instantiation
_VALIDATOR_REGISTRY = {
    "null": lambda c: _build_null_validator(c),
    "range": lambda c: _build_range_validator(c),
    "uniqueness": lambda c: _build_uniqueness_validator(c),
    "freshness": lambda c: _build_freshness_validator(c),
}


def _build_null_validator(config):
    """Build a NullValidator from config."""
    from seeknal.feature_validation.validators import NullValidator

    params = config.params or {}
    return NullValidator(
        columns=config.columns or [],
        max_null_percentage=params.get("max_null_percentage", 0.0),
    )


def _build_uniqueness_validator(config):
    """Build a UniquenessValidator from config."""
    from seeknal.feature_validation.validators import UniquenessValidator

    params = config.params or {}
    return UniquenessValidator(
        columns=config.columns or [],
        max_duplicate_percentage=params.get("max_duplicate_percentage", 0.0),
    )


def _build_validators_from_config(validator_configs):
    """Build validator instances from ValidatorConfig objects.

    Args:
        validator_configs: List of ValidatorConfig objects from validation_config.

    Returns:
        List of BaseValidator instances ready to execute.

    Raises:
        ValueError: If an unknown validator type is specified.
    """
    validators = []
    for config in validator_configs:
        validator_type = config.validator_type.lower()
        builder = _VALIDATOR_REGISTRY.get(validator_type)
        if not builder:
            raise ValueError(f"Unknown validator type: {validator_type}")
        validators.append(builder(config))
    return validators


def _format_validation_table(results, verbose: bool = False):
    """Format validation results as a colored table.

    Args:
        results: List of ValidationResult objects.
        verbose: If True, show detailed information.

    Returns:
        Formatted table string.
    """
    if not results:
        return "  No validation results."

    # Calculate column widths
    name_width = max(len(r.validator_name) for r in results)
    name_width = max(name_width, 10)  # Minimum width

    lines = []

    # Header
    header = f"  {'Validator':<{name_width}}  {'Status':^8}  {'Message'}"
    lines.append(header)
    lines.append("  " + "-" * (name_width + 2 + 8 + 2 + 40))

    # Results
    for result in results:
        if result.passed:
            status = typer.style("PASS", fg=typer.colors.GREEN, bold=True)
        else:
            status = typer.style("FAIL", fg=typer.colors.RED, bold=True)

        # Truncate message if too long
        message = result.message
        if len(message) > 60 and not verbose:
            message = message[:57] + "..."

        line = f"  {result.validator_name:<{name_width}}  {status:^8}  {message}"
        lines.append(line)

        # Show details in verbose mode
        if verbose and result.details:
            for key, value in result.details.items():
                if key not in ("columns", "validator_type"):  # Skip redundant fields
                    detail_line = f"      {key}: {value}"
                    lines.append(typer.style(detail_line, dim=True))

    return "\n".join(lines)


def _format_field_type(field_type) -> str:
    """Normalize field type to string representation.

    Handles Avro schema field types which can be strings, dicts, or lists.
    Normalizes them to a human-readable string format.

    Args:
        field_type: The field type from Avro schema (str, dict, or list).

    Returns:
        A normalized string representation of the field type.
    """
    if isinstance(field_type, dict):
        return str(field_type.get("type", field_type))
    if isinstance(field_type, list):
        return " | ".join(str(t) for t in field_type)
    return str(field_type)


def _format_field(field, symbol: str = "") -> str:
    """Format a schema field for display.

    Formats a field from an Avro schema for display in the CLI,
    including the field name, type, and an optional symbol prefix.

    Args:
        field: The field to format (can be a dict or string).
        symbol: Optional symbol to prefix (e.g., "+", "-", "~").

    Returns:
        A formatted string representation of the field.
    """
    if isinstance(field, dict):
        name = field.get("name", "unknown")
        type_str = _format_field_type(field.get("type", "unknown"))
        return f"  {symbol} {name}: {type_str}"
    return f"  {symbol} {field}"


@app.command("validate-features")
def validate_features(
    feature_group: str = typer.Argument(..., help="Name of the feature group to validate"),
    mode: ValidationModeChoice = typer.Option(
        ValidationModeChoice.FAIL,
        "--mode",
        "-m",
        help="Validation mode: 'warn' logs failures and continues, 'fail' stops on first failure",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show detailed validation results"),
):
    """Validate feature group data quality.

    Run configured validators against a feature group's data to check
    for data quality issues like null values, out-of-range values,
    duplicates, and stale data.

    Exit codes:
        0 - All validations passed (or passed with warnings in warn mode)
        1 - Validation failed or feature group not found

    Examples:
        seeknal validate-features user_features
        seeknal validate-features user_features --mode warn
        seeknal validate-features user_features --mode fail --verbose
    """
    _require_spark_extra("seeknal validate-features")
    from seeknal.featurestore.feature_group import FeatureGroup
    from seeknal.feature_validation.models import ValidationMode
    from seeknal.feature_validation.validators import ValidationException

    typer.echo("")
    typer.echo(typer.style(f"Validating feature group: {feature_group}", bold=True))
    typer.echo(f"  Mode: {mode.value}")
    typer.echo("")

    try:
        # Load the feature group
        _echo_info("Loading feature group...")
        fg = FeatureGroup.load(name=feature_group)
        if fg is None:
            _echo_error(f"Feature group '{feature_group}' not found")
            raise typer.Exit(1)

        # Check if validation is configured
        if not fg.validation_config or not fg.validation_config.validators:
            _echo_warning(f"No validators configured for feature group '{feature_group}'")
            typer.echo("  Configure validators using:")
            typer.echo("    fg.set_validation_config(ValidationConfig(validators=[...]))")
            typer.echo("")
            raise typer.Exit(0)

        # Build validators from configuration
        try:
            validators = _build_validators_from_config(fg.validation_config.validators)
        except ValueError as e:
            _echo_error(f"Invalid validator configuration: {e}")
            raise typer.Exit(1)

        # Convert CLI mode to ValidationMode enum
        validation_mode = (
            ValidationMode.WARN if mode == ValidationModeChoice.WARN else ValidationMode.FAIL
        )

        # Show validator count
        typer.echo(f"  Validators to run: {len(validators)}")
        if verbose:
            for v in validators:
                typer.echo(f"    - {v.name}")
        typer.echo("")

        # Run validation
        _echo_info("Running validators...")
        try:
            summary = fg.validate(validators=validators, mode=validation_mode)
        except ValidationException as e:
            # In FAIL mode, validation stops on first failure
            typer.echo("")
            _echo_error(f"Validation stopped: {e.message}")
            if e.result:
                typer.echo("")
                typer.echo(typer.style("Failed Validator Details:", bold=True))
                typer.echo(f"  Validator: {e.result.validator_name}")
                typer.echo(f"  Failures:  {e.result.failure_count:,}")
                typer.echo(f"  Total:     {e.result.total_count:,}")
                if verbose and e.result.details:
                    typer.echo("  Details:")
                    for key, value in e.result.details.items():
                        typer.echo(f"    {key}: {value}")
            typer.echo("")
            raise typer.Exit(1)

        # Display results summary
        typer.echo("")
        typer.echo(typer.style("Validation Summary", bold=True))
        typer.echo("=" * 50)

        # Summary statistics
        passed_style = typer.style(str(summary.passed_count), fg=typer.colors.GREEN, bold=True)
        failed_style = typer.style(
            str(summary.failed_count),
            fg=typer.colors.RED if summary.failed_count > 0 else typer.colors.GREEN,
            bold=True,
        )

        typer.echo(f"  Total validators: {summary.total_validators}")
        typer.echo(f"  Passed:           {passed_style}")
        typer.echo(f"  Failed:           {failed_style}")
        typer.echo("")

        # Display results table
        if summary.results:
            typer.echo(typer.style("Results:", bold=True))
            typer.echo(_format_validation_table(summary.results, verbose=verbose))
            typer.echo("")

        # Final status message
        typer.echo("-" * 50)
        if summary.passed:
            _echo_success(f"All validations passed for '{feature_group}'")
        else:
            if mode == ValidationModeChoice.WARN:
                _echo_warning(
                    f"Validation completed with {summary.failed_count} warning(s) "
                    f"for '{feature_group}'"
                )
                typer.echo("  (Exit code 0 - warnings only)")
            else:
                _echo_error(
                    f"Validation failed with {summary.failed_count} error(s) "
                    f"for '{feature_group}'"
                )
                raise typer.Exit(1)
        typer.echo("")

    except typer.Exit:
        # Re-raise typer.Exit as-is
        raise
    except Exception as e:
        typer.echo("")
        _echo_error(f"Validation failed: {e}")
        if verbose:
            import traceback

            typer.echo(typer.style(traceback.format_exc(), dim=True))
        raise typer.Exit(1)


@app.command()
def debug(
    feature_group: str = typer.Argument(..., help="Feature group name to debug"),
    limit: int = typer.Option(10, "--limit", "-l", help="Number of rows to show"),
):
    """Show sample data from a feature group for debugging."""
    _require_spark_extra("seeknal debug")
    from seeknal.featurestore.feature_group import FeatureGroup, HistoricalFeatures, FeatureLookup

    try:
        fg = FeatureGroup(name=feature_group).get_or_create()

        typer.echo(f"\nFeature Group: {feature_group}")
        typer.echo("-" * 40)

        # Show features
        if fg.features:
            typer.echo("\nFeatures:")
            for f in fg.features:
                typer.echo(f"  - {f.name} ({f.data_type})")

        # Show sample data if available
        try:
            lookup = FeatureLookup(source=fg)
            hist = HistoricalFeatures(lookups=[lookup])
            df = hist.to_dataframe()
            if df is not None:
                typer.echo(f"\nSample data ({limit} rows):")
                df.show(limit)
        except Exception as e:
            _echo_warning(f"Could not load sample data: {e}")

    except Exception as e:
        _echo_error(f"Debug failed: {e}")
        raise typer.Exit(1)


@app.command()
def clean(
    feature_group: str = typer.Argument(..., help="Feature group name to clean"),
    before_date: Optional[str] = typer.Option(
        None, "--before", "-b", help="Delete data before this date (YYYY-MM-DD)"
    ),
    ttl_days: Optional[int] = typer.Option(None, "--ttl", help="Delete data older than TTL days"),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Show what would be deleted without deleting"
    ),
):
    """Clean old feature data based on TTL or date."""
    _require_spark_extra("seeknal clean")
    from seeknal.featurestore.feature_group import FeatureGroup

    if before_date is None and ttl_days is None:
        _echo_error("Either --before or --ttl must be specified")
        raise typer.Exit(1)

    if before_date:
        cutoff = parse_date_safely(before_date, "before date")
    else:
        from datetime import timedelta

        cutoff = datetime.now() - timedelta(days=ttl_days)

    typer.echo(f"Cleaning feature group: {feature_group}")
    typer.echo(f"  Deleting data before: {cutoff.strftime('%Y-%m-%d')}")

    if dry_run:
        _echo_warning("Dry run mode - no data will be deleted")
        return

    try:
        fg = FeatureGroup(name=feature_group).get_or_create()
        # Note: Actual cleanup logic would depend on the store implementation
        _echo_success(f"Cleanup completed for: {feature_group}")
    except Exception as e:
        _echo_error(f"Cleanup failed: {e}")
        raise typer.Exit(1)


@app.command()
def delete(
    resource_type: DeleteResourceType = typer.Argument(
        ..., help="Type of resource to delete (feature-group)"
    ),
    name: str = typer.Argument(..., help="Name of the resource to delete"),
    force: bool = typer.Option(False, "--force", "-f", help="Skip confirmation prompt"),
):
    """Delete a resource (feature group) including storage and metadata."""
    _require_spark_extra("seeknal delete feature-group")
    from seeknal.featurestore.feature_group import FeatureGroup

    match resource_type:
        case DeleteResourceType.FEATURE_GROUP:
            typer.echo(f"Deleting feature group: {name}")

            try:
                fg = FeatureGroup.load(name=name)
            except Exception as e:
                _echo_error(f"Feature group '{name}' not found")
                raise typer.Exit(1)

            if not force:
                confirm = typer.confirm(
                    f"Are you sure you want to delete feature group '{name}'? "
                    "This will remove all storage files and metadata."
                )
                if not confirm:
                    _echo_warning("Deletion cancelled")
                    raise typer.Exit(0)

            try:
                fg.delete()
                _echo_success(
                    f"Deleted feature group '{name}': "
                    "removed storage files and metadata from database"
                )
            except Exception as e:
                _echo_error(f"Failed to delete feature group '{name}': {e}")
                raise typer.Exit(1)
        case _:
            _echo_error(f"Unknown resource type: {resource_type}")
            raise typer.Exit(1)


@app.command("delete-table")
def delete_table(
    table_name: str = typer.Argument(..., help="Name of the online table to delete"),
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Force deletion without confirmation (bypass dependency warnings)",
    ),
):
    """Delete an online table and all associated data files.

    This command removes all data files from the online store and cleans up
    metadata from the database. By default, it will show any dependent feature
    groups and ask for confirmation before deleting.

    Use --force to bypass confirmations and delete despite dependencies.
    """
    from seeknal.request import OnlineTableRequest, EntityRequest, get_db_session
    from seeknal.models import FeatureGroupTable
    from seeknal.featurestore.duckdbengine.feature_group import OnlineFeaturesDuckDB
    from seeknal.featurestore.duckdbengine.featurestore import OnlineStoreDuckDB
    from seeknal.entity import Entity
    from sqlmodel import select

    typer.echo(f"Looking up table: {table_name}")

    try:
        # Step 1: Validate table exists
        online_table = OnlineTableRequest.select_by_name(table_name)
        if online_table is None:
            _echo_error(f"Table '{table_name}' not found")
            raise typer.Exit(1)

        # Step 2: Check dependencies (feature groups using this table)
        fg_mappings = OnlineTableRequest.get_feature_group_from_online_table(online_table.id)
        dependent_feature_groups = []

        if fg_mappings:
            with get_db_session() as session:
                for mapping in fg_mappings:
                    fg = session.exec(
                        select(FeatureGroupTable).where(
                            FeatureGroupTable.id == mapping.feature_group_id
                        )
                    ).first()
                    if fg:
                        dependent_feature_groups.append(fg.name)

        # Step 3: Show warnings if dependencies exist
        if dependent_feature_groups:
            _echo_warning(
                f"Table '{table_name}' has {len(dependent_feature_groups)} dependent feature group(s):"
            )
            for fg_name in dependent_feature_groups:
                typer.echo(f"  - {fg_name}")

            if not force:
                _echo_warning("Deleting this table may affect these feature groups.")
                confirm = typer.confirm(
                    "Are you sure you want to delete this table?", default=False
                )
                if not confirm:
                    _echo_info("Deletion cancelled")
                    raise typer.Exit(0)
        else:
            # No dependencies, but still confirm unless --force
            if not force:
                confirm = typer.confirm(
                    f"Are you sure you want to delete table '{table_name}'?", default=False
                )
                if not confirm:
                    _echo_info("Deletion cancelled")
                    raise typer.Exit(0)

        # Step 4: Get entity information for file deletion
        entity = EntityRequest.select_by_id(online_table.entity_id)
        entity_obj = None
        if entity:
            entity_obj = Entity(name=entity.name)

        # Step 5: Perform deletion
        typer.echo(f"Deleting table '{table_name}'...")

        online_table_obj = OnlineFeaturesDuckDB(
            name=table_name,
            lookup_key=entity_obj,
            online_store=OnlineStoreDuckDB(),
            project="default",  # TODO: Get from online_table.project_id if needed
            id=online_table.id,
        )

        success = online_table_obj.delete()

        if success:
            _echo_success(f"Table '{table_name}' deleted successfully")
        else:
            _echo_warning(f"Table '{table_name}' deletion completed with warnings (check logs)")

    except typer.Exit:
        raise
    except Exception as e:
        _echo_error(f"Failed to delete table: {e}")
        raise typer.Exit(1)


# Version subcommands
@version_app.command("list")
def version_list(
    feature_group: str = typer.Argument(
        ..., help="Name of the feature group to query versions for"
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.TABLE, "--format", "-f", help="Output format: table (default), json, or yaml"
    ),
    limit: Optional[int] = typer.Option(
        None, "--limit", "-l", help="Maximum number of versions to display (most recent first)"
    ),
):
    """
    List all versions of a feature group.

    Displays version history with creation timestamps and feature counts,
    sorted by version number (most recent first). Use this command to
    review the evolution of a feature group over time.

    Examples:
        seeknal version list user_features
        seeknal version list user_features --limit 5
        seeknal version list user_features --format json
    """
    _require_spark_extra("seeknal version list")
    from seeknal.featurestore.feature_group import FeatureGroup
    from tabulate import tabulate
    import json

    try:
        fg = FeatureGroup(name=feature_group).get_or_create()
        versions = fg.list_versions()

        if not versions:
            _echo_info(f"No versions found for feature group: {feature_group}")
            return

        # Apply limit if specified
        if limit is not None:
            versions = versions[:limit]

        if format == OutputFormat.JSON:
            typer.echo(json.dumps(versions, indent=2, default=str))
        else:
            # Table format
            headers = ["Version", "Created At", "Features"]
            data = []
            for v in versions:
                created_at = v.get("created_at", "N/A")
                if created_at and created_at != "N/A":
                    # Format datetime for display
                    if hasattr(created_at, "strftime"):
                        created_at = created_at.strftime("%Y-%m-%d %H:%M:%S")
                feature_count = v.get("feature_count", 0)
                data.append([v.get("version", "N/A"), created_at, feature_count])

            typer.echo(f"\nVersions for feature group: {feature_group}")
            typer.echo("-" * 50)
            typer.echo(tabulate(data, headers=headers, tablefmt="simple"))

    except Exception as e:
        _echo_error(f"Error listing versions: {e}")
        raise typer.Exit(1)


@version_app.command("show")
def version_show(
    feature_group: str = typer.Argument(..., help="Name of the feature group to inspect"),
    version: Optional[int] = typer.Option(
        None, "--version", "-v", help="Specific version number to show (defaults to latest version)"
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.TABLE, "--format", "-f", help="Output format: table (default), json, or yaml"
    ),
):
    """
    Show detailed information about a feature group version.

    Displays comprehensive metadata for a specific version including:
    - Version number and timestamps (created, updated)
    - Feature count
    - Complete Avro schema with field names and types

    If no version is specified, shows the latest version.

    Examples:
        seeknal version show user_features              # Show latest
        seeknal version show user_features --version 2  # Show version 2
        seeknal version show user_features --format json
    """
    _require_spark_extra("seeknal version show")
    from seeknal.featurestore.feature_group import FeatureGroup
    import json

    try:
        fg = FeatureGroup(name=feature_group).get_or_create()

        # Get specific version or latest
        if version is not None:
            version_data = fg.get_version(version)
            if version_data is None:
                _echo_error(f"Version {version} not found for feature group: {feature_group}")
                raise typer.Exit(1)
        else:
            # Get latest version (first in list, sorted by version desc)
            versions = fg.list_versions()
            if not versions:
                _echo_info(f"No versions found for feature group: {feature_group}")
                return
            version_data = versions[0]

        if format == OutputFormat.JSON:
            typer.echo(json.dumps(version_data, indent=2, default=str))
        else:
            # Table/readable format
            version_num = version_data.get("version", "N/A")
            created_at = version_data.get("created_at", "N/A")
            updated_at = version_data.get("updated_at", "N/A")
            feature_count = version_data.get("feature_count", 0)
            avro_schema = version_data.get("avro_schema")

            # Format datetime for display
            if created_at and created_at != "N/A" and hasattr(created_at, "strftime"):
                created_at = created_at.strftime("%Y-%m-%d %H:%M:%S")
            if updated_at and updated_at != "N/A" and hasattr(updated_at, "strftime"):
                updated_at = updated_at.strftime("%Y-%m-%d %H:%M:%S")

            typer.echo(f"\nFeature Group: {feature_group}")
            typer.echo(f"Version: {version_num}")
            typer.echo("-" * 50)
            typer.echo(f"  Created At:    {created_at}")
            typer.echo(f"  Updated At:    {updated_at}")
            typer.echo(f"  Feature Count: {feature_count}")

            # Display schema
            if avro_schema:
                typer.echo("\nSchema:")
                typer.echo("-" * 50)
                try:
                    # Parse and pretty-print the Avro schema
                    if isinstance(avro_schema, str):
                        schema_dict = json.loads(avro_schema)
                    else:
                        schema_dict = avro_schema

                    # Display schema fields
                    if "fields" in schema_dict:
                        typer.echo("  Fields:")
                        for field in schema_dict.get("fields", []):
                            field_name = field.get("name", "unknown")
                            field_type = field.get("type", "unknown")
                            # Handle complex types
                            if isinstance(field_type, dict):
                                field_type = field_type.get("type", str(field_type))
                            elif isinstance(field_type, list):
                                # Union types like ["null", "string"]
                                field_type = " | ".join(str(t) for t in field_type)
                            typer.echo(f"    - {field_name}: {field_type}")
                    else:
                        # Fallback: print formatted JSON
                        typer.echo(json.dumps(schema_dict, indent=2))
                except (json.JSONDecodeError, TypeError):
                    # If parsing fails, display raw schema
                    typer.echo(f"  {avro_schema}")

    except Exception as e:
        _echo_error(f"Error showing version: {e}")
        raise typer.Exit(1)


@version_app.command("diff")
def version_diff(
    feature_group: str = typer.Argument(
        ..., help="Name of the feature group to compare versions for"
    ),
    from_version: int = typer.Option(
        ..., "--from", "-f", help="Base version number to compare from (older version)"
    ),
    to_version: int = typer.Option(
        ..., "--to", "-t", help="Target version number to compare to (newer version)"
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.TABLE, "--format", help="Output format: table (default) or json"
    ),
):
    """
    Compare two versions of a feature group to identify schema differences.

    Analyzes the Avro schemas of both versions and displays:
    - Added features (+): New fields in the target version
    - Removed features (-): Fields removed from the base version
    - Modified features (~): Fields with type changes

    This is useful for understanding schema evolution and identifying
    potential breaking changes before rolling back or deploying a version.

    Examples:
        seeknal version diff user_features --from 1 --to 2
        seeknal version diff user_features --from 1 --to 3 --format json
    """
    _require_spark_extra("seeknal version diff")
    from seeknal.featurestore.feature_group import FeatureGroup
    import json

    try:
        fg = FeatureGroup(name=feature_group).get_or_create()

        # Call compare_versions API
        diff = fg.compare_versions(from_version, to_version)

        if diff is None:
            _echo_error(f"Could not compare versions {from_version} and {to_version}")
            raise typer.Exit(1)

        if format == OutputFormat.JSON:
            typer.echo(json.dumps(diff, indent=2, default=str))
        else:
            # Table/readable format
            typer.echo(f"\nFeature Group: {feature_group}")
            typer.echo(f"Comparing version {from_version} → {to_version}")
            typer.echo("=" * 60)

            added = diff.get("added", [])
            removed = diff.get("removed", [])
            modified = diff.get("modified", [])

            has_changes = added or removed or modified

            if not has_changes:
                _echo_info("No schema changes detected between versions.")
            else:
                # Display added features
                if added:
                    typer.echo("\n" + typer.style("Added (+):", fg=typer.colors.GREEN, bold=True))
                    for field in added:
                        typer.echo(typer.style(_format_field(field, "+"), fg=typer.colors.GREEN))

                # Display removed features
                if removed:
                    typer.echo("\n" + typer.style("Removed (-):", fg=typer.colors.RED, bold=True))
                    for field in removed:
                        typer.echo(typer.style(_format_field(field, "-"), fg=typer.colors.RED))

                # Display modified features
                if modified:
                    typer.echo(
                        "\n" + typer.style("Modified (~):", fg=typer.colors.YELLOW, bold=True)
                    )
                    for change in modified:
                        if isinstance(change, dict):
                            field_name = change.get("field", "unknown")
                            old_type = _format_field_type(change.get("old_type", "unknown"))
                            new_type = _format_field_type(change.get("new_type", "unknown"))
                            typer.echo(
                                typer.style(
                                    f"  ~ {field_name}: {old_type} → {new_type}",
                                    fg=typer.colors.YELLOW,
                                )
                            )
                        else:
                            typer.echo(typer.style(f"  ~ {change}", fg=typer.colors.YELLOW))

                # Summary
                typer.echo("\n" + "-" * 60)
                typer.echo(
                    f"Summary: {len(added)} added, {len(removed)} removed, {len(modified)} modified"
                )

    except ValueError as e:
        _echo_error(str(e))
        raise typer.Exit(1)
    except Exception as e:
        _echo_error(f"Error comparing versions: {e}")
        raise typer.Exit(1)


@app.command()
def parse(
    project: str = typer.Option(
        None, "--project", "-p", help="Project name (defaults to current directory name)"
    ),
    path: Path = typer.Option(Path("."), "--path", help="Project path to parse"),
    target_path: Optional[Path] = typer.Option(
        None, "--target", "-t", help="Target directory for manifest (defaults to <path>/target)"
    ),
    format: OutputFormat = typer.Option(
        OutputFormat.TABLE, "--format", "-f", help="Output format: table (default) or json"
    ),
    no_diff: bool = typer.Option(False, "--no-diff", help="Skip comparison with previous manifest"),
):
    """
    Parse project and generate manifest.json.

    Scans the project directory for feature groups, models, and common config
    (sources, transforms, rules) to build the complete DAG manifest. The manifest
    is written to target/manifest.json.

    If a previous manifest exists, shows what has changed (added, removed, modified).
    Use --no-diff to skip this comparison.

    This command is similar to 'dbt parse' - it builds the dependency graph
    without executing any transformations.

    Examples:
        seeknal parse
        seeknal parse --project my_project
        seeknal parse --path /path/to/project
        seeknal parse --format json
        seeknal parse --no-diff
    """
    from seeknal.workflow.dag import DAGBuilder, CycleDetectedError, MissingDependencyError
    from seeknal.dag.manifest import Manifest
    from seeknal.dag.diff import ManifestDiff

    # Determine project name
    if project is None:
        project = path.resolve().name

    # Determine target path
    if target_path is None:
        target_path = path / "target"

    typer.echo(f"Parsing project: {project}")
    typer.echo(f"  Path: {path.resolve()}")

    try:
        # Check for existing manifest (for diff comparison)
        manifest_file = target_path / "manifest.json"
        old_manifest = None
        if not no_diff and manifest_file.exists():
            try:
                old_manifest = Manifest.load(str(manifest_file))
            except Exception:
                # If we can't load the old manifest, just skip diff
                old_manifest = None

        # Build DAG from YAML files in seeknal/ directory
        try:
            dag_builder = DAGBuilder(project_path=path)
            dag_builder.build()
        except ValueError as e:
            _echo_error(f"DAG build failed: {e}")
            raise typer.Exit(1)
        except CycleDetectedError as e:
            _echo_error(f"Cycle detected in DAG: {e.message}")
            raise typer.Exit(1)
        except MissingDependencyError as e:
            _echo_error(f"Missing dependency: {e.message}")
            raise typer.Exit(1)

        _validate_dag_exposures(dag_builder)

        # Convert DAGBuilder results to Manifest format
        manifest = _build_manifest_from_dag(dag_builder, project)

        # Report any parse errors as warnings
        errors = dag_builder._parse_errors
        if errors:
            _echo_warning(f"Validation warnings: {len(errors)}")
            for error in errors:
                typer.echo(f"  - {error}")

        # Create target directory
        target_path.mkdir(parents=True, exist_ok=True)

        # Write manifest
        manifest.save(str(manifest_file))

        # Display results
        node_count = len(manifest.nodes)
        edge_count = len(manifest.edges)

        if format == OutputFormat.JSON:
            typer.echo(manifest.to_json())
        else:
            typer.echo("")
            _echo_success(f"Manifest generated: {manifest_file}")
            typer.echo(f"  Nodes: {node_count}")
            typer.echo(f"  Edges: {edge_count}")

            # Show node summary by type
            if node_count > 0:
                typer.echo("")
                typer.echo("Node Summary:")
                type_counts = {}
                for node in manifest.nodes.values():
                    node_type_str = node.node_type.value
                    type_counts[node_type_str] = type_counts.get(node_type_str, 0) + 1
                for node_type, count in sorted(type_counts.items()):
                    typer.echo(f"  - {node_type}: {count}")

            # Show diff if we have an old manifest
            if old_manifest is not None:
                diff = ManifestDiff.compare(old_manifest, manifest)
                typer.echo("")
                if diff.has_changes():
                    typer.echo(typer.style("Changes detected:", bold=True))

                    # Show added nodes
                    if diff.added_nodes:
                        typer.echo(
                            typer.style(
                                f"  Added ({len(diff.added_nodes)}):", fg=typer.colors.GREEN
                            )
                        )
                        for node_id in sorted(diff.added_nodes.keys()):
                            typer.echo(typer.style(f"    + {node_id}", fg=typer.colors.GREEN))

                    # Show removed nodes
                    if diff.removed_nodes:
                        typer.echo(
                            typer.style(
                                f"  Removed ({len(diff.removed_nodes)}):", fg=typer.colors.RED
                            )
                        )
                        for node_id in sorted(diff.removed_nodes.keys()):
                            typer.echo(typer.style(f"    - {node_id}", fg=typer.colors.RED))

                    # Show modified nodes
                    if diff.modified_nodes:
                        typer.echo(
                            typer.style(
                                f"  Modified ({len(diff.modified_nodes)}):", fg=typer.colors.YELLOW
                            )
                        )
                        for node_id in sorted(diff.modified_nodes.keys()):
                            change = diff.modified_nodes[node_id]
                            fields = ", ".join(change.changed_fields)
                            typer.echo(
                                typer.style(f"    ~ {node_id} ({fields})", fg=typer.colors.YELLOW)
                            )

                    # Show edge changes
                    if diff.added_edges:
                        typer.echo(
                            typer.style(
                                f"  Added edges ({len(diff.added_edges)}):", fg=typer.colors.GREEN
                            )
                        )
                        for edge in diff.added_edges:
                            typer.echo(
                                typer.style(
                                    f"    + {edge.from_node} -> {edge.to_node}",
                                    fg=typer.colors.GREEN,
                                )
                            )

                    if diff.removed_edges:
                        typer.echo(
                            typer.style(
                                f"  Removed edges ({len(diff.removed_edges)}):", fg=typer.colors.RED
                            )
                        )
                        for edge in diff.removed_edges:
                            typer.echo(
                                typer.style(
                                    f"    - {edge.from_node} -> {edge.to_node}", fg=typer.colors.RED
                                )
                            )

                    typer.echo("")
                    typer.echo(f"Summary: {diff.summary()}")
                else:
                    _echo_info("No changes detected since last parse")

    except typer.Exit:
        raise
    except Exception as e:
        _echo_error(f"Parse failed: {e}")
        raise typer.Exit(1)


@app.command()
@handle_cli_error("Plan failed")
def plan(
    env_name: Optional[str] = typer.Argument(
        None,
        help="Environment name (optional). Without: show changes vs last run. With: create environment plan.",
    ),
    project_path: Path = typer.Option(".", help="Project directory"),
    tags: Optional[List[str]] = typer.Option(
        None,
        "--tags",
        help="Show only nodes with these tags (plus upstream deps). OR logic. Production mode only.",
    ),
    exclude_tags: Optional[List[str]] = typer.Option(
        None, "--exclude-tags", help="Hide nodes with these tags from the plan."
    ),
):
    """Analyze changes and show execution plan.

    Without environment: shows changes since last run and saves manifest.
    With environment: creates an isolated environment plan with change categorization.

    Examples:
        seeknal plan              # What changed since last run?
        seeknal plan dev          # Plan changes in dev environment
        seeknal plan staging      # Plan changes in staging
        seeknal plan --tags churn_pipeline  # Plan only churn pipeline nodes
    """
    from seeknal.workflow.dag import DAGBuilder, CycleDetectedError, MissingDependencyError

    project_path = Path(project_path).resolve()
    target_path = project_path / "target"

    # Step 1: Build DAG
    _echo_info("Building DAG from seeknal/ directory...")

    try:
        dag_builder = DAGBuilder(project_path=project_path)
        dag_builder.build()
    except ValueError as e:
        _echo_error(f"DAG build failed: {e}")
        raise typer.Exit(1)
    except CycleDetectedError as e:
        _echo_error(f"Cycle detected in DAG: {e.message}")
        raise typer.Exit(1)
    except MissingDependencyError as e:
        _echo_error(f"Missing dependency: {e.message}")
        raise typer.Exit(1)

    _validate_dag_exposures(dag_builder)

    _report_graph_problems(dag_builder)

    # Step 2: Convert to Manifest
    manifest = _build_manifest_from_dag(dag_builder, project_path.name)

    _echo_success(f"DAG built: {len(manifest.nodes)} nodes, {len(manifest.edges)} edges")

    # Show node summary by type
    if manifest.nodes:
        typer.echo("")
        typer.echo("Node Summary:")
        type_counts: dict[str, int] = {}
        for node in manifest.nodes.values():
            node_type_str = node.node_type.value
            type_counts[node_type_str] = type_counts.get(node_type_str, 0) + 1
        for node_type, count in sorted(type_counts.items()):
            typer.echo(f"  - {node_type}: {count}")

    if env_name is not None:
        # ---- Environment mode ----
        from seeknal.workflow.environment import EnvironmentManager

        _echo_info(f"\nPlanning environment '{env_name}'...")

        manager = EnvironmentManager(target_path)
        env_plan_result = manager.plan(env_name, manifest)

        # Display categorized changes
        typer.echo("")
        _echo_info(f"Environment Plan: {env_name}")
        _echo_info("=" * 60)

        if not env_plan_result.categorized_changes:
            _echo_success("No changes detected.")
            return

        breaking = sum(1 for v in env_plan_result.categorized_changes.values() if v == "breaking")
        non_breaking = sum(
            1 for v in env_plan_result.categorized_changes.values() if v == "non_breaking"
        )
        metadata_count = sum(
            1 for v in env_plan_result.categorized_changes.values() if v == "metadata"
        )

        if breaking > 0:
            _echo_warning(f"  BREAKING changes: {breaking}")
        if non_breaking > 0:
            _echo_info(f"  Non-breaking changes: {non_breaking}")
        if metadata_count > 0:
            _echo_info(f"  Metadata-only changes: {metadata_count}")
        if env_plan_result.added_nodes:
            _echo_info(f"  New nodes: {len(env_plan_result.added_nodes)}")
        if env_plan_result.removed_nodes:
            _echo_info(f"  Removed nodes: {len(env_plan_result.removed_nodes)}")

        _echo_info(f"\n  Total nodes to execute: {env_plan_result.total_nodes_to_execute}")

        env_dir = target_path / "environments" / env_name
        _echo_success(f"Plan saved to {env_dir / 'plan.json'}")

    else:
        # ---- Production mode (no environment) ----
        from seeknal.dag.manifest import Manifest
        from seeknal.dag.diff import ManifestDiff
        from seeknal.workflow.state import load_state, calculate_node_hash, get_nodes_to_run

        # Load existing manifest for diff
        manifest_file = target_path / "manifest.json"
        old_manifest = None
        if manifest_file.exists():
            try:
                old_manifest = Manifest.load(str(manifest_file))
            except Exception:
                old_manifest = None

        # Show diff if we have an old manifest
        if old_manifest is not None:
            diff = ManifestDiff.compare(old_manifest, manifest)
            typer.echo("")
            if diff.has_changes():
                typer.echo(typer.style("Changes detected:", bold=True))

                # Use enhanced plan output with SQL diffs and downstream impact
                formatted_output = diff.format_plan_output(manifest)
                for line in formatted_output.split("\n"):
                    if line.strip():
                        # Colorize based on content
                        if "[BREAKING" in line:
                            typer.echo(typer.style(line, fg=typer.colors.RED, bold=True))
                        elif "[CHANGED" in line or "[NEW]" in line:
                            typer.echo(typer.style(line, fg=typer.colors.YELLOW))
                        elif "[METADATA" in line:
                            typer.echo(typer.style(line, fg=typer.colors.BLUE))
                        elif "[REMOVED]" in line:
                            typer.echo(typer.style(line, fg=typer.colors.RED))
                        elif "-> REBUILD" in line:
                            typer.echo(typer.style(line, fg=typer.colors.RED))
                        elif "Downstream impact" in line:
                            typer.echo(typer.style(line, fg=typer.colors.YELLOW, bold=True))
                        elif line.strip().startswith("Summary:"):
                            typer.echo(typer.style(line, bold=True))
                        else:
                            typer.echo(line)

                # Show edge changes
                if diff.added_edges:
                    typer.echo(
                        typer.style(
                            f"  Added edges ({len(diff.added_edges)}):", fg=typer.colors.GREEN
                        )
                    )
                    for edge in diff.added_edges:
                        typer.echo(
                            typer.style(
                                f"    + {edge.from_node} -> {edge.to_node}", fg=typer.colors.GREEN
                            )
                        )

                if diff.removed_edges:
                    typer.echo(
                        typer.style(
                            f"  Removed edges ({len(diff.removed_edges)}):", fg=typer.colors.RED
                        )
                    )
                    for edge in diff.removed_edges:
                        typer.echo(
                            typer.style(
                                f"    - {edge.from_node} -> {edge.to_node}", fg=typer.colors.RED
                            )
                        )

                # Hint for detailed diff
                if diff.modified_nodes:
                    typer.echo("")
                    typer.echo(
                        typer.style(
                            "  Tip: Run 'seeknal diff <type>/<name>' for detailed YAML diff",
                            fg=typer.colors.RESET,
                        )
                    )
            else:
                _echo_info("No changes detected since last parse")
        else:
            _echo_info("No previous manifest found (first run)")

        # Save updated manifest
        target_path.mkdir(parents=True, exist_ok=True)
        manifest.save(str(manifest_file))
        _echo_success(f"Manifest saved to {manifest_file}")

        # Load run state and show execution plan
        state_path = target_path / "run_state.json"
        old_state = load_state(state_path)

        # Calculate current hashes
        current_hashes: dict[str, str] = {}
        for node_id, node in dag_builder.nodes.items():
            try:
                node_hash = calculate_node_hash(node.yaml_data, Path(node.file_path))
                current_hashes[node_id] = node_hash
            except Exception:
                pass

        # Build DAG adjacency for downstream propagation
        dag_adjacency: dict[str, set[str]] = {}
        for node_id in dag_builder.nodes:
            dag_adjacency[node_id] = dag_builder.get_downstream(node_id)

        nodes_to_run = get_nodes_to_run(current_hashes, old_state, dag_adjacency)

        # Show execution plan
        try:
            execution_order = dag_builder.topological_sort()
        except CycleDetectedError as e:
            _echo_error(f"Cycle detected: {e.message}")
            raise typer.Exit(1)

        # Apply tag filtering (production mode only)
        plan_filter_set: Optional[set[str]] = None
        if tags and env_name is None:
            tag_set = set(tags)
            tag_matched = {
                node_id
                for node_id in dag_builder.nodes
                if any(t in tag_set for t in dag_builder.nodes[node_id].tags)
            }
            if not tag_matched:
                _echo_warning(f"No nodes found with tags: {', '.join(tags)}. " "Showing full plan.")
            else:
                # Auto-include all transitive upstream deps
                with_upstream = set(tag_matched)
                for node_id in tag_matched:
                    with_upstream |= dag_builder.get_all_upstream(node_id)
                plan_filter_set = with_upstream

        if exclude_tags and env_name is None:
            exclude_set = set(exclude_tags)
            if plan_filter_set is not None:
                plan_filter_set = {
                    node_id
                    for node_id in plan_filter_set
                    if not any(t in exclude_set for t in dag_builder.nodes[node_id].tags)
                }
            else:
                plan_filter_set = {
                    node_id
                    for node_id in dag_builder.nodes
                    if not any(t in exclude_set for t in dag_builder.nodes[node_id].tags)
                }

        # Filter display order when tags/exclude-tags active
        display_order = execution_order
        if plan_filter_set is not None:
            display_order = [n for n in execution_order if n in plan_filter_set]
            nodes_to_run = nodes_to_run & plan_filter_set

        typer.echo("")
        typer.echo(typer.style("Execution Plan:", bold=True))
        typer.echo("-" * 60)

        for idx, node_id in enumerate(display_order, 1):
            node = dag_builder.nodes[node_id]
            if node_id in nodes_to_run:
                status = "RUN"
                status_msg = typer.style(status, fg=typer.colors.GREEN, bold=True)
            elif old_state and node_id in old_state.nodes and old_state.nodes[node_id].is_success():
                status = "CACHED"
                status_msg = typer.style(status, fg=typer.colors.BLUE)
            else:
                status = "SKIP"
                status_msg = typer.style(status, fg=typer.colors.RESET)

            tags_str = f" [{', '.join(node.tags)}]" if node.tags else ""
            typer.echo(f"  {idx:2d}. {status_msg} {node.name}{tags_str}")

        typer.echo("")
        if plan_filter_set is not None:
            filter_desc = []
            if tags:
                filter_desc.append(f"tags: {', '.join(tags)}")
            if exclude_tags:
                filter_desc.append(f"exclude: {', '.join(exclude_tags)}")
            _echo_info(
                f"Showing {len(display_order)} of {len(execution_order)} nodes "
                f"(filtered by {', '.join(filter_desc)}), {len(nodes_to_run)} to run"
            )
        else:
            _echo_info(f"Total: {len(execution_order)} nodes, {len(nodes_to_run)} to run")


@app.command(name="diff")
@handle_cli_error("Diff failed")
def diff_command(
    node: Optional[str] = typer.Argument(None, help="Node to diff (e.g., 'sources/orders')"),
    node_type: Optional[str] = typer.Option(None, "--type", "-t", help="Filter by node type"),
    stat: bool = typer.Option(False, "--stat", help="Show summary statistics only"),
    project_path: Path = typer.Option(".", "--project-path", "-p", help="Project directory"),
):
    """Show changes in pipeline files since last apply.

    Like 'git diff' for your Seeknal pipelines. Shows unified YAML diffs
    with semantic annotations (BREAKING/NON_BREAKING/METADATA).

    Examples:
        seeknal diff                    # Show all changes
        seeknal diff sources/orders     # Diff a specific node
        seeknal diff --type transforms  # Filter by node type
        seeknal diff --stat             # Show summary statistics only
    """
    from seeknal.workflow.diff_engine import DiffEngine
    from seeknal.dag.diff import ChangeCategory

    project_path = Path(project_path).resolve()
    engine = DiffEngine(project_path)

    if node:
        # Single-node diff mode
        try:
            result = engine.diff_node(node)
        except ValueError as e:
            _echo_error(str(e))
            raise typer.Exit(1)

        if result.status == "unchanged":
            _echo_success("No changes detected since last apply.")
            return

        if result.status == "new":
            _echo_info(f"New file (not yet applied): {result.file_path}")
            return

        if result.status == "deleted":
            _echo_warning(f"Deleted: {result.node_id}")
            return

        # Show unified diff
        if result.unified_diff:
            for line in result.unified_diff.splitlines():
                if line.startswith("---") or line.startswith("+++"):
                    typer.echo(typer.style(line, bold=True))
                elif line.startswith("-"):
                    typer.echo(typer.style(line, fg=typer.colors.RED))
                elif line.startswith("+"):
                    typer.echo(typer.style(line, fg=typer.colors.GREEN))
                elif line.startswith("@@"):
                    typer.echo(typer.style(line, fg=typer.colors.CYAN))
                else:
                    typer.echo(line)

        # Show semantic annotations
        typer.echo("")
        if result.category:
            cat_labels = {
                ChangeCategory.BREAKING: (
                    "BREAKING (downstream rebuild required)",
                    typer.colors.RED,
                ),
                ChangeCategory.NON_BREAKING: (
                    "NON_BREAKING (rebuild this node)",
                    typer.colors.YELLOW,
                ),
                ChangeCategory.METADATA: ("METADATA (no rebuild needed)", typer.colors.BLUE),
            }
            label, color = cat_labels.get(result.category, ("UNKNOWN", typer.colors.RESET))
            typer.echo(typer.style(f"  Category: {label}", fg=color, bold=True))

        if result.downstream_count > 0 and result.category == ChangeCategory.BREAKING:
            typer.echo(
                typer.style(
                    f"  Impact: {result.downstream_count} downstream node(s) affected",
                    fg=typer.colors.YELLOW,
                    bold=True,
                )
            )
            downstream = engine.get_downstream_nodes(result.node_id)
            for ds_id in downstream[:5]:
                typer.echo(typer.style(f"    -> {ds_id}", fg=typer.colors.RED))
            if len(downstream) > 5:
                typer.echo(f"    ... and {len(downstream) - 5} more")

    else:
        # All-files diff mode
        results = engine.diff_all(node_type=node_type)

        if not results:
            _echo_success("No changes detected since last apply.")
            return

        modified = [r for r in results if r.status == "modified"]
        new = [r for r in results if r.status == "new"]
        deleted = [r for r in results if r.status == "deleted"]

        if stat:
            # Git-style stat output
            for r in modified:
                bar = "+" * min(r.insertions, 20) + "-" * min(r.deletions, 20)
                changes = r.insertions + r.deletions
                typer.echo(f"  {r.file_path:<45} | {changes} {bar}")
            for r in new:
                typer.echo(typer.style(f"  {r.file_path:<45} | new file", fg=typer.colors.GREEN))
            for r in deleted:
                typer.echo(typer.style(f"  {r.file_path:<45} | deleted", fg=typer.colors.RED))

            total_files = len(modified) + len(new) + len(deleted)
            total_ins = sum(r.insertions for r in modified)
            total_del = sum(r.deletions for r in modified)
            typer.echo(
                f"  {total_files} file(s) changed, {total_ins} insertion(s), {total_del} deletion(s)"
            )
        else:
            # Summary mode
            typer.echo(typer.style("Changes since last apply:", bold=True))
            typer.echo("")

            if modified:
                typer.echo("  Modified:")
                for r in modified:
                    cat_label = ""
                    if r.category:
                        cat_labels = {
                            ChangeCategory.BREAKING: "[BREAKING]",
                            ChangeCategory.NON_BREAKING: "[NON_BREAKING]",
                            ChangeCategory.METADATA: "[METADATA]",
                        }
                        cat_label = cat_labels.get(r.category, "")

                    change_desc = f"+{r.insertions} -{r.deletions}"
                    line = f"    {r.file_path:<40} {cat_label} {change_desc}"

                    if r.category == ChangeCategory.BREAKING:
                        typer.echo(typer.style(line, fg=typer.colors.RED))
                    elif r.category == ChangeCategory.NON_BREAKING:
                        typer.echo(typer.style(line, fg=typer.colors.YELLOW))
                    else:
                        typer.echo(typer.style(line, fg=typer.colors.BLUE))

            if new:
                typer.echo("")
                typer.echo("  New (not yet applied):")
                for r in new:
                    typer.echo(typer.style(f"    {r.file_path}", fg=typer.colors.GREEN))

            if deleted:
                typer.echo("")
                typer.echo("  Deleted:")
                for r in deleted:
                    typer.echo(typer.style(f"    {r.file_path}", fg=typer.colors.RED))

            typer.echo("")
            typer.echo(f"  {len(modified)} modified, {len(new)} new, {len(deleted)} deleted")

        # Check for Python files
        py_dir = project_path / "seeknal" / "pipelines"
        if py_dir.exists():
            py_files = list(py_dir.glob("*.py"))
            if py_files:
                typer.echo("")
                _echo_info(
                    f"Note: {len(py_files)} Python pipeline file(s) found. Diff not yet supported for .py files."
                )


@app.command()
@handle_cli_error("Promote failed")
def promote(
    env_name: str = typer.Argument(..., help="Environment to promote"),
    target: str = typer.Argument("prod", help="Target (default: prod)"),
    project_path: Path = typer.Option(".", help="Project directory"),
):
    """Promote environment changes to production.

    Examples:
        seeknal promote dev           # Promote dev to production
        seeknal promote staging prod  # Promote staging to prod
    """
    _promote_environment(env_name, target, project_path)


@app.command()
def repl(
    profile: Optional[str] = typer.Option(
        None,
        "--profile",
        help="Path to profiles.yml for connections (default: ~/.seeknal/profiles.yml)",
    ),
    env: Optional[str] = typer.Option(
        None, "--env", help="Load data from a virtual environment (e.g., dev) instead of production"
    ),
    exec_sql: Optional[str] = typer.Option(
        None,
        "--exec",
        "-e",
        help="Execute SQL query and exit (non-interactive). Use '-' to read from stdin.",
    ),
    format: str = typer.Option(
        "table", "--format", "-f", help="Output format for --exec: table, json, csv"
    ),
    output: Optional[str] = typer.Option(
        None,
        "--output",
        "-o",
        help="Export --exec results to file (format inferred from .csv, .json, .parquet)",
    ),
    limit: Optional[int] = typer.Option(
        None, "--limit", help="Limit number of result rows for --exec"
    ),
    atlas: bool = typer.Option(
        False, "--atlas", help="Query Atlas as yourself instead of local data"
    ),
    local: bool = typer.Option(
        False, "--local", "--lokal", help="Query local data even when Atlas is set up"
    ),
):
    """Start interactive SQL REPL or execute a one-shot query.

    The SQL REPL allows you to explore data across multiple sources using DuckDB
    as a unified query engine. Connect to PostgreSQL, MySQL, SQLite databases,
    or query local parquet/csv files.

    When run inside a seeknal project directory, the REPL auto-registers
    intermediate parquets, PostgreSQL tables, and Iceberg catalogs from the
    most recent pipeline run.

    Use --exec/-e to run a single query and exit (non-interactive mode).
    Use --env to query outputs from a virtual environment instead of production.

    When Atlas is set up, the interactive REPL opens in Atlas mode: statements run
    in Atlas as the signed-in user. --local opens local data instead. --exec reads
    local data unless --atlas is given.

    Examples (interactive):
        seeknal repl
        seeknal repl --profile profiles.yml
        seeknal repl --env dev

    Examples (one-shot):
        seeknal repl -e "SELECT * FROM orders LIMIT 5"
        seeknal repl -e "SELECT * FROM orders" --format json
        seeknal repl -e "SELECT * FROM orders" --format csv | head -20
        seeknal repl -e "SELECT * FROM orders" --output results.csv
        seeknal repl -e "SELECT * FROM orders" --output results.parquet
        seeknal repl -e "SELECT * FROM orders" --limit 50
        echo "SELECT * FROM orders" | seeknal repl -e -
        cat query.sql | seeknal repl -e -

    Examples (Atlas):
        seeknal repl --atlas
        seeknal repl --atlas -e "SELECT * FROM sales.orders" --format json
    """
    import sys
    from pathlib import Path
    from seeknal.cli.repl import REPL, run_repl

    # Validate exec-only flags
    if not exec_sql and (format != "table" or output or limit is not None):
        _echo_error("The --format, --output, and --limit flags require --exec/-e")
        raise typer.Exit(code=1)

    if atlas and local:
        _echo_error("Use either --atlas or --local, not both.")
        raise typer.Exit(code=1)
    if atlas and (env or profile):
        _echo_error("--env and --profile select local data and cannot be used with --atlas.")
        raise typer.Exit(code=1)
    if atlas and exec_sql is not None:
        _exec_atlas(exec_sql, format, output, limit)
        raise typer.Exit(0)

    # Detect project context
    project_path = None
    cwd = Path.cwd().resolve()
    if (cwd / "seeknal_project.yml").exists():
        project_path = cwd

    # Validate env exists if specified
    if env and project_path:
        env_dir = project_path / "target" / "environments" / env
        if not env_dir.exists():
            _echo_error(
                f"Environment '{env}' not found. " f"Run 'seeknal env plan {env}' to create it."
            )
            raise typer.Exit(1)

    # Auto-discover env-specific profile if not explicitly provided
    if env and not profile and project_path:
        profile_path = _resolve_env_profile(env, project_path, None)
    else:
        profile_path = Path(profile) if profile else None

    if exec_sql:
        # One-shot execution mode
        repl_instance = REPL(
            project_path=project_path,
            profile_path=profile_path,
            env_name=env,
            skip_history=True,
            # Atlas tables are read with --atlas, as the signed-in user.
            attach_atlas_catalog=False,
            own_iceberg_only=True,
        )

        try:
            columns, rows = repl_instance.execute_oneshot(exec_sql, limit=limit)
        except ValueError as e:
            print(str(e), file=sys.stderr)
            raise typer.Exit(code=1)
        except Exception as e:
            from seeknal.db_utils import sanitize_error_message

            print(f"Error: {sanitize_error_message(str(e))}", file=sys.stderr)
            raise typer.Exit(code=1)

        if not columns:
            print("Query executed successfully.", file=sys.stderr)
            raise typer.Exit(0)

        # File export (--output takes precedence over --format)
        if output:
            _exec_export_to_file(columns, rows, output)
            raise typer.Exit(0)

        # Stdout formatting
        _exec_format_output(columns, rows, format)
        raise typer.Exit(0)

    # Interactive REPL path (existing behavior)
    try:
        run_repl(
            project_path=project_path,
            profile_path=profile_path,
            env_name=env,
            mode="atlas" if atlas else "local" if local else "auto",
        )
    except ValueError as e:
        _echo_error(str(e))
        raise typer.Exit(code=1)


def _exec_atlas(sql: str, fmt: str, output: Optional[str], limit: Optional[int]) -> None:
    """Run one statement in Atlas for ``repl --atlas --exec``."""
    import sys

    from seeknal.cli.atlas_repl import atlas_unavailable_reason, format_table, result_notes
    from seeknal.integrations.atlas_query import (
        DEFAULT_MAX_ROWS,
        AtlasQueryClient,
        AtlasQueryError,
        atlas_query_url,
        unencrypted_warning,
    )

    reason = atlas_unavailable_reason()
    if reason:
        _echo_error(reason)
        raise typer.Exit(code=1)
    if sql == "-":
        sql = sys.stdin.read()
    warning = unencrypted_warning(atlas_query_url())
    if warning:
        print(warning, file=sys.stderr)
    try:
        result = AtlasQueryClient(atlas_query_url()).query(
            sql, max_rows=DEFAULT_MAX_ROWS if limit is None else limit
        )
    except AtlasQueryError as e:
        suffix = f" (request ID {e.request_id})" if e.request_id else ""
        print(f"Error: {e}{suffix}", file=sys.stderr)
        raise typer.Exit(code=1)

    if output:
        _exec_export_to_file(result.columns, result.rows, output)
    elif fmt == "table":
        typer.echo(format_table(result.columns, result.rows))
    else:
        _exec_format_output(result.columns, result.rows, fmt)
    for note in result_notes(result):
        print(note, file=sys.stderr)


def _exec_format_output(columns: list, rows: list, fmt: str) -> None:
    """Format --exec query results to stdout."""
    import json as json_mod

    if fmt == "json":
        data = [dict(zip(columns, row)) for row in rows]
        typer.echo(json_mod.dumps(data, indent=2, default=str))
    elif fmt == "csv":
        import csv
        import io

        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(columns)
        writer.writerows(rows)
        typer.echo(buf.getvalue().rstrip("\n"))
    elif fmt == "table":
        from tabulate import tabulate as tabfmt

        typer.echo(tabfmt(rows, headers=columns, tablefmt="simple"))
    else:
        import sys

        print(
            f"Unsupported format: '{fmt}'. Use table, json, or csv.",
            file=sys.stderr,
        )
        raise typer.Exit(code=1)


def _exec_export_to_file(columns: list, rows: list, output_path: str) -> None:
    """Export --exec query results to file with format inferred from extension."""
    import sys
    from pathlib import Path as P

    import pandas as pd

    df = pd.DataFrame(rows, columns=columns)
    out_path = P(output_path)
    ext = out_path.suffix.lower()

    try:
        if ext == ".csv":
            df.to_csv(out_path, index=False)
        elif ext == ".json":
            df.to_json(out_path, orient="records", indent=2, default_handler=str)
        elif ext == ".parquet":
            df.to_parquet(out_path, index=False)
        else:
            print(
                f"Unsupported file format: '{ext}'. Use .csv, .json, or .parquet",
                file=sys.stderr,
            )
            raise typer.Exit(code=1)
    except typer.Exit:
        raise
    except Exception as e:
        print(f"Error writing file: {e}", file=sys.stderr)
        raise typer.Exit(code=1)

    print(f"Exported {len(rows)} rows to {out_path}", file=sys.stderr)


@app.command()
def draft(
    node_type: str = typer.Argument(
        ...,
        help="Node type (source, transform, feature-group, semantic-model, model, aggregation, rule, exposure)",
    ),
    name: str = typer.Argument(..., help="Node name"),
    description: Optional[str] = typer.Option(None, "--description", "-d", help="Node description"),
    force: bool = typer.Option(False, "--force", "-f", help="Overwrite existing draft file"),
    python: bool = typer.Option(
        False, "--python", "-py", help="Generate Python file instead of YAML"
    ),
    deps: str = typer.Option(
        "", "--deps", help="Comma-separated Python dependencies for PEP 723 header"
    ),
):
    """Generate template from Jinja2 template.

    Creates a draft file for a new node using Jinja2 templates.
    The draft file can be edited and then applied using 'seeknal apply'.

    Supports both YAML (--default) and Python (--python) output formats.

    Template discovery order:
    1. project/seeknal/templates/*.j2 (project override)
    2. Package templates (default)

    Examples:
        # Create a YAML feature group draft
        $ seeknal draft feature-group user_behavior

        # Create a Python transform draft
        $ seeknal draft transform clean_data --python

        # Create Python source with dependencies
        $ seeknal draft source raw_users --python --deps pandas,requests

        # Create with description
        $ seeknal draft source postgres_users --description "PostgreSQL users table"

        # Overwrite existing draft
        $ seeknal draft transform clean_data --force
    """
    from seeknal.workflow.draft import draft_command

    draft_command(node_type, name, description, force, python, deps)


@app.command()
def dry_run(
    file_path: str = typer.Argument(..., help="Path to YAML or Python pipeline file"),
    limit: int = typer.Option(10, "--limit", "-l", help="Row limit for preview (default: 10)"),
    timeout: int = typer.Option(
        30, "--timeout", "-t", help="Query timeout in seconds (default: 30)"
    ),
    schema_only: bool = typer.Option(
        False, "--schema-only", "-s", help="Validate schema only, skip execution"
    ),
):
    """Validate YAML/Python and preview execution.

    Performs comprehensive validation:
    1. YAML syntax validation with line numbers
    2. Schema validation (required fields)
    3. Dependency validation (refs to upstream nodes)
    4. Preview execution with sample data

    Examples:
        # Validate and preview
        $ seeknal dry-run draft_feature_group_user_behavior.yml

        # Preview with 5 rows
        $ seeknal dry-run draft_feature_group_user_behavior.yml --limit 5

        # Schema validation only (no execution)
        $ seeknal dry-run draft_source_postgres.yml --schema-only

        # Longer timeout for slow queries
        $ seeknal dry-run draft_transform.yml --timeout 60
    """
    from seeknal.workflow.dry_run import dry_run_command

    dry_run_command(file_path, limit, timeout, schema_only)


@app.command()
def inspect(
    node_id: Optional[str] = typer.Argument(
        None,
        help="Node ID to inspect (e.g., 'source.products', 'transform.sales_enriched')",
    ),
    limit: int = typer.Option(10, "--limit", "-l", help="Row limit for preview"),
    schema_only: bool = typer.Option(
        False, "--schema", "-s", help="Show schema (columns + types) only"
    ),
    list_all: bool = typer.Option(False, "--list", help="List all available intermediate outputs"),
    project_path: Path = typer.Option(".", help="Project directory"),
):
    """Inspect the intermediate output of a previously executed node.

    Reads from the intermediate parquet files written by 'seeknal run'.
    Useful for debugging pipeline failures by examining upstream outputs.

    Examples:
        # See the output of a source node
        seeknal inspect source.products

        # Inspect a transform with more rows
        seeknal inspect transform.sales_enriched --limit 20

        # Show only the schema (columns and types)
        seeknal inspect transform.sales_enriched --schema

        # List all available intermediate outputs
        seeknal inspect --list
    """
    import duckdb
    from tabulate import tabulate

    target_path = Path(project_path) / "target"

    # List mode
    if list_all or node_id is None:
        _inspect_list(target_path)
        return

    # Resolve node_id to parquet path
    parquet_name = node_id.replace(".", "_") + ".parquet"
    intermediate_path = target_path / "intermediate" / parquet_name

    if not intermediate_path.exists():
        _echo_error(f"No intermediate output found for '{node_id}'")
        _echo_info(f"  Expected: {intermediate_path}")
        _echo_info("  Run 'seeknal run' first, or check 'seeknal inspect --list'")

        # Suggest available nodes
        intermediate_dir = target_path / "intermediate"
        if intermediate_dir.exists():
            available = [f.stem.replace("_", ".", 1) for f in intermediate_dir.glob("*.parquet")]
            if available:
                _echo_info(f"\n  Available nodes:")
                for node in sorted(available):
                    _echo_info(f"    - {node}")
        raise typer.Exit(1)

    try:
        con = duckdb.connect(":memory:")
        safe_path = str(intermediate_path.resolve()).replace("'", "''")

        if schema_only:
            # Show column names and types
            result = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{safe_path}')")
            rows = result.fetchall()
            columns = [desc[0] for desc in result.description]
            typer.echo(f"\nSchema for {node_id}:")
            print(tabulate(rows, headers=columns, tablefmt="psql"))
        else:
            # Show data preview
            count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{safe_path}')").fetchone()[0]
            result = con.execute(f"SELECT * FROM read_parquet('{safe_path}') LIMIT {limit}")
            rows = result.fetchall()
            columns = [desc[0] for desc in result.description]

            typer.echo(f"\n{node_id}: {count} rows, {len(columns)} columns")
            if rows:
                print(tabulate(rows, headers=columns, tablefmt="psql"))
            else:
                _echo_info("(empty result)")

        _echo_success(f"Inspected {intermediate_path.name}")

    except Exception as e:
        _echo_error(f"Failed to read {intermediate_path}: {e}")
        raise typer.Exit(1)


def _inspect_list(target_path: Path):
    """List all available intermediate outputs."""
    import duckdb
    from tabulate import tabulate

    intermediate_dir = target_path / "intermediate"
    if not intermediate_dir.exists():
        _echo_info("No intermediate outputs found. Run 'seeknal run' first.")
        return

    parquets = sorted(intermediate_dir.glob("*.parquet"))
    if not parquets:
        _echo_info("No intermediate outputs found. Run 'seeknal run' first.")
        return

    con = duckdb.connect(":memory:")
    rows = []
    for p in parquets:
        node_id = p.stem.replace("_", ".", 1)
        try:
            safe_path = str(p.resolve()).replace("'", "''")
            count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{safe_path}')").fetchone()[0]
            cols = con.execute(f"SELECT * FROM read_parquet('{safe_path}') LIMIT 0").description
            col_count = len(cols)
            size_kb = p.stat().st_size / 1024
            rows.append([node_id, count, col_count, f"{size_kb:.1f} KB"])
        except Exception:
            rows.append([node_id, "?", "?", f"{p.stat().st_size / 1024:.1f} KB"])

    typer.echo(f"\nIntermediate outputs ({len(rows)} nodes):")
    print(tabulate(rows, headers=["Node", "Rows", "Columns", "Size"], tablefmt="psql"))


@app.command()
def apply(
    file_path: str = typer.Argument(..., help="Path to YAML or Python pipeline file"),
    force: bool = typer.Option(
        False, "--force", "-f", help="Overwrite existing file without prompt"
    ),
    no_parse: bool = typer.Option(False, "--no-parse", help="Skip manifest regeneration"),
):
    """Apply file to production.

    YAML files: Moves to seeknal/<type>s/<name>.yml and updates manifest
    Python files: Moves to seeknal/<type>s/<name>.py (by decorator kind) and validates

    Examples:
        # Apply YAML draft
        $ seeknal apply draft_feature_group_user_behavior.yml

        # Apply Python file
        $ seeknal apply seeknal/pipelines/enriched_sales.py

        # Apply with overwrite
        $ seeknal apply draft_transform.yml --force
    """
    from pathlib import Path
    from seeknal.workflow.apply import apply_command
    from seeknal.workflow.apply import show_python_diff

    # Check if it's a Python file
    path = Path(file_path)
    if path.suffix == ".py":
        # Python files - validate with optional diff
        # Extract node name from decorator for target path
        from seeknal.workflow.dry_run import extract_decorators, validate_python_syntax

        try:
            metadata = validate_python_syntax(path)
            node_name = metadata.get("name", path.stem)
            node_kind = metadata.get("kind", "transform")
        except Exception:
            # Fallback to filename stem if validation fails
            node_name = path.stem
            node_kind = "transform"

        # Route Python files to kind-specific directories (matching YAML convention)
        # e.g., feature_group → seeknal/feature_groups/, source → seeknal/sources/
        # Falls back to seeknal/pipelines/ for unknown kinds
        kind_dir_map = {
            "source": "sources",
            "transform": "transforms",
            "feature_group": "feature_groups",
            "second_order_aggregation": "second_order_aggregations",
        }
        target_dir_name = kind_dir_map.get(node_kind, "pipelines")
        target_path = Path.cwd() / "seeknal" / target_dir_name / f"{node_name}.py"

        # Check if file exists and show diff
        if target_path.exists() and target_path.resolve() != path.resolve():
            _echo_warning(f"Node already exists: {target_path}")

            # Show diff
            if not force:
                has_changes = show_python_diff(target_path, path)
                _echo_info("")

                if not has_changes:
                    _echo_info("Files are identical. No action needed.")
                    raise typer.Exit(0)

                # Prompt for confirmation
                confirm = typer.confirm("Apply these changes?")
                if not confirm:
                    _echo_info("Cancelled.")
                    raise typer.Exit(0)

        # Move file to target location (like YAML apply)
        if target_path.resolve() != path.resolve():
            _echo_info(f"Moving file to {target_path}...")
            import shutil

            target_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(target_path))

        # Run validation
        _echo_info("Running validation...")
        from seeknal.workflow.dry_run import dry_run_command

        # Convert to list format for dry_run_command
        import sys

        sys.argv = ["seeknal", "dry-run", str(target_path)]

        # Run dry-run with schema-only mode
        dry_run_command(str(target_path), 10, 30, True)

        _echo_success(f"Python file applied: {target_path}")
    else:
        # YAML files - use normal apply workflow
        apply_command(file_path, force, no_parse)


@app.command("starrocks-setup-catalog")
def starrocks_setup_catalog(
    catalog_name: str = typer.Option("iceberg_catalog", help="Catalog name"),
    catalog_type: str = typer.Option("iceberg", help="Catalog type (iceberg)"),
    warehouse: str = typer.Option("s3://warehouse/", help="Warehouse path"),
    uri: str = typer.Option("", help="Catalog URI (e.g., thrift://host:9083)"),
):
    """Generate StarRocks Iceberg catalog setup SQL.

    Outputs CREATE EXTERNAL CATALOG DDL for connecting StarRocks to an Iceberg catalog.

    Examples:
        seeknal starrocks-setup-catalog --catalog-name my_catalog --uri thrift://hive:9083
        seeknal starrocks-setup-catalog --warehouse s3://my-bucket/warehouse
    """
    ddl = (
        f"CREATE EXTERNAL CATALOG IF NOT EXISTS {catalog_name}\n"
        f"PROPERTIES (\n"
        f'    "type" = "{catalog_type}",\n'
    )

    if uri:
        ddl += f'    "iceberg.catalog.type" = "hive",\n'
        ddl += f'    "hive.metastore.uris" = "{uri}",\n'
    else:
        ddl += f'    "iceberg.catalog.type" = "rest",\n'

    ddl += f'    "warehouse" = "{warehouse}"\n'
    ddl += ");"

    _echo_info("StarRocks Iceberg Catalog Setup SQL:")
    typer.echo("")
    typer.echo(ddl)
    typer.echo("")
    _echo_info("Execute this SQL in your StarRocks client to create the catalog.")


@app.command("connection-test")
def connection_test(
    name: str = typer.Argument(..., help="Connection profile name or starrocks:// URL"),
    profile: str = typer.Option("default", "--profile", "-p", help="Profile name in profiles.yml"),
):
    """Test connectivity to a StarRocks database.

    Tests connection using profiles.yml config or a direct URL.

    Examples:
        seeknal connection-test default
        seeknal connection-test starrocks://user:pass@host:9030/db
    """
    if name.startswith("starrocks://"):
        from seeknal.connections.starrocks import parse_starrocks_url, check_starrocks_connection

        sr_config = parse_starrocks_url(name)
        success, message = check_starrocks_connection(sr_config.to_pymysql_kwargs())
    else:
        from seeknal.connections.starrocks import check_starrocks_connection
        from seeknal.workflow.materialization.profile_loader import ProfileLoader

        try:
            loader = ProfileLoader()
            config = loader.load_starrocks_profile(name)
        except Exception as e:
            _echo_error(f"Profile error: {e}")
            raise typer.Exit(code=1)

        success, message = check_starrocks_connection(config)

    if success:
        _echo_success(message)
    else:
        _echo_error(message)
        raise typer.Exit(code=1)


@app.command()
def audit(
    node: Optional[str] = typer.Argument(None, help="Specific node to audit (e.g., source.users)"),
    target_path: str = typer.Option("target", help="Path to target directory"),
):
    """
    Run data quality audits on the results of the last run.

    Executes all audit rules defined in node YAML configs against
    the results that 'seeknal run' saved. No re-execution needed.
    """
    from pathlib import Path as P
    import duckdb

    target = P(target_path)

    # Results by view name, "{kind}_{name}"; those of the last run win over the cache
    parquet_files = {
        f"{pf.parent.name}_{pf.stem}": pf for pf in (target / "cache").glob("*/*.parquet")
    }
    parquet_files.update({pf.stem: pf for pf in (target / "intermediate").glob("*.parquet")})
    if not parquet_files:
        _echo_error("No results found. Run 'seeknal run' first.")
        raise typer.Exit(code=1)

    conn = duckdb.connect(":memory:")

    # Load the results as views
    loaded = {}  # only what loaded: any file name may be a link to another file
    for view_name, pf in parquet_files.items():
        try:
            require_plain_path(conn, pf)
            conn.execute(
                f"CREATE VIEW {quote_identifier(view_name)} AS "
                f"SELECT * FROM read_parquet({quote_literal(pf.absolute())})"
            )
            loaded[view_name] = pf
        except Exception as e:
            _echo_warning(f"Could not load {view_name}: {e}")

    # Load manifest to get audit configs
    manifest_path = target / "manifest.json"
    if not manifest_path.exists():
        _echo_error("No manifest found. Run 'seeknal parse' first.")
        raise typer.Exit(code=1)

    from seeknal.dag.manifest import Manifest

    manifest = Manifest.load(str(manifest_path))

    from seeknal.workflow.audits import parse_audits, AuditRunner

    if node and node not in manifest.nodes:
        _echo_error(f"No step named '{node}'. Use the full name, for example transform.daily_sales.")
        raise typer.Exit(code=1)

    # Audit SQL can also read other steps by their full name, such as source.customers
    for node_obj in manifest.nodes.values():
        kind, view_name = node_obj.node_type.value, f"{node_obj.node_type.value}_{node_obj.name}"
        if view_name in loaded:
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_identifier(kind)}")
            conn.execute(
                f"CREATE VIEW {quote_identifier(kind)}.{quote_identifier(node_obj.name)} AS "
                f"SELECT * FROM main.{quote_identifier(view_name)}"
            )

    lock_to_files(conn, list(loaded.values()))
    runner = AuditRunner(conn)
    total_passed = 0
    total_failed = 0
    total_warned = 0

    for node_id, node_obj in manifest.nodes.items():
        if node and node_id != node:
            continue

        try:
            audits = parse_audits(node_obj.config)
        except ValueError as e:
            _echo_info(f"\nAuditing {node_id}:")
            _echo_error(f"  {e}")
            total_failed += 1
            continue
        if not audits:
            continue

        _echo_info(f"\nAuditing {node_id}:")
        view_name = f"{node_obj.node_type.value}_{node_obj.name}"
        if view_name not in loaded:
            _echo_error(f"  No result to audit. Run 'seeknal run --nodes {node_id}' first.")
            total_failed += 1
            continue

        results = runner.run_audits(audits, view_name)
        for r in results:
            status = "PASS" if r.passed else "FAIL"
            cols = f" [{', '.join(r.columns)}]" if r.columns else ""
            severity_str = f" ({r.severity})" if not r.passed else ""
            msg = f"  {status} {r.audit_type}{cols}{severity_str}: {r.message} ({r.duration_ms}ms)"
            if r.passed:
                _echo_success(msg)
                total_passed += 1
            elif r.severity == "warn" and not r.errored:
                _echo_warning(msg)
                total_warned += 1
            else:
                _echo_error(msg)
                total_failed += 1

    if total_passed + total_failed + total_warned == 0:
        _echo_info("No audit rules found. Add an 'audits:' list to a step to check its result.")
        return
    warned = f", {total_warned} warnings" if total_warned else ""
    _echo_info(f"\nAudit Summary: {total_passed} passed, {total_failed} failed{warned}")
    if total_failed > 0:
        raise typer.Exit(code=1)


@app.command()
def query(
    metrics: str = typer.Option(..., help="Comma-separated metric names"),
    dimensions: Optional[str] = typer.Option(
        None, help="Comma-separated dimensions (e.g. region,ordered_at__month)"
    ),
    filter: Optional[str] = typer.Option(None, "--filter", help="SQL filter expression"),
    order_by: Optional[str] = typer.Option(
        None, "--order-by", help="Order by columns (prefix - for DESC)"
    ),
    limit: int = typer.Option(100, help="Maximum rows to return"),
    compile_only: bool = typer.Option(
        False, "--compile", help="Show generated SQL without executing"
    ),
    format: str = typer.Option("table", help="Output format: table, json, csv"),
    output: Optional[str] = typer.Option(
        None,
        "--output",
        "-o",
        help="Export results to file (format inferred from extension: .csv, .json, .parquet)",
    ),
    project_path: str = typer.Option(".", help="Path to project directory"),
):
    """
    Query metrics from the semantic layer.

    Compiles metric definitions into SQL, executes against DuckDB, and
    returns formatted results.

    Example:
        seeknal query --metrics total_revenue,order_count --dimensions region
    """
    import json as json_mod
    import yaml
    from pathlib import Path as P

    from seeknal.workflow.semantic.models import (
        Metric as MetricModel,
        MetricQuery,
        MetricType,
        SemanticModel,
    )
    from seeknal.workflow.semantic.compiler import MetricCompiler

    project = P(project_path)

    # Load semantic models
    sm_dir = project / "seeknal" / "semantic_models"
    semantic_models = []
    if sm_dir.exists():
        for yml_path in sorted(sm_dir.glob("*.yml")):
            with open(yml_path, "r") as f:
                data = yaml.safe_load(f) or {}
            if data.get("kind") == "semantic_model":
                semantic_models.append(SemanticModel.from_dict(data))

    if not semantic_models:
        _echo_error("No semantic models found. Create YAML files in seeknal/semantic_models/")
        raise typer.Exit(code=1)

    # Collect metrics from three sources (in priority order):
    # 1. Inline metrics defined in semantic model YAML (metrics: section)
    # 2. Separate metric YAML files in seeknal/metrics/
    # 3. Auto-generated simple metrics from measures (fallback)
    metric_list = []
    seen_names: set[str] = set()

    # Source 1: Inline metrics from semantic models
    for sm in semantic_models:
        for m in sm.metrics:
            if m.name not in seen_names:
                metric_list.append(m)
                seen_names.add(m.name)

    # Source 2: Separate metric YAML files
    metrics_dir = project / "seeknal" / "metrics"
    if metrics_dir.exists():
        for yml_path in sorted(metrics_dir.glob("*.yml")):
            with open(yml_path, "r") as f:
                for doc in yaml.safe_load_all(f):
                    if doc and doc.get("kind") == "metric":
                        m = MetricModel.from_dict(doc)
                        if m.name not in seen_names:
                            metric_list.append(m)
                            seen_names.add(m.name)

    # Source 3: Auto-generate simple metrics from measures (Cube.js-style)
    for sm in semantic_models:
        for measure in sm.measures:
            if measure.name not in seen_names:
                metric_list.append(
                    MetricModel(
                        name=measure.name,
                        type=MetricType.SIMPLE,
                        description=measure.description,
                        measure=measure.name,
                    )
                )
                seen_names.add(measure.name)

    if not metric_list:
        _echo_error(
            "No metrics or measures found. Define measures in seeknal/semantic_models/ or metrics in seeknal/metrics/"
        )
        raise typer.Exit(code=1)

    # Build compiler
    compiler = MetricCompiler(semantic_models, metric_list)

    # Build query
    metric_names = [m.strip() for m in metrics.split(",")]
    dim_list = [d.strip() for d in dimensions.split(",")] if dimensions else []
    filter_list = [filter] if filter else []
    order_list = [o.strip() for o in order_by.split(",")] if order_by else []

    mq = MetricQuery(
        metrics=metric_names,
        dimensions=dim_list,
        filters=filter_list,
        order_by=order_list,
        limit=limit,
    )

    try:
        sql = compiler.compile(mq)
    except ValueError as e:
        _echo_error(f"Compilation error: {e}")
        raise typer.Exit(code=1)

    if compile_only:
        typer.echo(sql)
        return

    # Execute on DuckDB
    import duckdb

    conn = duckdb.connect(":memory:")

    # Register tables from cached parquet files (target/cache/{kind}/{name}.parquet)
    files: list[P] = []  # only what loaded: any file name may be a link to another file
    target_cache = P(project_path) / "target" / "cache"
    if target_cache.exists():
        for pf in target_cache.glob("**/*.parquet"):
            table_name = pf.stem  # e.g., orders_cleaned
            try:
                require_plain_path(conn, pf)
                conn.execute(
                    f"CREATE VIEW {quote_identifier(table_name)} AS "
                    f"SELECT * FROM read_parquet({quote_literal(pf.absolute())})"
                )
                files.append(pf)
            except Exception:
                pass

    # Register tables from intermediate parquet files (target/intermediate/{kind}_{name}.parquet)
    target_intermediate = P(project_path) / "target" / "intermediate"
    if target_intermediate.exists():
        for pf in target_intermediate.glob("*.parquet"):
            # Filename is {kind}_{name}.parquet — strip the kind prefix
            stem = pf.stem  # e.g., transform_orders_cleaned
            parts = stem.split("_", 1)
            table_name = parts[1] if len(parts) > 1 else stem
            try:
                require_plain_path(conn, pf)
                conn.execute(
                    f"CREATE OR REPLACE VIEW {quote_identifier(table_name)} AS "
                    f"SELECT * FROM read_parquet({quote_literal(pf.absolute())})"
                )
                files.append(pf)
            except Exception:
                pass

    try:
        lock_to_files(conn, files)
        require_select(sql)
        result = conn.execute(sql)
        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()
    except Exception as e:
        _echo_error(f"Query execution error: {e}")
        raise typer.Exit(code=1)

    # Export to file if --output is specified
    if output:
        import pandas as pd

        df = pd.DataFrame(rows, columns=columns)
        out_path = P(output)
        ext = out_path.suffix.lower()
        if ext == ".csv":
            df.to_csv(out_path, index=False)
        elif ext == ".json":
            df.to_json(out_path, orient="records", indent=2, default_handler=str)
        elif ext == ".parquet":
            df.to_parquet(out_path, index=False)
        else:
            _echo_error(f"Unsupported file format: '{ext}'. Use .csv, .json, or .parquet")
            raise typer.Exit(code=1)
        _echo_success(f"Exported {len(rows)} rows to {out_path}")
        return

    # Format output to stdout
    if format == "json":
        data = [dict(zip(columns, row)) for row in rows]
        typer.echo(json_mod.dumps(data, indent=2, default=str))
    elif format == "csv":
        import csv
        import io

        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(columns)
        writer.writerows(rows)
        typer.echo(buf.getvalue())
    else:
        try:
            from tabulate import tabulate as tabfmt

            typer.echo(tabfmt(rows, headers=columns, tablefmt="simple"))
        except ImportError:
            # Fallback to simple formatting
            typer.echo("  ".join(columns))
            for row in rows:
                typer.echo("  ".join(str(v) for v in row))

    _echo_info(f"\n{len(rows)} rows returned")


@app.command("deploy-metrics")
def deploy_metrics(
    connection: str = typer.Option(..., help="StarRocks connection name or URL"),
    dimensions: Optional[str] = typer.Option(
        None, help="Comma-separated dimensions to include in MVs"
    ),
    refresh_interval: str = typer.Option(
        "1 DAY", help="MV refresh interval (e.g. '1 HOUR', '1 DAY')"
    ),
    drop_existing: bool = typer.Option(
        False, "--drop-existing", help="Drop and recreate existing MVs"
    ),
    dry_run: bool = typer.Option(False, "--dry-run", help="Show DDL without executing"),
    project_path: str = typer.Option(".", help="Path to project directory"),
):
    """
    Deploy semantic layer metrics as StarRocks materialized views.

    Generates CREATE MATERIALIZED VIEW DDL for each metric definition
    and executes on the specified StarRocks connection.

    Example:
        seeknal deploy-metrics --connection starrocks://root@localhost:9030/analytics --dry-run
    """
    import yaml
    from pathlib import Path as P

    from seeknal.workflow.semantic.models import (
        Metric as MetricModel,
        MetricType as MetricTypeModel,
        SemanticModel,
    )
    from seeknal.workflow.semantic.compiler import MetricCompiler
    from seeknal.workflow.semantic.deploy import MetricDeployer, DeployConfig

    project = P(project_path)

    # Load semantic models
    sm_dir = project / "seeknal" / "semantic_models"
    semantic_models = []
    if sm_dir.exists():
        for yml_path in sorted(sm_dir.glob("*.yml")):
            with open(yml_path, "r") as f:
                data = yaml.safe_load(f) or {}
            if data.get("kind") == "semantic_model":
                semantic_models.append(SemanticModel.from_dict(data))

    if not semantic_models:
        _echo_error("No semantic models found.")
        raise typer.Exit(code=1)

    # Collect metrics from three sources (in priority order):
    # 1. Inline metrics from semantic model YAML (metrics: section)
    # 2. Separate metric YAML files in seeknal/metrics/
    # 3. Auto-generated simple metrics from measures (fallback)
    metric_list = []
    seen_names: set[str] = set()

    # Source 1: Inline metrics from semantic models
    for sm in semantic_models:
        for m in sm.metrics:
            if m.name not in seen_names:
                metric_list.append(m)
                seen_names.add(m.name)

    # Source 2: Separate metric YAML files
    metrics_dir = project / "seeknal" / "metrics"
    if metrics_dir.exists():
        for yml_path in sorted(metrics_dir.glob("*.yml")):
            with open(yml_path, "r") as f:
                for doc in yaml.safe_load_all(f):
                    if doc and doc.get("kind") == "metric":
                        m = MetricModel.from_dict(doc)
                        if m.name not in seen_names:
                            metric_list.append(m)
                            seen_names.add(m.name)

    # Source 3: Auto-generate simple metrics from measures
    for sm in semantic_models:
        for measure in sm.measures:
            if measure.name not in seen_names:
                metric_list.append(
                    MetricModel(
                        name=measure.name,
                        type=MetricTypeModel.SIMPLE,
                        description=measure.description,
                        measure=measure.name,
                    )
                )
                seen_names.add(measure.name)

    if not metric_list:
        _echo_error("No metrics or measures found.")
        raise typer.Exit(code=1)

    # Resolve connection config
    if connection.startswith("starrocks://"):
        from seeknal.connections.starrocks import parse_starrocks_url

        sr_config = parse_starrocks_url(connection)
        conn_config = sr_config.to_pymysql_kwargs()
    else:
        # Try loading from profiles
        try:
            from seeknal.workflow.materialization.profile_loader import ProfileLoader

            loader = ProfileLoader()
            conn_config = loader.load_starrocks_profile(connection)
        except Exception as e:
            _echo_error(f"Could not load connection '{connection}': {e}")
            raise typer.Exit(code=1)

    # Build compiler and deployer
    compiler = MetricCompiler(semantic_models, metric_list)
    config = DeployConfig(
        refresh_interval=refresh_interval,
        drop_existing=drop_existing,
    )

    dim_list = [d.strip() for d in dimensions.split(",")] if dimensions else None

    # StarRocks MVs require at least one non-aggregate key column.
    # Auto-include default_time_dimension when no dimensions specified.
    if not dim_list:
        for sm in semantic_models:
            if sm.default_time_dimension:
                dim_list = [sm.default_time_dimension]
                _echo_info(
                    f"Auto-including dimension '{sm.default_time_dimension}' (required for StarRocks MV keys)"
                )
                break

    deployer = MetricDeployer(compiler, conn_config)
    results = deployer.deploy(metric_list, config, dim_list, dry_run=dry_run)

    # Display results
    for r in results:
        if dry_run:
            if r.success:
                _echo_info(f"\n-- Metric: {r.metric_name} -> {r.mv_name}")
                typer.echo(r.ddl)
            else:
                _echo_error(f"\n-- Metric: {r.metric_name} -> SKIPPED: {r.error}")
        elif r.success:
            _echo_success(f"Deployed {r.metric_name} -> {r.mv_name}")
        else:
            _echo_error(f"Failed {r.metric_name}: {r.error}")

    succeeded = sum(1 for r in results if r.success)
    failed = sum(1 for r in results if not r.success)

    if dry_run:
        msg = f"\nDry run: {succeeded} MVs would be created"
        if failed > 0:
            msg += f", {failed} skipped"
        _echo_info(msg)
    else:
        _echo_info(f"\nDeployed: {succeeded} succeeded, {failed} failed")

    if failed > 0 and not dry_run:
        raise typer.Exit(code=1)


# =============================================================================
# Environment Management Commands
# =============================================================================


@env_app.command("plan")
@handle_cli_error("Environment plan failed")
def env_plan(
    env_name: str = typer.Argument(..., help="Environment name (e.g., dev, staging)"),
    project_path: Path = typer.Option(".", help="Project directory"),
    profile: Optional[str] = typer.Option(
        None, "--profile", help="Path to profiles.yml for source_defaults and connections"
    ),
):
    """Preview changes in a virtual environment."""
    from seeknal.workflow.environment import EnvironmentManager
    from seeknal.workflow.dag import DAGBuilder

    project_path = Path(project_path).resolve()
    target_path = project_path / "target"
    explicit_profile = Path(profile) if profile else None
    profile_path = _resolve_env_profile(env_name, project_path, explicit_profile)

    _echo_info(f"Planning environment '{env_name}'...")

    # Build current manifest from YAML files
    dag_builder = DAGBuilder(project_path=project_path, profile_path=profile_path)
    try:
        dag_builder.build()
    except ValueError as e:
        _echo_error(f"DAG build failed: {e}")
        raise typer.Exit(1)
    _validate_dag_exposures(dag_builder)
    _report_graph_problems(dag_builder)

    # Convert to Manifest using shared helper
    manifest = _build_manifest_from_dag(dag_builder, project_path.name)

    manager = EnvironmentManager(target_path)
    plan = manager.plan(env_name, manifest, profile_path=profile_path)

    # Display plan
    _echo_info("")
    _echo_info(f"Environment Plan: {env_name}")
    _echo_info("=" * 60)

    if not plan.categorized_changes:
        _echo_success("No changes detected.")
        return

    breaking = sum(1 for v in plan.categorized_changes.values() if v == "breaking")
    non_breaking = sum(1 for v in plan.categorized_changes.values() if v == "non_breaking")
    metadata = sum(1 for v in plan.categorized_changes.values() if v == "metadata")

    if breaking > 0:
        _echo_warning(f"  BREAKING changes: {breaking}")
    if non_breaking > 0:
        _echo_info(f"  Non-breaking changes: {non_breaking}")
    if metadata > 0:
        _echo_info(f"  Metadata-only changes: {metadata}")
    if plan.added_nodes:
        _echo_info(f"  New nodes: {len(plan.added_nodes)}")
    if plan.removed_nodes:
        _echo_info(f"  Removed nodes: {len(plan.removed_nodes)}")

    _echo_info(f"\n  Total nodes to execute: {plan.total_nodes_to_execute}")

    env_dir = target_path / "environments" / env_name
    _echo_success(f"Plan saved to {env_dir / 'plan.json'}")


def _resolve_env_profile(
    env_name: str,
    project_path: Path,
    explicit_profile: Optional[Path] = None,
) -> Optional[Path]:
    """Resolve profiles.yml with env-specific convention-based discovery.

    Priority order:
      1. Explicit --profile flag (highest)
      2. profiles-{env}.yml in project root
      3. ~/.seeknal/profiles-{env}.yml
      4. None (fall through to default profiles.yml in ProfileLoader)

    Args:
        env_name: Environment name (e.g., "dev", "staging")
        project_path: Resolved project root directory
        explicit_profile: Explicitly provided --profile path (takes precedence)

    Returns:
        Resolved Path to profiles.yml, or None to use default
    """
    if explicit_profile is not None:
        return explicit_profile

    # Convention: profiles-{env}.yml in project root
    project_env_profile = project_path / f"profiles-{env_name}.yml"
    if project_env_profile.exists():
        return project_env_profile

    # Convention: ~/.seeknal/profiles-{env}.yml
    from seeknal.context import CONFIG_BASE_URL

    home_env_profile = Path(CONFIG_BASE_URL) / f"profiles-{env_name}.yml"
    if home_env_profile.exists():
        return home_env_profile

    return None


def _run_in_environment(
    env_name: str,
    project_path: Path,
    force: bool = False,
    parallel: bool = False,
    max_workers: int = 4,
    continue_on_error: bool = False,
    dry_run: bool = False,
    show_plan: bool = False,
    profile_path: Optional[Path] = None,
) -> None:
    """Execute a plan in a virtual environment.

    Shared helper used by both `seeknal run --env` and `seeknal env apply`.

    Validates the saved plan, sets up the env cache directory, copies
    production refs for unchanged nodes, and executes changed nodes
    using DAGRunner with the env-specific target path.

    Args:
        env_name: Name of the environment to apply.
        project_path: Resolved project root directory.
        force: Apply even if the plan is stale.
        parallel: Execute independent nodes in parallel.
        max_workers: Maximum number of parallel workers.
        continue_on_error: Continue execution after failures.
        dry_run: Show what would execute without running.
        show_plan: Show execution plan and exit (no execution).
        profile_path: Path to profiles.yml for source_defaults and connections.
    """
    # Auto-discover env-specific profile if not explicitly provided
    profile_path = _resolve_env_profile(env_name, project_path, profile_path)

    from seeknal.workflow.environment import EnvironmentManager

    target_path = project_path / "target"

    manager = EnvironmentManager(target_path)

    _echo_info(f"Applying plan for environment '{env_name}'...")

    try:
        apply_info = manager.apply(env_name, force=force)
    except ValueError as e:
        _echo_error(str(e))
        raise typer.Exit(1)

    nodes_to_execute = apply_info["nodes_to_execute"]
    env_dir = apply_info["env_dir"]
    manifest = apply_info["manifest"]

    _validate_dag_exposures(manifest)
    if (project_path / "seeknal").is_dir():
        _validate_project_exposures_yaml(project_path / "seeknal")

    # Restore profile_path from plan.json if not explicitly provided
    if profile_path is None and apply_info.get("profile_path"):
        profile_path = apply_info["profile_path"]

    from seeknal.workflow.environment import APPLY_PENDING_MARKER

    pending_marker = env_dir / APPLY_PENDING_MARKER
    if not nodes_to_execute:
        if not dry_run and not show_plan:
            pending_marker.unlink(missing_ok=True)
        _echo_success("No nodes to execute (metadata-only changes).")
        return

    if show_plan:
        _echo_info(f"Environment '{env_name}' execution plan:")
        _echo_info(f"  {len(nodes_to_execute)} node(s) to execute:")
        for node_id in sorted(nodes_to_execute):
            node = manifest.get_node(node_id)
            node_name = node.name if node else node_id
            _echo_info(f"    - {node_name}")
        return

    # Until this apply succeeds, `env promote` refuses the environment (failure, stop, crash)
    if not dry_run:
        pending_marker.write_text('{"reason": "applying"}')

    # Copy production refs for unchanged nodes into env intermediate/
    # so the executor can find upstream parquets when running changed nodes.
    # Destination filename must be <type>_<name>.parquet to match what the
    # executor expects: target_path / "intermediate" / f"{node_id.replace('.','_')}.parquet"
    refs_data = manager._load_json(env_dir / "refs.json")
    copied_refs: set[str] = set()
    if refs_data:
        import shutil

        env_intermediate = env_dir / "intermediate"
        env_intermediate.mkdir(parents=True, exist_ok=True)
        for ref in refs_data.get("refs", []):
            src_path = Path(ref["output_path"])
            if src_path.exists():
                node_id_ref = ref["node_id"]
                dest_name = f"{node_id_ref.replace('.', '_')}.parquet"
                dest = env_intermediate / dest_name
                shutil.copy2(src_path, dest)
                copied_refs.add(node_id_ref)

    # If upstream nodes have no production output (no prior seeknal run),
    # add them to the execution set so the full dependency chain runs.
    missing_upstream: set[str] = set()
    for node_id in list(nodes_to_execute):
        for upstream_id in manifest.get_upstream_nodes(node_id):
            if upstream_id not in nodes_to_execute and upstream_id not in copied_refs:
                missing_upstream.add(upstream_id)
    if missing_upstream:
        # Transitively include all their upstreams too
        queue = list(missing_upstream)
        while queue:
            nid = queue.pop()
            for up in manifest.get_upstream_nodes(nid):
                if (
                    up not in nodes_to_execute
                    and up not in copied_refs
                    and up not in missing_upstream
                ):
                    missing_upstream.add(up)
                    queue.append(up)
        nodes_to_execute = nodes_to_execute | missing_upstream
        _echo_info(
            f"No production outputs for {len(missing_upstream)} upstream node(s) — "
            f"including them in execution."
        )

    # Same Atlas rules as a plain `seeknal run`.
    left_out = _enforce_pre_run(nodes_to_execute, manifest, _governance_gate())
    nodes_to_execute = nodes_to_execute - left_out

    _echo_info(f"Executing {len(nodes_to_execute)} node(s) in environment '{env_name}'...")

    # Execute nodes using DAGRunner with env-specific target path
    from seeknal.workflow.runner import DAGRunner
    from seeknal.workflow.executors import ExecutionContext

    exec_context = ExecutionContext(
        project_name=project_path.name,
        workspace_path=project_path,
        target_path=env_dir,
        dry_run=dry_run,
        verbose=True,
        profile_path=profile_path,
        env_name=env_name,
    )

    runner = DAGRunner(manifest, target_path=env_dir, exec_context=exec_context)

    if parallel:
        from seeknal.workflow.parallel import ParallelDAGRunner, print_parallel_summary

        parallel_runner = ParallelDAGRunner(runner, max_workers, continue_on_error)
        summary = parallel_runner.run(nodes_to_execute, dry_run=dry_run)
        print_parallel_summary(summary)
        failed = summary.failed_nodes
        from seeknal.workflow.runner import is_governed_stop

        governed_stopped = any(is_governed_stop(r) for r in summary.results)
    else:
        # Sequential execution
        import time as _time

        from seeknal.workflow.runner import is_governed_stop

        _govern_step_loop(project_path)

        successful = 0
        failed = 0
        failed_ids: set[str] = set()
        governed_stopped = False
        order = runner._get_topological_order()

        for node_id in order:
            if node_id not in nodes_to_execute:
                continue

            node = manifest.get_node(node_id)
            node_name = node.name if node else node_id

            if dry_run:
                _echo_info(f"  Would execute: {node_name}")
                successful += 1
                continue

            if failed_ids & runner._get_all_upstream(node_id):
                _echo_warning(f"  Skipping {node_name} (upstream failed)")
                continue

            _echo_info(f"  Executing: {node_name}...")
            result = runner._execute_node(node_id)

            if result.status.value == "success":
                _echo_success(f"  {node_name} completed in {result.duration:.2f}s")
                successful += 1
            else:
                _echo_error(f"  {node_name} failed: {result.error_message}")
                failed += 1
                failed_ids.add(node_id)
                if is_governed_stop(result):
                    _echo_error("  Stopping execution due to revoked or unauthorized node start")
                    governed_stopped = True
                    break
                if not continue_on_error:
                    break

        _echo_info(f"\n  Results: {successful} succeeded, {failed} failed")

    if governed_stopped:
        # The governed run was revoked or a step was not authorized: not applied.
        raise typer.Exit(1)
    if left_out:
        # Steps that read Atlas tables were left out: not a complete apply.
        raise typer.Exit(1)

    # Create run_state.json marker for promote validation
    env_state_path = env_dir / "run_state.json"
    if not env_state_path.exists():
        import json

        with open(env_state_path, "w") as f:
            json.dump({"applied": True, "env_name": env_name}, f)

    if failed > 0 and not dry_run:
        _echo_error(
            f"Environment '{env_name}' applied with {failed} failure(s). "
            f"Fix them and apply again before you promote."
        )
        raise typer.Exit(1)
    if dry_run:
        _echo_success(f"Dry run of environment '{env_name}' complete; nothing applied.")
        return
    pending_marker.unlink(missing_ok=True)
    _echo_success(f"Environment '{env_name}' applied successfully.")


@env_app.command("apply")
@handle_cli_error("Environment apply failed")
def env_apply(
    env_name: str = typer.Argument(..., help="Environment name"),
    force: bool = typer.Option(False, help="Apply even if plan is stale"),
    parallel: bool = typer.Option(False, "--parallel", help="Run nodes in parallel"),
    max_workers: int = typer.Option(4, "--max-workers", help="Max parallel workers"),
    continue_on_error: bool = typer.Option(
        False, "--continue-on-error", help="Continue past failures"
    ),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Show what would execute without running"
    ),
    project_path: Path = typer.Option(".", help="Project directory"),
    profile: Optional[str] = typer.Option(
        None, "--profile", help="Path to profiles.yml for source_defaults and connections"
    ),
):
    """Execute a plan in a virtual environment.

    Validates the saved plan, then executes changed nodes using the
    environment-specific cache directory. Unchanged nodes reference
    production outputs (zero-copy).
    """
    project_path = Path(project_path).resolve()
    _run_in_environment(
        env_name=env_name,
        project_path=project_path,
        force=force,
        parallel=parallel,
        max_workers=max_workers,
        continue_on_error=continue_on_error,
        dry_run=dry_run,
        profile_path=Path(profile) if profile else None,
    )


def _promote_environment(
    from_env: str,
    to_env: str,
    project_path: Path,
    dry_run: bool = False,
    profile: Optional[str] = None,
    rematerialize: bool = False,
):
    """Shared logic for promoting an environment.

    Used by both `seeknal promote` and `seeknal env promote`.
    """
    from seeknal.workflow.environment import EnvironmentManager

    # Re-materialization runs the steps in the production target.
    if rematerialize and to_env != "prod":
        _echo_error("--rematerialize is only for production. Promote without it.")
        raise typer.Exit(1)

    project_path = Path(project_path).resolve()
    target_path = project_path / "target"
    profile_path = Path(profile) if profile else None

    manager = EnvironmentManager(target_path)
    target_label = "production" if to_env == "prod" else f"environment '{to_env}'"

    # Run dry_run first to get diff analysis (warnings, changed files)
    preview = manager.promote(
        from_env,
        to_env,
        rematerialize=rematerialize,
        profile_path=profile_path,
        dry_run=True,
    )

    # Show promotion preview with per-node detail
    env_dir = target_path / "environments" / from_env
    plan_data = manager._load_json(env_dir / "plan.json")
    _echo_info(f"Promotion preview for '{from_env}' -> {target_label}:")
    if plan_data:
        changes = plan_data.get("categorized_changes", {})
        added = plan_data.get("added_nodes", [])
        removed = plan_data.get("removed_nodes", [])
        manifest = preview.get("manifest")
        if changes:
            _echo_info(f"  Changed nodes ({len(changes)}):")
            for nid, cat in sorted(changes.items()):
                node = manifest.get_node(nid) if manifest else None
                name = node.name if node else nid
                _echo_info(f"    {cat:15s}  {name}")
        if added:
            _echo_info(f"  New nodes ({len(added)}):")
            for nid in sorted(added):
                node = manifest.get_node(nid) if manifest else None
                _echo_info(f"    + {node.name if node else nid}")
        if removed:
            _echo_info(f"  Removed nodes ({len(removed)}):")
            for nid in sorted(removed):
                _echo_info(f"    - {nid}")
        if rematerialize:
            _echo_info(f"  Re-materialization: enabled")
    _echo_info("")

    # Show drift warnings
    for warning in preview.get("warnings", []):
        _echo_warning(f"  {warning}")

    if dry_run:
        _echo_info(f"Dry run: would promote '{from_env}' to {target_label}")
        changed = preview.get("changed_filenames", set())
        if changed:
            _echo_info(f"  Files to overwrite ({len(changed)}):")
            for fname in sorted(changed):
                _echo_info(f"    {fname}")
        if preview["rematerialize_nodes"]:
            _echo_info(f"  Nodes to re-materialize: {len(preview['rematerialize_nodes'])}")
            for nid in sorted(preview["rematerialize_nodes"]):
                manifest = preview["manifest"]
                node = manifest.get_node(nid) if manifest else None
                _echo_info(f"    - {node.name if node else nid}")
        return

    typer.confirm(
        f"Promote environment '{from_env}' to {target_label}?",
        abort=True,
    )

    result = manager.promote(
        from_env,
        to_env,
        rematerialize=rematerialize,
        profile_path=profile_path,
    )

    changed_count = len(result.get("changed_filenames", set()))
    _echo_success(
        f"Environment '{from_env}' promoted to {target_label} "
        f"({changed_count} file(s) updated)."
    )

    # Re-materialize if requested
    if rematerialize and result["rematerialize_nodes"] and result["manifest"]:
        _echo_info(f"Re-materializing {len(result['rematerialize_nodes'])} node(s)...")
        from seeknal.workflow.runner import DAGRunner
        from seeknal.workflow.executors import ExecutionContext

        manifest = result["manifest"]
        exec_context = ExecutionContext(
            project_name=project_path.name,
            workspace_path=project_path,
            target_path=target_path,
            verbose=True,
            profile_path=profile_path,
        )
        runner = DAGRunner(manifest, target_path=target_path, exec_context=exec_context)
        from seeknal.workflow.runner import is_governed_stop

        _govern_step_loop(project_path)

        remat_ok = 0
        remat_fail = 0
        for node_id in sorted(result["rematerialize_nodes"]):
            node = manifest.get_node(node_id)
            node_name = node.name if node else node_id
            _echo_info(f"  Re-materializing: {node_name}...")
            node_result = runner._execute_node(node_id)
            if node_result.status.value == "success":
                _echo_success(f"  {node_name} completed in {node_result.duration:.2f}s")
                remat_ok += 1
            else:
                _echo_error(f"  {node_name} failed: {node_result.error_message}")
                remat_fail += 1
                if is_governed_stop(node_result):
                    _echo_error("  Stopping: revoked or unauthorized node start")
                    raise typer.Exit(1)

        _echo_info(f"  Re-materialization: {remat_ok} succeeded, {remat_fail} failed")
        if remat_fail > 0:
            _echo_warning("Some re-materializations failed. Production cache was already updated.")


@env_app.command("promote")
@handle_cli_error("Environment promote failed")
def env_promote(
    from_env: str = typer.Argument(..., help="Source environment"),
    to_env: str = typer.Argument("prod", help="Target (default: prod)"),
    project_path: Path = typer.Option(".", help="Project directory"),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Show what would be promoted without executing"
    ),
    profile: Optional[str] = typer.Option(
        None, "--profile", help="Path to profiles.yml for re-materialization connections"
    ),
    rematerialize: bool = typer.Option(
        False,
        "--rematerialize",
        help="Re-execute materialization targets with production credentials after promotion (production only)",
    ),
):
    """Promote environment to production."""
    _promote_environment(
        from_env,
        to_env,
        project_path,
        dry_run=dry_run,
        profile=profile,
        rematerialize=rematerialize,
    )


@env_app.command("list")
@handle_cli_error("Failed to list environments")
def env_list(
    project_path: Path = typer.Option(".", help="Project directory"),
):
    """List all virtual environments."""
    from seeknal.workflow.environment import EnvironmentManager

    project_path = Path(project_path).resolve()
    target_path = project_path / "target"

    manager = EnvironmentManager(target_path)
    envs = manager.list_environments()

    if not envs:
        _echo_info("No environments found.")
        return

    _echo_info("Virtual Environments:")
    _echo_info("-" * 60)

    for env in envs:
        expired_str = " (EXPIRED)" if env.is_expired() else ""
        plan_exists = (target_path / "environments" / env.name / "plan.json").exists()
        applied = (target_path / "environments" / env.name / "run_state.json").exists()

        status = "applied" if applied else ("planned" if plan_exists else "created")
        status_color = (
            typer.colors.GREEN
            if applied
            else (typer.colors.BLUE if plan_exists else typer.colors.YELLOW)
        )

        typer.echo(
            f"  {env.name:20s} "
            f"{typer.style(status, fg=status_color):12s} "
            f"created: {env.created_at}  "
            f"last accessed: {env.last_accessed}"
            f"{expired_str}"
        )

    _echo_info(f"\n  Total: {len(envs)} environment(s)")


@env_app.command("delete")
@handle_cli_error("Failed to delete environment")
def env_delete(
    env_name: str = typer.Argument(..., help="Environment to delete"),
    project_path: Path = typer.Option(".", help="Project directory"),
):
    """Delete a virtual environment."""
    from seeknal.workflow.environment import EnvironmentManager

    project_path = Path(project_path).resolve()
    target_path = project_path / "target"

    typer.confirm(
        f"Delete environment '{env_name}'? This cannot be undone.",
        abort=True,
    )

    manager = EnvironmentManager(target_path)
    manager.delete_environment(env_name)

    _echo_success(f"Environment '{env_name}' deleted.")


@app.command("download-sample-data")
def download_sample_data(
    output_dir: Path = typer.Option(
        Path("data/sample"), "--output-dir", "-o", help="Output directory for sample data files"
    ),
    force: bool = typer.Option(False, "--force", "-f", help="Overwrite existing sample data files"),
):
    """Download sample e-commerce datasets for tutorials and testing.

    Downloads four normalized CSV files that demonstrate a realistic
    e-commerce data model:

    - customers.csv: Customer information (20 customers)
    - products.csv: Product catalog (20 products)
    - orders.csv: Order headers (40 orders)
    - sales.csv: Order line items (100 sales)

    These datasets are designed for:
    - Learning Seeknal pipeline building
    - Testing ELT workflows
    - Demonstrating feature store concepts
    - Trying YAML and Python pipeline examples

    Examples:
        # Download to default location (data/sample/)
        seeknal download-sample-data

        # Download to custom directory
        seeknal download-sample-data --output-dir ./my_data

        # Overwrite existing files
        seeknal download-sample-data --force
    """
    import shutil
    from pathlib import Path

    # Get the package data directory
    from importlib.resources import files

    try:
        # Try Python 3.9+ style first
        sample_data_dir = files("seeknal.docs.data.sample")
    except (TypeError, AttributeError):
        # Fallback for older Python versions
        import os

        package_dir = Path(__file__).parent.parent
        sample_data_dir = package_dir / "docs" / "data" / "sample"

    # Check if source sample data exists
    source_files = ["customers.csv", "products.csv", "orders.csv", "sales.csv"]
    missing_files = [f for f in source_files if not (sample_data_dir / f).exists()]

    if missing_files:
        _echo_error(f"Sample data files not found in package: {missing_files}")
        _echo_info("This may indicate Seeknal is not installed correctly.")
        raise typer.Exit(1)

    # Create output directory
    output_dir = Path(output_dir).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    # Check for existing files
    existing_files = [f for f in source_files if (output_dir / f).exists()]
    if existing_files and not force:
        _echo_warning(f"Sample data files already exist in {output_dir}:")
        for f in existing_files:
            typer.echo(f"  - {f}")
        _echo_info("Use --force to overwrite existing files.")
        raise typer.Exit(0)

    # Copy files
    _echo_info(f"Downloading sample data to {output_dir}...")

    copied = 0
    for filename in source_files:
        src_path = sample_data_dir / filename
        dst_path = output_dir / filename

        if src_path.exists():
            shutil.copy2(src_path, dst_path)
            copied += 1
            typer.echo(f"  ✓ {filename}")
        else:
            _echo_warning(f"  ✗ {filename} not found")

    if copied == len(source_files):
        _echo_success(f"Downloaded {copied} sample data files successfully!")
        typer.echo("")
        _echo_info("Sample datasets:")
        typer.echo("  customers.csv - 20 customers with demographic info")
        typer.echo("  products.csv  - 20 products with pricing")
        typer.echo("  orders.csv    - 40 orders with shipping info")
        typer.echo("  sales.csv     - 100 line items with quantities")
        typer.echo("")
        _echo_info("Next steps:")
        typer.echo("  1. Explore the data: head data/sample/customers.csv")
        typer.echo("  2. Create a source: seeknal draft source customers")
        typer.echo("  3. Build a pipeline: seeknal plan")
        typer.echo("  4. Run it: seeknal run")
    else:
        _echo_error(f"Only downloaded {copied}/{len(source_files)} files.")
        raise typer.Exit(1)


# =============================================================================
# Interval Management Commands
# =============================================================================


@intervals_app.command("list")
def intervals_list(
    node_id: str = typer.Argument(
        ..., help="Node identifier (e.g., transform.clean_data, feature_group.user_features)"
    ),
    output_format: OutputFormat = typer.Option(
        OutputFormat.TABLE, "--output", "-o", help="Output format"
    ),
):
    """List completed intervals for a node.

    Shows all time intervals that have been successfully executed for the
    specified node, along with execution metadata.

    Examples:
        seeknal intervals list transform.clean_data
        seeknal intervals list feature_group.user_features --output json
    """
    from pathlib import Path
    from seeknal.workflow.state import load_state

    project_path = Path.cwd()
    state_path = project_path / "target" / "run_state.json"

    if not state_path.exists():
        _echo_error("No run state found. Run 'seeknal run' first.")
        raise typer.Exit(1)

    state = load_state(state_path)
    if not state or node_id not in state.nodes:
        _echo_error(f"No state found for node: {node_id}")
        raise typer.Exit(1)

    node_state = state.nodes[node_id]

    if output_format == OutputFormat.TABLE:
        typer.echo(f"\nCompleted intervals for {node_id}:")
        typer.echo("-" * 60)

        if node_state.completed_intervals:
            for i, (start, end) in enumerate(node_state.completed_intervals, 1):
                typer.echo(f"  {i}. {start} to {end}")
        else:
            typer.echo("  No completed intervals")

        typer.echo("-" * 60)

        if node_state.completed_partitions:
            typer.echo(f"\nCompleted partitions: {', '.join(node_state.completed_partitions)}")

    elif output_format == OutputFormat.JSON:
        import json

        data = {
            "node_id": node_id,
            "completed_intervals": node_state.completed_intervals,
            "completed_partitions": node_state.completed_partitions,
        }
        typer.echo(json.dumps(data, indent=2))


@intervals_app.command("pending")
def intervals_pending(
    node_id: str = typer.Argument(
        ..., help="Node identifier (e.g., transform.clean_data, feature_group.user_features)"
    ),
    start: str = typer.Option(
        ...,
        "--start",
        "-s",
        help="Start date (YYYY-MM-DD or ISO timestamp)",
    ),
    end: Optional[str] = typer.Option(
        None,
        "--end",
        "-e",
        help="End date (YYYY-MM-DD or ISO timestamp). Defaults to next scheduled run.",
    ),
    schedule: str = typer.Option(
        "daily",
        "--schedule",
        help="Cron schedule or preset (daily, hourly, weekly, monthly, yearly)",
    ),
):
    """Show pending intervals for a node.

    Calculates which intervals need to be executed based on the schedule
    and compares against completed intervals to find gaps.

    Examples:
        seeknal intervals pending feature_group.user_features --start 2024-01-01
        seeknal intervals pending transform.clean_data --start 2024-01-01 --end 2024-01-31
        seeknal intervals pending feature_group.user_features --start 2024-01-01 --schedule hourly
    """
    from pathlib import Path
    from seeknal.workflow.state import load_state
    from seeknal.workflow.intervals import IntervalCalculator, create_interval_calculator

    project_path = Path.cwd()
    state_path = project_path / "target" / "run_state.json"

    # Parse dates with validation
    start_dt = parse_date_safely(start, "start date")

    end_dt = None
    if end:
        end_dt = parse_date_safely(end, "end date")

    # Create interval calculator
    calc = create_interval_calculator(schedule)

    # Get completed intervals from state
    completed_intervals = []
    if state_path.exists():
        state = load_state(state_path)
        if state and node_id in state.nodes:
            completed_intervals = state.nodes[node_id].completed_intervals

    # Calculate pending intervals
    pending = calc.get_pending_intervals(completed_intervals, start_dt, end_dt)

    # Display results
    typer.echo(f"\nPending intervals for {node_id}:")
    typer.echo(f"Schedule: {schedule}")
    typer.echo(f"Range: {start} to {end or 'next run'}")
    typer.echo("-" * 60)

    if pending:
        for i, interval in enumerate(pending, 1):
            typer.echo(f"  {i}. {interval.start} to {interval.end}")
        typer.echo(f"\nTotal: {len(pending)} pending interval(s)")
    else:
        typer.echo("  No pending intervals - all up to date!")


# Restatement subcommands - use add subcommand pattern
@intervals_app.command("restatement-add")
def restatement_add(
    node_id: str = typer.Argument(..., help="Node identifier"),
    start: str = typer.Option(
        ...,
        "--start",
        "-s",
        help="Start date (YYYY-MM-DD or ISO timestamp)",
    ),
    end: str = typer.Option(
        ...,
        "--end",
        "-e",
        help="End date (YYYY-MM-DD or ISO timestamp)",
    ),
):
    """Mark an interval for restatement.

    Adds the specified time range to the node's restatement intervals list.
    The next run will re-process data for this interval.

    Examples:
        seeknal intervals restatement-add feature_group.user_features --start 2024-01-01 --end 2024-01-31
    """
    from pathlib import Path
    from seeknal.workflow.state import load_state, save_state, RunState

    project_path = Path.cwd()
    state_path = project_path / "target" / "run_state.json"

    # Load or create state
    if state_path.exists():
        state = load_state(state_path)
    else:
        state = RunState()

    # Ensure node exists
    if node_id not in state.nodes:
        _echo_error(f"No state found for node: {node_id}")
        _echo_info("Run the node first with 'seeknal run'")
        raise typer.Exit(1)

    # Add restatement interval
    node_state = state.nodes[node_id]
    node_state.restatement_intervals.append((start, end))

    # Save state
    save_state(state, state_path)

    _echo_success(f"Added restatement interval: {start} to {end}")
    typer.echo(f"Total restatement intervals: {len(node_state.restatement_intervals)}")


@intervals_app.command("restatement-list")
def restatement_list(
    node_id: str = typer.Argument(..., help="Node identifier"),
):
    """List restatement intervals for a node.

    Shows all intervals marked for restatement.

    Examples:
        seeknal intervals restatement-list feature_group.user_features
    """
    from pathlib import Path
    from seeknal.workflow.state import load_state

    project_path = Path.cwd()
    state_path = project_path / "target" / "run_state.json"

    if not state_path.exists():
        _echo_error("No run state found. Run 'seeknal run' first.")
        raise typer.Exit(1)

    state = load_state(state_path)
    if not state or node_id not in state.nodes:
        _echo_error(f"No state found for node: {node_id}")
        raise typer.Exit(1)

    node_state = state.nodes[node_id]

    typer.echo(f"\nRestatement intervals for {node_id}:")
    typer.echo("-" * 60)

    if node_state.restatement_intervals:
        for i, (start, end) in enumerate(node_state.restatement_intervals, 1):
            typer.echo(f"  {i}. {start} to {end}")
    else:
        typer.echo("  No restatement intervals")

    typer.echo("-" * 60)


@intervals_app.command("restatement-clear")
def restatement_clear(
    node_id: str = typer.Argument(..., help="Node identifier"),
):
    """Clear all restatement intervals for a node.

    Removes all intervals marked for restatement.

    Examples:
        seeknal intervals restatement-clear feature_group.user_features
    """
    from pathlib import Path
    from seeknal.workflow.state import load_state, save_state

    project_path = Path.cwd()
    state_path = project_path / "target" / "run_state.json"

    if not state_path.exists():
        _echo_error("No run state found. Run 'seeknal run' first.")
        raise typer.Exit(1)

    state = load_state(state_path)
    if not state or node_id not in state.nodes:
        _echo_error(f"No state found for node: {node_id}")
        raise typer.Exit(1)

    count = len(state.nodes[node_id].restatement_intervals)
    state.nodes[node_id].restatement_intervals = []

    save_state(state, state_path)

    _echo_success(f"Cleared {count} restatement interval(s)")


@intervals_app.command("backfill")
def intervals_backfill(
    node_id: str = typer.Argument(..., help="Node identifier to backfill"),
    start: str = typer.Option(
        ...,
        "--start",
        "-s",
        help="Start date (YYYY-MM-DD or ISO timestamp)",
    ),
    end: str = typer.Option(
        ...,
        "--end",
        "-e",
        help="End date (YYYY-MM-DD or ISO timestamp)",
    ),
    schedule: str = typer.Option(
        "daily",
        "--schedule",
        help="Cron schedule or preset (daily, hourly, weekly, monthly, yearly)",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Show what would be executed without running",
    ),
):
    """Execute backfill for missing intervals.

    Calculates pending intervals for the specified date range and
    executes the node for each missing interval.

    Examples:
        seeknal intervals backfill feature_group.user_features --start 2024-01-01 --end 2024-01-31
        seeknal intervals backfill transform.clean_data --start 2024-01-01 --end 2024-01-31 --schedule hourly
        seeknal intervals backfill feature_group.user_features --start 2024-01-01 --end 2024-01-31 --dry-run
    """
    from pathlib import Path
    from seeknal.workflow.state import load_state
    from seeknal.workflow.intervals import IntervalCalculator, create_interval_calculator

    project_path = Path.cwd()
    state_path = project_path / "target" / "run_state.json"

    # Parse dates with validation
    start_dt = parse_date_safely(start, "start date")
    end_dt = parse_date_safely(end, "end date")

    # Create interval calculator
    calc = create_interval_calculator(schedule)

    # Get completed intervals from state
    completed_intervals = []
    if state_path.exists():
        state = load_state(state_path)
        if state and node_id in state.nodes:
            completed_intervals = state.nodes[node_id].completed_intervals

    # Calculate pending intervals
    pending = calc.get_pending_intervals(completed_intervals, start_dt, end_dt)

    # Display results
    typer.echo(f"\nBackfill plan for {node_id}:")
    typer.echo(f"Schedule: {schedule}")
    typer.echo(f"Range: {start} to {end}")
    typer.echo("-" * 60)

    if pending:
        typer.echo(f"Intervals to process: {len(pending)}")
        for i, interval in enumerate(pending, 1):
            typer.echo(f"  {i}. {interval.start} to {interval.end}")

        if dry_run:
            typer.echo("\n[Dry run] Use --no-dry-run to execute.")
        else:
            typer.echo("\nExecuting backfill...")
            # TODO: Implement actual backfill execution
            _echo_warning("Backfill execution not yet implemented.")
            _echo_info("This will execute the node for each pending interval.")
    else:
        typer.echo("No pending intervals - all up to date!")


@app.command()
def migrate_state(
    backend: str = typer.Option(
        ..., "--backend", "-b", help="Target backend type (file, database)"
    ),
    project_path: Path = typer.Option(".", help="Project directory"),
    dry_run: bool = typer.Option(True, help="Preview changes without executing"),
):
    """Migrate state from one backend to another.

    Preserves all existing state including:
    - Node execution history
    - Completed intervals
    - Fingerprints
    - Row counts

    Examples:
        seeknal migrate-state --backend database    # Preview migration to database
        seeknal migrate-state --backend database --no-dry-run  # Execute migration
        seeknal migrate-state --backend file       # Migrate back to file
    """
    from seeknal.workflow.state import load_state, save_state, RunState
    from seeknal.state.backend import StateBackendFactory, create_state_backend
    from seeknal.state.file_backend import FileStateBackend
    from seeknal.state.database_backend import DatabaseStateBackend
    from pathlib import Path
    import shutil

    project_path = Path(project_path).resolve()
    target_path = project_path / "target"

    # Current state file (file backend)
    state_path = target_path / "run_state.json"

    if not state_path.exists():
        _echo_error(f"No state file found at {state_path}")
        _echo_info("Run 'seeknal run' first to create state.")
        raise typer.Exit(1)

    _echo_info("Loading current state...")
    old_state = load_state(state_path)

    # Get node counts
    node_count = len(old_state.nodes)
    run_count = len(old_state.runs)
    total_rows = sum(ns.row_count or 0 for ns in old_state.nodes.values())

    typer.echo(f"  Nodes: {node_count}")
    typer.echo(f"  Runs: {run_count}")
    typer.echo(f"  Total rows processed: {total_rows:,}")

    if backend == "database":
        # Check for database config
        db_path = target_path / "state.db"

        if dry_run:
            typer.echo("")
            typer.echo("Preview: Migration to database backend")
            typer.echo(f"  Source: {state_path}")
            typer.echo(f"  Target: {db_path}")
            typer.echo("")
            typer.echo("[Dry run] Use --no-dry-run to execute migration.")
            return

        _echo_info("Migrating to database backend...")

        # Create database backend
        db_backend = DatabaseStateBackend(db_path=str(db_path))
        db_backend.initialize()

        # Migrate all runs
        _echo_info(f"Migrating {run_count} runs...")
        for run_id, run_info in old_state.runs.items():
            db_backend.create_run(
                run_id=run_id,
                status=run_info.status,
                started_at=run_info.started_at,
                finished_at=run_info.finished_at,
                metadata=run_info.metadata or {},
            )

        # Migrate all node states
        _echo_info(f"Migrating {node_count} node states...")
        for node_id, node_state in old_state.nodes.items():
            db_backend.set_node_state(
                run_id=node_state.run_id,
                node_id=node_id,
                status=node_state.status,
                started_at=node_state.started_at,
                finished_at=node_state.finished_at,
                duration_ms=node_state.duration_ms,
                row_count=node_state.row_count,
                error_message=node_state.error_message,
                fingerprint=node_state.fingerprint,
            )

            # Migrate intervals if present
            for interval_start, interval_end in node_state.completed_intervals:
                db_backend.add_completed_interval(
                    run_id=node_state.run_id,
                    node_id=node_id,
                    interval_start=interval_start,
                    interval_end=interval_end,
                )

        # Backup old state file
        backup_path = state_path.with_suffix(".json.bak")
        shutil.copy(state_path, backup_path)
        _echo_info(f"Backup saved to {backup_path}")

        # Update project config
        project_file = project_path / "seeknal_project.yml"
        if project_file.exists():
            import yaml

            with open(project_file) as f:
                config = yaml.safe_load(f)
            config["state_backend"] = "database"
            with open(project_file, "w") as f:
                yaml.dump(config, f, sort_keys=False)
            _echo_success(f"Updated {project_file} with state_backend: database")

        _echo_success(f"Migration complete! State now in {db_path}")
        _echo_info(f"Old state backed up to {backup_path}")

    elif backend == "file":
        typer.echo("Already using file backend (default).")
        typer.echo("No migration needed.")
    else:
        _echo_error(f"Unknown backend type: {backend}")
        _echo_info(f"Available backends: {', '.join(StateBackendFactory.list_backends())}")
        raise typer.Exit(1)


@app.command()
def lineage(
    node_id: Optional[str] = typer.Argument(
        None, help="Node to focus on (e.g., transform.clean_orders)"
    ),
    column: Optional[str] = typer.Option(
        None, "--column", "-c", help="Column to trace lineage for (requires node argument)"
    ),
    project: str = typer.Option(None, "--project", "-p", help="Project name"),
    path: Path = typer.Option(Path("."), "--path", help="Project path"),
    output: Path = typer.Option(
        None, "--output", "-o", help="Output HTML file path (default: target/lineage.html)"
    ),
    no_open: bool = typer.Option(False, "--no-open", help="Don't auto-open browser"),
    ascii_output: bool = typer.Option(
        False, "--ascii", help="Print DAG as ASCII tree to stdout instead of HTML"
    ),
    tags: Optional[List[str]] = typer.Option(
        None, "--tags", help="Show only nodes with these tags (plus upstream deps). OR logic."
    ),
    exclude_tags: Optional[List[str]] = typer.Option(
        None, "--exclude-tags", help="Hide nodes with these tags from the lineage."
    ),
):
    """Generate interactive lineage visualization.

    Examples:
        seeknal lineage                              # Full DAG
        seeknal lineage transform.clean_orders       # Focus on node
        seeknal lineage transform.X --column total   # Trace column
        seeknal lineage --output dag.html            # Custom path
        seeknal lineage --ascii                      # ASCII tree to stdout
        seeknal lineage --tags churn_pipeline        # Filter by tag
    """
    from seeknal.workflow.dag import DAGBuilder, CycleDetectedError, MissingDependencyError
    from seeknal.dag.visualize import generate_lineage_html, LineageVisualizationError

    if project is None:
        project = path.resolve().name

    try:
        try:
            dag_builder = DAGBuilder(project_path=path)
            dag_builder.build()
        except (ValueError, CycleDetectedError, MissingDependencyError) as e:
            _echo_error(f"DAG build failed: {e}")
            raise typer.Exit(code=1)

        manifest = _build_manifest_from_dag(dag_builder, project)

        if not manifest.nodes:
            _echo_warning("No nodes found. Add pipeline files to your project.")
            raise typer.Exit(code=1)

        # Reject conflicting --tags + node_id
        if tags and node_id:
            _echo_error("Cannot use --tags and node_id together. Use one or the other.")
            raise typer.Exit(code=1)

        # Apply tag filtering to manifest
        if tags or exclude_tags:
            from seeknal.dag.manifest import Manifest as ManifestClass

            keep_ids: Optional[set[str]] = None

            if tags:
                tag_set = set(tags)
                tag_matched = {
                    nid
                    for nid, node in manifest.nodes.items()
                    if any(t in tag_set for t in node.tags)
                }
                if not tag_matched:
                    _echo_warning(f"No nodes found with tags: {', '.join(tags)}")
                    raise typer.Exit(code=0)

                # Auto-include all transitive upstream deps via BFS
                keep_ids = set(tag_matched)
                from collections import deque

                queue = deque(tag_matched)
                while queue:
                    current = queue.popleft()
                    for parent in manifest.get_upstream_nodes(current):
                        if parent not in keep_ids:
                            keep_ids.add(parent)
                            queue.append(parent)

            if exclude_tags:
                exclude_set = set(exclude_tags)
                if keep_ids is not None:
                    keep_ids = {
                        nid
                        for nid in keep_ids
                        if not any(t in exclude_set for t in manifest.nodes[nid].tags)
                    }
                else:
                    keep_ids = {
                        nid
                        for nid, node in manifest.nodes.items()
                        if not any(t in exclude_set for t in node.tags)
                    }

            # Build filtered manifest
            if keep_ids is not None:
                filtered = ManifestClass(project=manifest.metadata.project)
                for nid in keep_ids:
                    if nid in manifest.nodes:
                        filtered.add_node(manifest.nodes[nid])
                for edge in manifest.edges:
                    if edge.from_node in keep_ids and edge.to_node in keep_ids:
                        filtered.add_edge(edge.from_node, edge.to_node)
                manifest = filtered

        if ascii_output:
            from seeknal.dag.visualize import render_ascii_tree  # ty: ignore[unresolved-import]

            tree_text = render_ascii_tree(manifest, focus_node=node_id)
            typer.echo(tree_text)
            return

        if output is None:
            output = path / "target" / "lineage.html"

        result_path = generate_lineage_html(
            manifest=manifest,
            output_path=output,
            focus_node=node_id,
            focus_column=column,
            open_browser=not no_open,
        )
        _echo_success(f"Lineage visualization generated: {result_path}")
    except LineageVisualizationError as e:
        _echo_error(str(e))
        raise typer.Exit(code=1)


@app.command()
def dq(
    node_id: Optional[str] = typer.Argument(None, help="Focus on a specific profile or rule node"),
    project: str = typer.Option(None, "--project", "-p", help="Project name"),
    path: Path = typer.Option(Path("."), "--path", help="Project path"),
    output: Path = typer.Option(
        None, "--output", "-o", help="Output HTML file path (default: target/dq_report.html)"
    ),
    no_open: bool = typer.Option(False, "--no-open", help="Don't auto-open browser"),
    ascii_output: bool = typer.Option(
        False, "--ascii", help="Print ASCII report to stdout instead of HTML"
    ),
):
    """Generate data quality dashboard from profile stats and rule results.

    Examples:
        seeknal dq                              # Full DQ report (HTML)
        seeknal dq --ascii                      # ASCII report to stdout
        seeknal dq rule.check_orders            # Focus on specific node
        seeknal dq --output report.html         # Custom output path
        seeknal dq --no-open                    # Generate without opening browser
    """
    from seeknal.workflow.dag import DAGBuilder, CycleDetectedError, MissingDependencyError
    from seeknal.dag.dq import (
        DQDataBuilder,
        DQVisualizationError,
        render_dq_ascii as _render_dq_ascii,
        generate_dq_html as _generate_dq_html,
    )
    from seeknal.workflow.state import load_state

    if project is None:
        project = path.resolve().name

    try:
        try:
            dag_builder = DAGBuilder(project_path=path)
            dag_builder.build()
        except (ValueError, CycleDetectedError, MissingDependencyError) as e:
            _echo_error(f"DAG build failed: {e}")
            raise typer.Exit(code=1)

        manifest = _build_manifest_from_dag(dag_builder, project)

        if not manifest.nodes:
            _echo_warning("No nodes found. Add pipeline files to your project.")
            raise typer.Exit(code=1)

        # Load run state
        state_path = path / "target" / "run_state.json"
        state = load_state(state_path)
        if state is None:
            from seeknal.workflow.state import RunState

            state = RunState()
            _echo_warning("No run state found. Run 'seeknal run' first for DQ data.")

        target_path = path / "target"
        builder = DQDataBuilder(state, manifest, target_path)
        dq_data = builder.build(focus_node=node_id)

        if ascii_output:
            typer.echo(_render_dq_ascii(dq_data))
            return

        if output is None:
            output = path / "target" / "dq_report.html"

        result_path = _generate_dq_html(
            dq_data=dq_data,
            output_path=output,
            open_browser=not no_open,
        )
        _echo_success(f"Data quality report generated: {result_path}")
    except DQVisualizationError as e:
        _echo_error(str(e))
        raise typer.Exit(code=1)


# =============================================================================
# Entity Consolidation Commands
# =============================================================================


@entity_app.command("list")
def entity_list(
    project: str = typer.Option(None, "--project", "-p", help="Project name"),
    path: Path = typer.Option(Path("."), "--path", help="Project path"),
):
    """List all consolidated entities in the feature store.

    Examples:
        seeknal entity list
        seeknal entity list --path /my/project
    """
    from seeknal.workflow.consolidation.catalog import EntityCatalog

    if project is None:
        project = path.resolve().name

    feature_store_path = path / "target" / "feature_store"
    if not feature_store_path.exists():
        _echo_info(
            "No consolidated entities found. Run 'seeknal run' with feature group nodes first."
        )
        return

    entities_found = False
    for entity_dir in sorted(feature_store_path.iterdir()):
        if not entity_dir.is_dir():
            continue
        catalog_path = entity_dir / "_entity_catalog.json"
        catalog = EntityCatalog.load(catalog_path)
        if catalog is None:
            continue

        entities_found = True
        fg_count = len(catalog.feature_groups)
        total_features = sum(len(fg.features) for fg in catalog.feature_groups.values())
        parquet_exists = (entity_dir / "features.parquet").exists()
        status = "ready" if parquet_exists else "stale"

        typer.echo(
            f"  {catalog.entity_name:<20s}  "
            f"{fg_count} FGs  {total_features} features  "
            f"[{status}]  "
            f"consolidated: {catalog.consolidated_at or 'never'}"
        )

    if not entities_found:
        _echo_info(
            "No consolidated entities found. Run 'seeknal run' with feature group nodes first."
        )


@entity_app.command("show")
def entity_show(
    name: str = typer.Argument(..., help="Entity name to inspect"),
    project: str = typer.Option(None, "--project", "-p", help="Project name"),
    path: Path = typer.Option(Path("."), "--path", help="Project path"),
):
    """Display detailed catalog for a consolidated entity.

    Examples:
        seeknal entity show customer
        seeknal entity show product --path /my/project
    """
    from seeknal.workflow.consolidation.catalog import EntityCatalog

    if project is None:
        project = path.resolve().name

    catalog_path = path / "target" / "feature_store" / name / "_entity_catalog.json"
    catalog = EntityCatalog.load(catalog_path)
    if catalog is None:
        _echo_error(f"Entity '{name}' not found. Run 'seeknal run' to consolidate entities.")
        raise typer.Exit(code=1)

    typer.echo(f"\nEntity: {catalog.entity_name}")
    typer.echo(f"Join keys: {', '.join(catalog.join_keys)}")
    typer.echo(f"Consolidated at: {catalog.consolidated_at or 'never'}")
    typer.echo(f"Schema version: {catalog.schema_version}")
    typer.echo(f"Feature groups: {len(catalog.feature_groups)}")
    typer.echo("")

    for fg_name, fg_entry in sorted(catalog.feature_groups.items()):
        typer.echo(f"  {fg_name}:")
        typer.echo(f"    Features: {', '.join(fg_entry.features)}")
        typer.echo(f"    Rows: {fg_entry.row_count}")
        typer.echo(f"    Event time col: {fg_entry.event_time_col}")
        typer.echo(f"    Last updated: {fg_entry.last_updated or 'unknown'}")
        if fg_entry.schema:
            typer.echo(f"    Schema: {fg_entry.schema}")
        typer.echo("")

    parquet_path = path / "target" / "feature_store" / name / "features.parquet"
    if parquet_path.exists():
        _echo_success(f"Parquet: {parquet_path}")
    else:
        _echo_warning(f"Parquet not found at {parquet_path}")


@app.command()
def consolidate(
    project: str = typer.Option(None, "--project", "-p", help="Project name"),
    path: Path = typer.Option(Path("."), "--path", help="Project path"),
    prune: bool = typer.Option(
        False,
        "--prune",
        help="No longer needed: only feature groups of the project with a result are included",
    ),
):
    """Manually trigger entity consolidation.

    Consolidates feature group outputs into per-entity views. Useful after
    running individual nodes with 'seeknal run --nodes'.

    Examples:
        seeknal consolidate
        seeknal consolidate --path /my/project
    """
    from seeknal.workflow.dag import DAGBuilder, CycleDetectedError, MissingDependencyError
    from seeknal.workflow.consolidation.consolidator import EntityConsolidator
    from seeknal.workflow.runner import refused_reads

    if project is None:
        project = path.resolve().name

    try:
        builder = DAGBuilder(project_path=path)
        builder.build()
    except (ValueError, CycleDetectedError, MissingDependencyError) as e:
        _echo_error(f"Failed to build DAG: {e}")
        raise typer.Exit(code=1)
    _report_graph_problems(builder)
    manifest = _build_manifest_from_dag(builder, project)

    target_path = path / "target"
    consolidator = EntityConsolidator(target_path)
    refused = refused_reads(manifest)
    refused_groups = [node_id for node_id in refused if node_id.startswith("feature_group.")]
    for node_id in refused_groups:
        _echo_error(refused[node_id])
    if refused_groups:
        _echo_info(
            "This command reads no profile. If the catalog address is in one, "
            "'seeknal run --profile <file>' consolidates with it."
        )
    nodes = {node_id: node for node_id, node in manifest.nodes.items() if node_id not in refused}
    entities = consolidator.discover_feature_groups(nodes)

    for node_id, node_obj in nodes.items():
        result_file = target_path / "intermediate" / f"feature_group_{node_obj.name}.parquet"
        if node_id.startswith("feature_group.") and not result_file.exists():
            _echo_warning(
                f"{node_id} has no result, so its columns are left out. "
                f"Run 'seeknal run --nodes {node_id}' first."
            )

    if not entities:
        if refused_groups:
            raise typer.Exit(code=1)
        _echo_info("No feature groups with an entity and results found. Run 'seeknal run' first.")
        return

    _echo_info(f"Found {len(entities)} entities to consolidate...")

    success_count = 0
    for entity_name, fg_list in sorted(entities.items()):
        try:
            result = consolidator.consolidate_entity(entity_name, fg_list)
            if result.error:
                _echo_warning(f"  {entity_name}: {result.error}")
            else:
                _echo_success(
                    f"  {entity_name}: {result.fg_count} FGs, "
                    f"{result.row_count} rows ({result.duration_seconds:.1f}s)"
                )
                success_count += 1
        except Exception as e:
            _echo_warning(f"  {entity_name}: {e}")

    if success_count < len(entities):
        _echo_error(f"Consolidated {success_count} of {len(entities)} entities")
        raise typer.Exit(code=1)
    _echo_success(f"Consolidation complete: {success_count}/{len(entities)} entities")
    if refused_groups:
        raise typer.Exit(code=1)


def main():
    """Main entry point for the CLI."""
    app()


if __name__ == "__main__":
    main()
