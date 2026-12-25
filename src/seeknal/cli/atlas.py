"""
Seeknal Atlas CLI - Atlas Data Platform integration commands.

This module provides CLI commands for Atlas Data Platform integration,
enabling governance and lineage tracking from the Seeknal command line.
The Atlas platform itself runs as a separate service; these commands only
talk to it over HTTP.

Usage:
    seeknal atlas governance status   Show whether enforcement is active
    seeknal atlas governance check    Check an access decision
    seeknal atlas governance stats    Get governance statistics
    seeknal atlas governance policies List governance policies

    seeknal atlas lineage show <fg>   Show lineage for a feature group
    seeknal atlas lineage publish     Publish lineage to DataHub

Examples:
    # Check governance compliance
    $ seeknal atlas governance stats

    # View feature group lineage
    $ seeknal atlas lineage show user_features
"""

import typer
from typing import Optional
from pathlib import Path
import sys
import os


# Create the Atlas command group
atlas_app = typer.Typer(
    name="atlas",
    help="""Atlas Data Platform integration commands.

Provides access to Atlas governance and lineage capabilities
from the Seeknal CLI.

Commands:
  governance  Data governance operations (policies, access, audit)
  lineage     Lineage tracking and publishing
""",
    add_completion=False,
)

# Sub-groups
governance_app = typer.Typer(
    name="governance",
    help="Data governance operations",
)
atlas_app.add_typer(governance_app, name="governance")

lineage_app = typer.Typer(
    name="lineage",
    help="Lineage tracking and publishing",
)
atlas_app.add_typer(lineage_app, name="lineage")


from seeknal.ui.output import (
    echo_success as _echo_success,
    echo_error as _echo_error,
    echo_warning as _echo_warning,
    echo_info as _echo_info,
)


def _governance_get(path: str, params: dict, host: Optional[str], port: Optional[int]) -> dict:
    """GET a governance route of Atlas with the user's sign-in, or exit with a clear message.

    The address is the configured one (``ATLAS_API_URL`` or ``seeknal auth config set``) and the
    token is ``ATLAS_API_TOKEN`` or the stored login, renewed once after a 401. An address given
    only with ``--host``/``--port`` (a local test server) never receives a token.
    """
    import httpx

    from seeknal.integrations import atlas_governance
    from seeknal.integrations.atlas_client import NOT_LOGGED_IN_HINT, SESSION_EXPIRED_HINT
    from seeknal.integrations.atlas_config import atlas_config

    stored_login = False
    if host is not None or port is not None:
        base, token = f"http://{host or 'localhost'}:{port or 8000}", None
    else:
        base = (os.getenv("ATLAS_API_URL", "").strip() or atlas_config().api_url or "").rstrip("/")
        if not base:
            _echo_error(
                "No Atlas address is set. Run `seeknal auth config set --api-url <url>` "
                "or set ATLAS_API_URL in your shell."
            )
            raise typer.Exit(1)
        token = os.getenv("ATLAS_API_TOKEN")
        if not token:
            token = atlas_governance.user_token_from_credentials()
            stored_login = bool(token)

    def get(bearer: Optional[str]) -> "httpx.Response":
        headers = {"Authorization": f"Bearer {bearer}"} if bearer else {}
        return httpx.get(f"{base}{path}", params=params, headers=headers, timeout=10.0)

    try:
        response = get(token)
        if response.status_code == 401 and stored_login:
            renewed = atlas_governance.refresh_access_token()
            if renewed:
                response = get(renewed)
    except httpx.HTTPError as exc:
        _echo_error(f"Cannot reach Atlas at {base}: {exc}")
        raise typer.Exit(1)

    status = response.status_code
    if status == 401 and (host is not None or port is not None):
        _echo_error(
            "Atlas asks for a sign-in, and Seeknal sends none to an address given with "
            "--host/--port. Leave them out to use the configured Atlas with your login."
        )
    elif status == 401 and token and not stored_login:
        _echo_error("Atlas rejected ATLAS_API_TOKEN. Set a valid token, or unset it to use your login.")
    elif status == 401:
        _echo_error(SESSION_EXPIRED_HINT if token else NOT_LOGGED_IN_HINT)
    elif status == 403:
        _echo_error("Atlas refused this: it needs an Atlas administrator.")
    elif status == 503:
        _echo_error("Atlas cannot answer this right now. Please try again later.")
    elif not 200 <= status < 300:
        _echo_error(f"Atlas answered with an error: HTTP {status}")
    else:
        try:
            return response.json()
        except ValueError:
            _echo_error("Atlas sent an answer that is not JSON.")
    raise typer.Exit(1)


# =============================================================================
# Governance Commands
# =============================================================================


@governance_app.command("stats")
def governance_stats(
    host: Optional[str] = typer.Option(
        None, "--host", "-h",
        help="Host of a local test server (default: the configured Atlas). No sign-in is sent to it."
    ),
    port: Optional[int] = typer.Option(
        None, "--port", "-p",
        help="Port of a local test server (default 8000). No sign-in is sent to it."
    ),
    format: str = typer.Option(
        "table", "--format", "-f",
        help="Output format (table, json)"
    ),
):
    """Get governance statistics from Atlas.

    Shows counts for policies, violations, pending requests,
    and audit events.

    Example:
        seeknal atlas governance stats
    """
    import json

    data = _governance_get("/governance/stats", {}, host, port)
    try:
        if format == "json":
            typer.echo(json.dumps(data, indent=2))
        else:
            typer.echo("")
            typer.echo(typer.style("Governance Statistics", bold=True))
            typer.echo("=" * 40)
            typer.echo(f"  Total Policies:       {data.get('total_policies', 0)}")
            typer.echo(f"  Active Violations:    {data.get('active_violations', 0)}")
            typer.echo(f"  Pending Requests:     {data.get('pending_requests', 0)}")
            typer.echo(f"  Audit Events:         {data.get('audit_events', 0)}")
            typer.echo("")

    except Exception as e:
        _echo_error(f"Error: {e}")
        raise typer.Exit(1)


@governance_app.command("policies")
def governance_policies(
    status: Optional[str] = typer.Option(
        None, "--status", "-s",
        help="Filter by status (active, draft, archived)"
    ),
    policy_type: Optional[str] = typer.Option(
        None, "--type", "-t",
        help="Filter by type (access_control, retention, privacy)"
    ),
    host: Optional[str] = typer.Option(
        None, "--host", "-h",
        help="Host of a local test server (default: the configured Atlas). No sign-in is sent to it."
    ),
    port: Optional[int] = typer.Option(
        None, "--port", "-p",
        help="Port of a local test server (default 8000). No sign-in is sent to it."
    ),
    format: str = typer.Option(
        "table", "--format", "-f",
        help="Output format (table, json)"
    ),
):
    """List governance policies.

    Example:
        seeknal atlas governance policies --status active
    """
    import json
    from tabulate import tabulate

    params = {}
    if status:
        params["status"] = status
    if policy_type:
        params["type"] = policy_type

    data = _governance_get("/governance/policies", params, host, port)
    try:
        policies = data.get("policies", [])

        if format == "json":
            typer.echo(json.dumps(data, indent=2))
        else:
            if not policies:
                _echo_info("No policies found")
                return

            typer.echo("")
            typer.echo(typer.style(f"Governance Policies ({data.get('total', 0)})", bold=True))
            typer.echo("-" * 60)

            headers = ["ID", "Name", "Type", "Status", "Resources"]
            rows = [
                [
                    p.get("id", ""),
                    p.get("name", "")[:30],
                    p.get("type", ""),
                    p.get("status", ""),
                    p.get("resources", 0),
                ]
                for p in policies
            ]

            typer.echo(tabulate(rows, headers=headers, tablefmt="simple"))
            typer.echo("")

    except Exception as e:
        _echo_error(f"Error: {e}")
        raise typer.Exit(1)


@governance_app.command("violations")
def governance_violations(
    severity: Optional[str] = typer.Option(
        None, "--severity", "-s",
        help="Filter by severity (critical, high, medium, low)"
    ),
    status: Optional[str] = typer.Option(
        None, "--status",
        help="Filter by status (open, in_progress, resolved)"
    ),
    host: Optional[str] = typer.Option(
        None, "--host", "-h",
        help="Host of a local test server (default: the configured Atlas). No sign-in is sent to it."
    ),
    port: Optional[int] = typer.Option(
        None, "--port", "-p",
        help="Port of a local test server (default 8000). No sign-in is sent to it."
    ),
    format: str = typer.Option(
        "table", "--format", "-f",
        help="Output format (table, json)"
    ),
):
    """List policy violations.

    Example:
        seeknal atlas governance violations --severity critical
    """
    import json
    from tabulate import tabulate

    params = {}
    if severity:
        params["severity"] = severity
    if status:
        params["status"] = status

    data = _governance_get("/governance/violations", params, host, port)
    try:
        violations = data.get("violations", [])

        if format == "json":
            typer.echo(json.dumps(data, indent=2))
        else:
            if not violations:
                _echo_info("No violations found")
                return

            typer.echo("")
            typer.echo(typer.style(f"Policy Violations ({data.get('total', 0)})", bold=True))
            typer.echo("-" * 70)

            # Color-code severity
            def severity_style(s):
                colors = {
                    "critical": typer.colors.RED,
                    "high": typer.colors.BRIGHT_RED,
                    "medium": typer.colors.YELLOW,
                    "low": typer.colors.GREEN,
                }
                return typer.style(s, fg=colors.get(s, typer.colors.WHITE))

            headers = ["ID", "Severity", "Type", "Resource", "Status"]
            rows = [
                [
                    v.get("id", ""),
                    severity_style(v.get("severity", "")),
                    v.get("type", ""),
                    v.get("resource", "")[:25],
                    v.get("status", ""),
                ]
                for v in violations
            ]

            typer.echo(tabulate(rows, headers=headers, tablefmt="simple"))
            typer.echo("")

    except Exception as e:
        _echo_error(f"Error: {e}")
        raise typer.Exit(1)


@governance_app.command("access-requests")
def governance_access_requests(
    status: Optional[str] = typer.Option(
        None, "--status", "-s",
        help="Filter by status (pending, approved, denied)"
    ),
    host: Optional[str] = typer.Option(
        None, "--host", "-h",
        help="Host of a local test server (default: the configured Atlas). No sign-in is sent to it."
    ),
    port: Optional[int] = typer.Option(
        None, "--port", "-p",
        help="Port of a local test server (default 8000). No sign-in is sent to it."
    ),
    format: str = typer.Option(
        "table", "--format", "-f",
        help="Output format (table, json)"
    ),
):
    """List access requests.

    Example:
        seeknal atlas governance access-requests --status pending
    """
    import json
    from tabulate import tabulate

    params = {}
    if status:
        params["status"] = status

    data = _governance_get("/governance/access-requests", params, host, port)
    try:
        requests = data.get("requests", [])

        if format == "json":
            typer.echo(json.dumps(data, indent=2))
        else:
            if not requests:
                _echo_info("No access requests found")
                return

            typer.echo("")
            typer.echo(typer.style(f"Access Requests ({data.get('total', 0)})", bold=True))
            typer.echo("-" * 70)

            headers = ["ID", "Requester", "Resource", "Access", "Status"]
            rows = [
                [
                    r.get("id", ""),
                    r.get("requester", "")[:20],
                    r.get("resource", "")[:25],
                    r.get("access_type", ""),
                    r.get("status", ""),
                ]
                for r in requests
            ]

            typer.echo(tabulate(rows, headers=headers, tablefmt="simple"))
            typer.echo("")

    except Exception as e:
        _echo_error(f"Error: {e}")
        raise typer.Exit(1)


@governance_app.command("audit-logs")
def governance_audit_logs(
    category: Optional[str] = typer.Option(
        None, "--category", "-c",
        help="Filter by category (access, policy, compliance, system)"
    ),
    limit: int = typer.Option(
        20, "--limit", "-l",
        help="Maximum number of events to show"
    ),
    host: Optional[str] = typer.Option(
        None, "--host", "-h",
        help="Host of a local test server (default: the configured Atlas). No sign-in is sent to it."
    ),
    port: Optional[int] = typer.Option(
        None, "--port", "-p",
        help="Port of a local test server (default 8000). No sign-in is sent to it."
    ),
    format: str = typer.Option(
        "table", "--format", "-f",
        help="Output format (table, json)"
    ),
):
    """View audit logs.

    Example:
        seeknal atlas governance audit-logs --category access --limit 10
    """
    import json
    from tabulate import tabulate

    params = {"limit": limit}
    if category:
        params["category"] = category

    data = _governance_get("/governance/audit-logs", params, host, port)
    try:
        events = data.get("events", [])

        if format == "json":
            typer.echo(json.dumps(data, indent=2))
        else:
            if not events:
                _echo_info("No audit events found")
                return

            typer.echo("")
            typer.echo(typer.style(f"Audit Logs ({data.get('total', 0)} total)", bold=True))
            typer.echo("-" * 80)

            headers = ["Timestamp", "User", "Action", "Category"]
            rows = [
                [
                    e.get("timestamp", "")[:16],
                    e.get("user", "")[:20],
                    e.get("action", "")[:30],
                    e.get("category", ""),
                ]
                for e in events
            ]

            typer.echo(tabulate(rows, headers=headers, tablefmt="simple"))
            typer.echo("")

    except Exception as e:
        _echo_error(f"Error: {e}")
        raise typer.Exit(1)


@governance_app.command("status")
def governance_status():
    """Show whether runtime Atlas governance enforcement is active.

    Enforcement is opt-in: it activates when Atlas is configured (``ATLAS_API_URL``
    or ``seeknal auth config set``) AND ``ATLAS_GOVERNANCE=enforce`` is set (or
    ``seeknal auth config set --governance``). When active, Seeknal delegates
    data-access decisions and column masking to the Atlas backend on every governed
    read — the rules live in Atlas, not in editable local files.

    Example:
        seeknal atlas governance status
    """
    from seeknal.integrations.atlas_governance import (
        create_governance_gate_from_env,
        governance_enabled,
    )

    from seeknal.integrations.atlas_client import AtlasContractError

    try:
        gate = create_governance_gate_from_env()
    except AtlasContractError as exc:
        _echo_error(str(exc))
        raise typer.Exit(1)
    typer.echo("")
    typer.echo(typer.style("Atlas Runtime Governance", bold=True))
    typer.echo("=" * 40)
    if gate is None:
        if not governance_enabled():
            _echo_warning("Inactive — enforcement is not enabled.")
            typer.echo(
                "Reads pass through ungoverned. Set ATLAS_GOVERNANCE=enforce "
                "(or `seeknal auth config set --governance`) to enable enforcement."
            )
        else:
            _echo_warning("Inactive — ATLAS_API_URL is not set.")
            typer.echo("Reads pass through ungoverned. Configure the Atlas API URL to enforce.")
        typer.echo("")
        return
    _echo_success("Active — access decisions delegated to Atlas.")
    typer.echo(f"  Endpoint:  {gate.config.base_url}")
    typer.echo(f"  Token:     {'set' if gate.config.token else '(none)'}")
    typer.echo(f"  Fail mode: {'fail-open' if gate.fail_open else 'fail-closed'}")
    typer.echo("")


@governance_app.command("check")
def governance_check(
    resource: str = typer.Argument(
        ..., help="Resource identifier, e.g. prod.gold.customer"
    ),
    action: str = typer.Option(
        "read", "--action", "-a", help="Action to check (read, write, ...)"
    ),
    actor: Optional[str] = typer.Option(
        None, "--actor", help="Actor (defaults to ATLAS_ACTOR or the current user)"
    ),
):
    """Check the Atlas access decision for a resource (exit 1 if denied).

    Uses the configured Atlas backend (``ATLAS_API_URL``). The exit code is scriptable:
    a non-zero exit means access is denied, so this can gate shell pipelines.

    Example:
        seeknal atlas governance check prod.gold.customer --action read
    """
    from seeknal.integrations.atlas_governance import create_governance_gate_from_env

    gate = create_governance_gate_from_env(require_enabled=False)
    if gate is None:
        _echo_error("Atlas governance is not configured (set ATLAS_API_URL).")
        raise typer.Exit(2)

    decision = gate.check_access(resource=resource, action=action, actor=actor)
    typer.echo("")
    if decision.allowed:
        _echo_success(f"ALLOW  {action} {resource}")
        if decision.masked_columns:
            typer.echo(f"  Masked columns: {', '.join(decision.masked_columns)}")
        typer.echo(f"  Classification: {decision.classification}")
        typer.echo("")
    else:
        _echo_error(f"DENY   {action} {resource}")
        if decision.reason:
            typer.echo(f"  Reason: {decision.reason}")
        typer.echo("")
        raise typer.Exit(1)


# =============================================================================
# Lineage Commands
# =============================================================================


@lineage_app.command("show")
def lineage_show(
    name: str = typer.Argument(..., help="Feature group or entity name"),
    direction: str = typer.Option(
        "both", "--direction", "-d",
        help="Lineage direction (upstream, downstream, both)"
    ),
    depth: int = typer.Option(
        2, "--depth",
        help="Maximum depth of lineage traversal"
    ),
    host: str = typer.Option(
        "localhost", "--host", "-h",
        help="API server host"
    ),
    port: int = typer.Option(
        8000, "--port", "-p",
        help="API server port"
    ),
    format: str = typer.Option(
        "tree", "--format", "-f",
        help="Output format (tree, json)"
    ),
):
    """Show lineage for a dataset, feature group, or entity.

    Reads DataHub-backed upstream/downstream lineage through the Atlas catalog
    (the same source as ``seeknal dataset lineage``). Requires only
    ``ATLAS_API_URL``.

    Example:
        seeknal atlas lineage show user_features --direction upstream
    """
    import json as _json

    # Reuse the proven resolver/reader from the `dataset` command group so this
    # command is a real DataHub-backed reader, not a placeholder.
    from seeknal.cli.dataset import (
        _require_catalog,
        _resolve_dataset,
        _dataset_urn,
        _lineage_nodes,
        _print_lineage,
    )
    from seeknal.integrations.atlas_client import (
        AtlasAuthError,
        AtlasContractError,
    )

    client = _require_catalog()
    resolved = _resolve_dataset(client, name)
    try:
        data = client.lineage(_dataset_urn(resolved))
    except AtlasAuthError as exc:
        _echo_error(str(exc))
        raise typer.Exit(1)
    except AtlasContractError as exc:
        _echo_error(f"Lineage lookup failed: {exc}")
        raise typer.Exit(1)

    upstream = _lineage_nodes(data.get("upstreamLineage") or data.get("upstream"))
    downstream = _lineage_nodes(
        data.get("downstreamLineage") or data.get("downstream")
    )

    if format == "json":
        typer.echo(
            _json.dumps(
                {
                    "dataset": resolved.fqn,
                    "upstream": upstream,
                    "downstream": downstream,
                },
                indent=2,
            )
        )
        return

    _echo_success(f"Lineage for {resolved.fqn}")
    if direction in ("upstream", "both"):
        _print_lineage("upstream", upstream)
    if direction in ("downstream", "both"):
        _print_lineage("downstream", downstream)
    if not upstream and not downstream:
        _echo_info("No lineage recorded in DataHub for this dataset.")


@lineage_app.command("publish")
def lineage_publish(
    pipeline: str = typer.Argument(..., help="Pipeline or flow name"),
    run_id: Optional[str] = typer.Option(
        None, "--run-id", "-r",
        help="Run ID (auto-generated if not provided)"
    ),
    inputs: Optional[str] = typer.Option(
        None, "--inputs", "-i",
        help="Comma-separated list of input datasets"
    ),
    outputs: Optional[str] = typer.Option(
        None, "--outputs", "-o",
        help="Comma-separated list of output datasets"
    ),
    host: str = typer.Option(
        "localhost", "--host", "-h",
        help="API server host"
    ),
    port: int = typer.Option(
        8000, "--port", "-p",
        help="API server port"
    ),
):
    """Publish lineage to DataHub.

    Records the data flow between input and output datasets
    for a given pipeline execution.

    Example:
        seeknal atlas lineage publish transform_orders \\
            --inputs raw.orders,raw.customers \\
            --outputs clean.orders
    """
    if not inputs or not outputs:
        _echo_error("Both --inputs and --outputs are required")
        raise typer.Exit(1)

    import uuid

    from seeknal.integrations.atlas_client import (
        AtlasContractError,
        create_atlas_contract_client_from_env,
    )

    # Route through the contract client (same /api/contracts/lineage/publish
    # path the apply flow uses).
    client = create_atlas_contract_client_from_env()
    if client is None:
        _echo_error("Atlas is not configured (set ATLAS_API_URL).")
        raise typer.Exit(2)

    final_run_id = run_id or str(uuid.uuid4())
    input_list = [i.strip() for i in inputs.split(",") if i.strip()]
    output_list = [o.strip() for o in outputs.split(",") if o.strip()]

    typer.echo(f"Publishing lineage for: {pipeline}")
    typer.echo(f"  Run ID: {final_run_id}")
    typer.echo(f"  Inputs: {input_list}")
    typer.echo(f"  Outputs: {output_list}")
    typer.echo("")

    project = os.getenv("SEEKNAL_PROJECT_NAME") or "seeknal"
    environment = os.getenv("ATLAS_ENVIRONMENT", os.getenv("SEEKNAL_ENV", "dev"))

    def _ref(dataset_name: str) -> dict:
        return {
            "asset_type": "dataset",
            "name": dataset_name,
            "namespace": f"{project}/{environment}/dataset",
            "source_system": "seeknal",
            "source_id": f"dataset:{dataset_name}",
            "metadata": {"pipeline": pipeline, "run_id": final_run_id},
        }

    upstreams = [_ref(name) for name in input_list]
    try:
        for output_name in output_list:
            client.publish_lineage(
                project_name=project,
                environment=environment,
                asset=_ref(output_name),
                upstreams=upstreams,
            )
    except AtlasContractError as exc:
        _echo_error(f"Failed to publish lineage: {exc}")
        raise typer.Exit(1)

    _echo_success("Lineage published successfully")
    typer.echo(f"  Upstream datasets: {len(input_list)}")
    typer.echo(f"  Downstream datasets: {len(output_list)}")


# Export for registration with main CLI
__all__ = ["atlas_app"]
