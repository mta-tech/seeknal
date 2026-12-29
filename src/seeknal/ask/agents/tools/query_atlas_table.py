"""Governed Atlas query and schema tools for the premises worker."""

from __future__ import annotations

from typing import Any

from seeknal.ask.agents.tools._context import get_tool_context
from seeknal.ask.atlas_governed import (
    AtlasGovernedClient,
    AtlasGovernedError,
    AtlasWorkContext,
    rewrite_workspace_table_id,
    validate_single_select,
)
from seeknal.ask.egress import (
    INJECTION_NOTICE,
    EgressTier,
    detect_instruction_text,
    filter_result,
    tier_outside_governed_pod,
)

_MAX_MARKDOWN_ROWS = 200


def _format_markdown_table(columns: list[dict[str, Any]], rows: list[Any]) -> str:
    if not columns:
        return "(0 columns returned)"
    col_names = [str(c.get("name", "")) for c in columns]
    header = "| " + " | ".join(col_names) + " |"
    sep = "| " + " | ".join("---" for _ in col_names) + " |"
    lines = [header, sep]
    for row in rows[:_MAX_MARKDOWN_ROWS]:
        if isinstance(row, dict):
            vals = [str(row.get(name, "")) for name in col_names]
        elif isinstance(row, (list, tuple)):
            vals = [str(v) for v in row]
        else:
            vals = [str(row)]
        lines.append("| " + " | ".join(v.replace("|", "\\|").replace("\n", " ") for v in vals) + " |")
    if len(rows) > _MAX_MARKDOWN_ROWS:
        lines.append(f"... ({len(rows)} rows total, showing first {_MAX_MARKDOWN_ROWS})")
    return "\n".join(lines)


def query_atlas_table(
    workspace_table_id: str,
    sql: str,
    max_rows: int = 1000,
) -> str:
    """Run one governed read-only SQL SELECT query against an Atlas workspace table.

    Maps ``workspace_table_id`` to its qualified Atlas name and executes through
    Atlas ``POST /api/ask/v1/query`` under the user's scoped Ask session.
    """
    ctx = get_tool_context()
    atlas_ctx: AtlasWorkContext | None = getattr(ctx, "atlas_context", None)
    if atlas_ctx is None:
        raise AtlasGovernedError(
            "atlas_unconfigured",
            "Atlas governed query context is not configured for this request.",
            terminal=True,
        )

    ref = atlas_ctx.lookup(workspace_table_id)
    if ref is None:
        known = ", ".join(t.workspace_table_id for t in atlas_ctx.tables)
        raise ValueError(
            f"Unknown Atlas workspace table '{workspace_table_id}'. "
            f"Available Atlas tables: {known}"
        )

    validated_sql = validate_single_select(sql)
    qualified_sql = rewrite_workspace_table_id(validated_sql, ref)

    tier = getattr(ctx, "atlas_egress_tier", None) or tier_outside_governed_pod()
    if tier == EgressTier.E0:
        return (
            "Query not run: egress tier E0 sends no values from Atlas tables to an AI "
            "provider outside this machine. Use `describe_atlas_table` for columns and "
            "types. An administrator can set ATLAS_ASK_EGRESS_TIER to change this."
        )

    client = AtlasGovernedClient(
        atlas_ctx,
        transport=getattr(ctx, "atlas_transport", None),
    )
    result = client.query(qualified_sql, catalog=ref.catalog, max_rows=max_rows)
    columns = result.get("columns") if isinstance(result.get("columns"), list) else []
    rows = result.get("rows") if isinstance(result.get("rows"), list) else []
    if tier == EgressTier.E3:
        return _format_markdown_table(columns, rows)

    names = [str(c.get("name", "")) for c in columns]
    kept, rows, dropped = filter_result(names, rows, columns, tier)
    text = _format_markdown_table([{"name": name} for name in kept], rows)
    if dropped:
        text += "\n\n" + "\n".join(str(column) for column in dropped)
    if detect_instruction_text(rows):
        text += f"\n\n{INJECTION_NOTICE}"
    return text


def describe_atlas_table(workspace_table_id: str) -> str:
    """Inspect live schema metadata for a governed Atlas workspace table via GET /api/ask/v1/schema."""
    ctx = get_tool_context()
    atlas_ctx: AtlasWorkContext | None = getattr(ctx, "atlas_context", None)
    if atlas_ctx is None:
        raise AtlasGovernedError(
            "atlas_unconfigured",
            "Atlas governed query context is not configured for this request.",
            terminal=True,
        )

    ref = atlas_ctx.lookup(workspace_table_id)
    if ref is None:
        known = ", ".join(t.workspace_table_id for t in atlas_ctx.tables)
        raise ValueError(
            f"Unknown Atlas workspace table '{workspace_table_id}'. "
            f"Available Atlas tables: {known}"
        )

    client = AtlasGovernedClient(
        atlas_ctx,
        transport=getattr(ctx, "atlas_transport", None),
    )
    data = client.schema(catalog=ref.catalog, db=ref.schema, table=ref.table)
    nodes = data.get("nodes") if isinstance(data.get("nodes"), list) else []
    if not nodes:
        cols = [f"- {c.name} ({c.type})" for c in ref.columns]
    else:
        cols = [
            f"- {n.get('name', '')} ({n.get('dataType') or n.get('type') or 'VARCHAR'})"
            for n in nodes
            if isinstance(n, dict)
        ]
    return f"Atlas table `{ref.workspace_table_id}` (`{ref.qualified_name}`):\n" + "\n".join(cols)
