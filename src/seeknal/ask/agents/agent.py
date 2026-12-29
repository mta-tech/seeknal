"""Deep agent for Seeknal Ask.

Uses pydantic-deep (built on pydantic-ai) for planning and auto-summarization.
LLM generates SQL -> execute_sql tool -> hook validates -> error? -> LLM retries.
For complex analyses, the agent decomposes tasks via the planning tool.
"""

import logging
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Optional

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.modules.artifact_discovery.service import ArtifactDiscovery
from seeknal.utils.sql_names import quote_identifier

logger = logging.getLogger(__name__)
_warned_full_mode_tool_limits: set[Path] = set()


class _UnpricedModelFilter(logging.Filter):
    """Drop pydantic-ai-shields' per-turn "failed to resolve price" warning."""

    def filter(self, record: logging.LogRecord) -> bool:
        return "failed to resolve price" not in record.getMessage()


_UNPRICED_MODEL_FILTER = _UnpricedModelFilter()


def _configure_unpriced_model_warning(budget_usd: float | None) -> None:
    """Hide the unknown-price warning unless a cost budget depends on it.

    OpenAI-compatible gateways often serve models with no known price. Without
    a budget that only means the cost is unknown, so warning on every turn is
    noise. With a budget the warning stays: the budget cannot be enforced.

    The logger is shared by the process, so the agent created last decides.
    At worst a session with a budget misses this one warning line.
    """
    shields_logger = logging.getLogger("pydantic_ai_shields.guardrails")
    if budget_usd is None:
        shields_logger.addFilter(_UNPRICED_MODEL_FILTER)
    else:
        shields_logger.removeFilter(_UNPRICED_MODEL_FILTER)


# System prompt is now assembled by prompt_builder.py via create_default_builder().
# This module-level reference is populated for backward compatibility with code
# that imports SYSTEM_PROMPT directly.
def _build_default_prompt() -> str:
    from seeknal.ask.prompt_builder import create_default_builder

    return create_default_builder().build()


SYSTEM_PROMPT: str = _build_default_prompt()


_NO_RESPONSE = "No response generated."

# Ralph Loop: max retries when agent returns tool calls but no final text
_MAX_RALPH_RETRIES = 3

# Diminishing returns: if this many consecutive retries produce fewer than
# _LOW_OUTPUT_THRESHOLD chars each, stop the Ralph Loop early.
_LOW_OUTPUT_RETRIES = 3
_LOW_OUTPUT_THRESHOLD = 500

_DIMINISHING_RETURNS_MSG = (
    "I explored the data but couldn't produce a definitive answer. "
    "Please try rephrasing your question or breaking it into smaller parts."
)


def _effective_toolset_mode(configured_mode: str, governed_ontology: bool) -> str:
    return "analysis" if governed_ontology else configured_mode


def _ontology_context_toolsets(ontology_configured: bool, ontology_access, governed: bool = False):
    """Return ontology-specific dynamic context toolsets when configured.

    A governed cell gets none: their ontology tools are not in GOVERNED_TOOL_NAMES.
    """
    if not ontology_configured or governed:
        return []
    from seeknal.ask.agents.context_toolset import SqlPairPrematchToolset
    from seeknal.ask.agents.ontology_toolset import OntologyPrematchToolset

    return [SqlPairPrematchToolset(), OntologyPrematchToolset(ontology_access)]


def _project_summarization_model(configured: str | None, model_string: str) -> str | None:
    """Return the project's summarization model if its provider is supported.

    The addresses of other providers are not covered by the rules in
    ``seeknal.utils.project_env``, so a project could redirect the user's key.
    """
    from seeknal.ask.agents.providers import openai_prefix

    if not configured:
        return None
    allowed = {"google", "ollama", "openai", "openai-chat", "anthropic"}
    allowed.add(model_string.partition(":")[0])
    provider, separator, name = configured.partition(":")
    if provider == "google-gla":  # the name of this provider before pydantic-ai 2
        provider = "google"
    if provider == "openai":  # the same API as the main model
        provider = openai_prefix()
    if separator and provider in allowed:
        return f"{provider}:{name}"
    logger.warning(
        "Ignoring agent_harness.auto_summarization.summarization_model: use one of %s",
        ", ".join(f"{name}:<model>" for name in sorted(allowed)),
    )
    return None


# Shipped alongside the package — each subdirectory here is a SKILL.md
# bundle that pydantic-deep's SkillsToolset will auto-discover.
_BUILTIN_SKILLS_DIR = Path(__file__).parent.parent / "builtin_skills"


def _resolve_skill_directories(project_path: Path) -> list[str]:
    """Return the ordered skill search path for the ask agent.

    Built-ins come first so they're always discoverable; project-local
    skills are appended so users can extend or override.
    """
    dirs: list[str] = []
    if _BUILTIN_SKILLS_DIR.exists():
        dirs.append(str(_BUILTIN_SKILLS_DIR))
    dirs.append(str(project_path / "seeknal" / "skills"))
    return dirs


def _build_connected_source_context(
    repl,
    *,
    max_tables: int = 20,
    max_columns: int = 16,
) -> str | None:
    """Return a compact attached-source schema snapshot for analyst mode.

    This is not a separate data pipeline or materialized context-sync step. It
    is a per-session read-only schema hint so the model starts with the same
    basic database awareness a human analyst would get from a catalog browser.
    """
    attached = sorted(getattr(repl, "attached", set()) or [])
    if not attached:
        return None

    lines: list[str] = [
        "## Connected Source Schema Snapshot",
        "",
        "Queryable attached database tables discovered at session start:",
    ]
    tables_seen = 0

    for source_name in attached:
        try:
            sql = f"""
                SELECT table_schema, table_name, table_type
                FROM {quote_identifier(source_name)}.information_schema.tables
                WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
                ORDER BY table_schema, table_name
            """
            _columns, rows = repl.execute_oneshot(sql, limit=max_tables + 1)
        except Exception as exc:  # noqa: BLE001 - prompt context is best-effort
            lines.append(f"- {source_name}: schema discovery failed ({exc})")
            continue

        for schema, table, table_type in rows:
            if tables_seen >= max_tables:
                lines.append(f"- ... ({max_tables} table context limit reached)")
                return "\n".join(lines)

            qualified = f"{source_name}.{schema}.{table}"
            tables_seen += 1
            lines.append(f"- `{qualified}` ({table_type or 'table'})")

            try:
                col_sql = f"""
                    SELECT column_name, data_type
                    FROM {quote_identifier(source_name)}.information_schema.columns
                    WHERE table_schema = '{str(schema).replace("'", "''")}'
                      AND table_name = '{str(table).replace("'", "''")}'
                    ORDER BY ordinal_position
                """
                _col_headers, col_rows = repl.execute_oneshot(
                    col_sql,
                    limit=max_columns + 1,
                )
            except Exception:  # noqa: BLE001 - skip per-table detail on failure
                continue

            rendered_cols = [
                f"{col_name} {data_type}"
                for col_name, data_type in col_rows[:max_columns]
            ]
            if rendered_cols:
                suffix = " ..." if len(col_rows) > max_columns else ""
                lines.append(f"  columns: {', '.join(rendered_cols)}{suffix}")

    if tables_seen == 0:
        return None
    return "\n".join(lines)


def _build_generated_source_context_index(
    project_path: Path,
    *,
    max_files: int = 60,
) -> str | None:
    """Return a compact index of generated source-context files."""
    root = project_path / ".seeknal" / "context" / "sources"
    if not root.exists():
        return None

    supported = {".md", ".yml", ".yaml", ".jsonl", ".txt"}
    priority = {
        "SOURCE.md": 0,
        "relationships.md": 1,
        "overview.md": 2,
        "columns.md": 3,
        "profiling.md": 4,
        "preview.md": 5,
    }
    files = [
        path
        for path in root.rglob("*")
        if path.is_file() and path.suffix.lower() in supported
    ]
    if not files:
        return None

    files.sort(key=lambda p: (priority.get(p.name, 9), p.relative_to(root).as_posix()))
    lines = [
        "## Generated Source Context Index",
        "",
        "Use these files before ad-hoc schema probing when answering connected-source questions:",
    ]
    for path in files[:max_files]:
        rel = path.relative_to(root).as_posix()
        lines.append(f"- `{rel}`")
    if len(files) > max_files:
        lines.append(
            f"- ... {len(files) - max_files} more files; use `list_source_context` to narrow"
        )
    return "\n".join(lines)


def create_agent(
    project_path: Path,
    provider: Optional[str] = None,
    model: Optional[str] = None,
    api_key: Optional[str] = None,
    style: Optional[str] = None,
    budget: Optional[float] = None,
    include_web: bool = False,
    environment: str = "interactive",
    model_settings: Optional[dict] = None,
    ontology_access_token: str | None = None,
    ontology_catalogs: Mapping[str, str] | None = None,
    atlas_context: object | None = None,
    atlas_transport: object | None = None,
):
    """Create a Seeknal Ask agent.

    Args:
        project_path: Path to the seeknal project root.
        provider: LLM provider ("google" or "ollama").
        model: Model name override.
        api_key: API key override.
        style: Output style name (concise, explanatory, formal, conversational).
        budget: Max USD budget for the session (None = unlimited).
        include_web: Enable web search/fetch tools.
        environment: Execution environment — "interactive" (TTY), "gateway"
            (API/SSE), "telegram", or "exposure" (headless report re-run).
        model_settings: Optional dict of LLM sampling overrides (e.g.
            ``{"temperature": 0.0}``). When ``None``, falls back to
            ``agent_harness.model_settings`` in ``seeknal_agent.yml``; when
            that is also absent, the provider default sampling is used.
        ontology_access_token: Caller-bound Atlas Ask session token for
            governed ontology filtering.
        ontology_catalogs: Trusted source-database to Atlas-catalog mapping.

    Returns:
        A tuple of (agent, deps, message_history, cost_info).
    """
    from pydantic_deep import create_deep_agent, DeepAgentDeps
    from pydantic_deep.features.skills import SkillsToolset, WorkspaceSkillsDirectory
    from seeknal.ask.agents.workspace import ProjectWorkspace

    from seeknal.ask.agents.context_toolset import SeeknaContextToolset
    from seeknal.ask.agents.ontology_toolset import build_ontology_access
    from seeknal.ask.agents.hooks import get_ask_hooks
    from seeknal.ask.agents.providers import get_model_string
    from seeknal.ask.agents.subagents import (
        create_subagent_factory,
        get_subagent_configs,
    )
    from seeknal.ask.agents.tools.ask_user import interactive_ask_user
    from seeknal.ask.agents.tools.toolset import create_ask_toolset
    from seeknal.ask.processors import (
        MicrocompactProcessor,
        SqlResultCompactor,
        ensure_trailing_model_request,
    )
    from seeknal.ask.security import configure_safe_connection
    from seeknal.cli.repl import REPL
    from seeknal.ask.config import (
        load_agent_config,
        get_request_limit,
        get_tool_call_limit,
        get_sql_timeout_seconds,
        get_discovery_cache_ttl_seconds,
        get_background_threshold,
        get_context_budget,
        get_ask_toolset_mode,
        get_request_clarification_enabled,
        get_forecast_enabled,
        get_anomaly_enabled,
        get_upload_to_s3_enabled,
        get_visualize_chart_enabled,
        get_auto_summarization_config,
        get_cost_tracking_config,
        get_hooks_config,
        get_plan_config,
        get_stuck_loop_config,
        get_subagents_config,
        get_teams_config,
        get_model_settings_config,
    )

    # These directories are created before a run has a workspace.
    from seeknal.ask.agents.tools._security import is_restricted_project_path

    for directory in (".seeknal", ".seeknal/plans", ".seeknal/checkpoints"):
        if is_restricted_project_path(project_path / directory, project_path):
            raise PermissionError(f"Restricted Ask directory: {directory}")

    # Load project-level agent config (seeknal_agent.yml)
    agent_config = load_agent_config(project_path)
    # Internal-only prompt helper metadata. The key is deliberately namespaced
    # to avoid conflicting with user-facing seeknal_agent.yml fields.
    agent_config = dict(agent_config)
    agent_config["__project_path"] = str(project_path)
    # Ontology context is opt-in: without a ``context/ontology`` directory no
    # Atlas configuration is read and the agent is built exactly as before.
    ontology_configured = (project_path / "context" / "ontology").exists()
    ontology_access = (
        build_ontology_access(
            agent_config=agent_config,
            environment=environment,
            explicit_token=ontology_access_token,
            explicit_catalogs=ontology_catalogs,
        )
        if ontology_configured
        else None
    )
    governed_ontology = bool(ontology_access is not None and ontology_access.governed)

    from seeknal.ask.egress import EgressTier, tier_outside_governed_pod
    from seeknal.ask.governed import GovernedAskContext, is_governed

    governed_mode = is_governed()
    if governed_mode and atlas_context is not None:
        # query_atlas_table returns rows straight to the model, so it would skip
        # the cell's egress tier (E0-E3) and tool allowlist. Governed cells read
        # Atlas only through the governed execute_sql.
        logger.warning("Ignoring the atlas work-item block: this is a governed Ask cell")
        atlas_context = None
        atlas_transport = None
    atlas_egress_tier = None
    if governed_mode:
        gov_ctx = GovernedAskContext.from_env()
        repl = gov_ctx.repl
    else:
        atlas_egress_tier = tier_outside_governed_pod(
            provider,
            model,
            get_auto_summarization_config(agent_config)["summarization_model"],
        )
        # Create singleton REPL with safe connection. Attached Atlas tables carry no
        # column labels, so only E3 attaches them.
        repl = REPL(
            project_path=project_path,
            skip_history=True,
            atlas_rows=atlas_egress_tier == EgressTier.E3,
        )
        configure_safe_connection(repl.conn)

    # Discover project artifacts for context
    discovery = ArtifactDiscovery(project_path)

    # Set tool context (per-session via ContextVar — safe for concurrent sessions)
    session_id = uuid.uuid4().hex[:8]
    ask_toolset_mode = (
        "analysis"
        if governed_mode
        else _effective_toolset_mode(get_ask_toolset_mode(agent_config), governed_ontology)
    )
    analysis_toolset = ask_toolset_mode == "analysis"

    set_tool_context(
        ToolContext(
            repl=repl,
            artifact_discovery=discovery,
            project_path=project_path,
            session_id=session_id,
            disable_quality_gate=analysis_toolset,
            is_governed=governed_mode,
            atlas_egress_tier=atlas_egress_tier,
        )
    )

    # Set request limit and background threshold on the per-session ToolContext
    # (NOT on module-level globals — avoids race conditions across concurrent sessions)
    from seeknal.ask.agents.tools._context import (
        _resolve_engine_base_url,
        _resolve_storage_presign_url,
        get_tool_context,
    )

    tool_ctx = get_tool_context()
    # Ontology list/read tools are viewer operations. Channel adapters may
    # replace this with their verified caller role. Preserve the established
    # role behavior for projects that do not configure ontology context.
    if ontology_configured:
        tool_ctx.requestor_role = "viewer"
    tool_ctx.request_limit = get_request_limit(agent_config)
    tool_ctx.sql_timeout_seconds = get_sql_timeout_seconds(agent_config)
    from seeknal.ask.config import get_pg_passthrough_enabled, get_read_max_lines

    if governed_mode:
        tool_ctx.pg_passthrough = False
        tool_ctx.iba_engine_url = None
        tool_ctx.iba_engine_api_key = ""
        tool_ctx.iba_storage_presign_url = None
        tool_ctx.iba_storage_api_key = ""
    else:
        tool_ctx.pg_passthrough = get_pg_passthrough_enabled(agent_config)
        import os as _os

        tool_ctx.iba_engine_url = _resolve_engine_base_url()
        tool_ctx.iba_engine_api_key = _os.environ.get("IBA_ENGINE_API_KEY", "")
        tool_ctx.iba_storage_presign_url = _resolve_storage_presign_url()
        tool_ctx.iba_storage_api_key = _os.environ.get("IBA_STORAGE_API_KEY", "")

    tool_ctx.read_max_lines = get_read_max_lines(agent_config)
    tool_ctx.discovery_cache_ttl_seconds = get_discovery_cache_ttl_seconds(agent_config)
    tool_ctx.background_threshold = get_background_threshold(agent_config)
    from seeknal.ask.config import get_sql_pair_mode

    tool_ctx.sql_pair_mode = get_sql_pair_mode(agent_config)
    if analysis_toolset:
        tool_ctx.tool_call_limit = get_tool_call_limit(agent_config)
    elif agent_config.get("tool_call_limit") is not None:
        warning_path = project_path.resolve()
        if warning_path not in _warned_full_mode_tool_limits:
            _warned_full_mode_tool_limits.add(warning_path)
            logger.warning(
                "seeknal_agent.yml sets tool_call_limit=%r but the project is in "
                "full toolset mode; read-only analysis mode is required for the "
                "tool-call ceiling to apply",
                agent_config.get("tool_call_limit"),
            )

    if atlas_context is not None:
        tool_ctx.atlas_context = atlas_context
        tool_ctx.atlas_transport = atlas_transport

    # Build final system prompt via section registry (4-layer architecture)
    from seeknal.ask.prompt_builder import create_default_builder

    builder = create_default_builder()
    instructions = builder.build(environment=environment, config=agent_config)
    if ontology_configured:
        instructions += """

## Ontology context

Use visible ontology hints and the ontology list/read tools before ad-hoc
schema exploration. An authoritative SQL pair takes precedence. Ontology
metadata supplies business meaning, bindings, and joins; it never grants
permission to query a table.
"""
    if analysis_toolset:
        instructions += """

## Read-only connected-source mode

This session is optimized for an existing read-only database source. The
available Seeknal Ask tools are deliberately narrow: `list_tables`,
`describe_table`, `execute_sql`, `preview_query`, generated source-context
read tools, SQL-pair read tools, project-memory tools, and `execute_python`.

- Do not look for pipeline-building, publishing, semantic-artifact, external-write,
  or database-write tools in this mode. The only write tools intentionally
  available are project-local memory tools (`save_preference` and
  `write_project_file`) for explicit user teaching.
- Do not ask the user to correct tool arguments. If a table/query fails, use
  `list_tables`/`describe_table` or the database error suggestion and retry.
- For domain-specific SQL patterns, relationships, profiling, or generated
  table docs, use `list_source_context`/`read_source_context`,
  `list_context_files`/`read_project_file`, and `list_sql_pairs`/
  `execute_sql_pair`/`read_sql_pair` instead of guessing or hardcoding.
- Teach mode: when the user explicitly says "remember", "write this down",
  "save this", "use this from now on", or "save as a SQL pair", persist that
  instruction as project-local memory. Use `save_preference` for one-sentence
  rules; use `write_project_file` under `context/` for longer notes, glossaries,
  join patterns, or `context/sql_pairs/<slug>.yml` reusable SQL examples. Do
  not save secrets, passwords, DSNs, API keys, tokens, or temporary one-off
  instructions.
- When saving a SQL pair, validate the supplied SQL with `preview_query` or
  `execute_sql` when practical, include the prompt/intent/sql/notes fields,
  and tell the user the exact file path.
- For project QA, use `list_ask_tests`/`read_ask_test` and `run_ask_test`
  before inventing validation logic. Ask tests are executable QA oracles;
  SQL pairs are examples for steering, not regression tests.
- For business questions over a connected source, prefer the context-first
  path: `list_source_context(query='<business term or table clue>')` and
  `list_sql_pairs(query='<business term>')`, execute the relevant SQL pair
  with `execute_sql_pair(authoritative=true)` only when the pair directly
  matches the full question including grain/filter/dimension, and read the
  relevant `SOURCE.md`,
  `relationships.md`, `columns.md`, `profiling.md`, context note, or SQL pair,
  then use `list_tables`/`describe_table` only for gaps or verification. Do not
  brute-force unrelated tables when generated or user-taught context already
  narrows the surface.
- Treat project-owned SQL pairs as trusted examples. They are authoritative
  final answers only for exact/direct matches. If the user adds a different
  grain, dimension, filter, ranking, or deeper analysis request, use the pair
  as a template and run adapted SQL instead of answering from the partial pair.
  Reuse successful query results instead of rerunning the same or near-identical
  SQL.
- Broad executive prompts such as "apa yang perlu diperhatikan?", "what should
  I watch?", or "where should we focus?" are requests for insights, not setup.
  Act like a principal data analyst: run a few small evidence queries across
  relevant lenses and answer with priorities, anomalies, risks, opportunities,
  and next checks. Do not make the final answer a catalog of tables, SQL pairs,
  filters, or developer instructions.
- DuckDB dialect: use `col ILIKE '%text%'`, not `ILIKE(col, '%text%')`.
  For text dimensions that may contain blanks, normalize with
  `NULLIF(TRIM(CAST(col AS VARCHAR)), '')` before `COALESCE`, grouping, or
  labeling.
- Treat opaque coded dimensions as codes unless a data dictionary, source
  context file, or query result provides the mapping. Do not infer human labels
  for numeric/string codes from general domain knowledge; answer with
  `code=<value>` and note that the label mapping was not found. A code label
  is valid only when the dictionary category/source matches the exact field
  being analyzed; do not reuse labels from another category that happens to
  share the same code value.
- If a tool reports a terminal/unavailable dependency, do not retry the same
  failed tool path. Fall back to a text/table answer using the evidence already
  collected.
- Keep read-only business answers bounded: after roughly 12-20 useful discovery/
  SQL/Python tool calls, stop exploring and answer with caveats. Do not create
  charts or run Python unless the user asks for modeling/visualization or SQL
  cannot express the needed analysis. A request for a "trend" is a table/text
  analysis request, not an implicit chart request; do not announce or attempt a
  visualization unless the user explicitly asks for a chart, plot, dashboard,
  report, or visual.
- After a tool result, answer in natural language with concrete values. Do not
  output raw JSON tool-call text as the final answer.
- For direct tool-call requests, copy the supplied SQL/table/code exactly
  unless the tool error proves it needs correction.
"""
        if environment != "interactive":
            instructions += """

## Headless read-only channel

The interactive `ask_user` menu is not available in gateway, telegram, or
exposure mode; do not call `ask_user`. When a `request_clarification` tool is
present in your toolset, use it to present a structured clarification form for
genuinely ambiguous requests; otherwise ask a concise plain-language follow-up
in the final response.
"""
        connected_context = _build_connected_source_context(repl)
        if connected_context:
            instructions += f"\n\n{connected_context}"
        generated_context_index = _build_generated_source_context_index(project_path)
        if generated_context_index:
            instructions += f"\n\n{generated_context_index}"

    # Inject persistent user preferences from preferences.yml (if present)
    # so they carry across sessions. See save_preference tool for writes.
    from seeknal.ask.agents.tools.save_preference import load_preferences

    _prefs = load_preferences(project_path)
    if _prefs:
        _pref_block = (
            "\n\n## User preferences (persistent)\n\n"
            + "\n".join(f"- {p}" for p in _prefs)
            + (
                "\n\nThese were saved via save_preference in earlier sessions. "
                "Apply them unless the user overrides in this session."
            )
        )
        instructions = instructions + _pref_block

    if atlas_context is not None:
        from seeknal.ask.atlas_governed import build_atlas_instructions

        instructions = instructions + build_atlas_instructions(atlas_context)

    # Resolve model string
    model_string = get_model_string(provider=provider, model=model, api_key=api_key)

    # Build toolsets: ask tools + dynamic project context injection
    context_budget = get_context_budget(agent_config)
    context_toolset = SeeknaContextToolset(discovery, context_budget=context_budget)
    toolsets_list = [
        create_ask_toolset(
            mode=ask_toolset_mode,
            governed=governed_mode,
            include_ask_user=(environment == "interactive"),
            include_request_clarification=(
                environment in ("gateway", "telegram")
                and get_request_clarification_enabled(agent_config)
            ),
            include_forecast=(
                environment in ("gateway", "telegram")
                and get_forecast_enabled(agent_config)
            ),
            include_anomaly=(
                environment in ("gateway", "telegram")
                and get_anomaly_enabled(agent_config)
            ),
            include_upload_to_s3=(
                environment in ("gateway", "telegram")
                and get_upload_to_s3_enabled(agent_config)
            ),
            include_visualize_chart=(
                environment in ("gateway", "telegram")
                and get_visualize_chart_enabled(agent_config)
            ),
            restrict_code_execution=governed_ontology,
        ),
        context_toolset,
    ]
    toolsets_list.extend(
        _ontology_context_toolsets(ontology_configured, ontology_access, governed=governed_mode)
    )

    if atlas_context is not None:
        from pydantic_ai.toolsets import FunctionToolset
        from seeknal.ask.agents.tools.query_atlas_table import (
            describe_atlas_table,
            query_atlas_table,
        )

        toolsets_list.append(
            FunctionToolset(
                tools=[query_atlas_table, describe_atlas_table],
                id="seeknal-atlas-governed",
                max_retries=1,
            )
        )

    # Add web tools if requested. Prefers Firecrawl (search + scrape) when
    # FIRECRAWL_API_KEY is set, otherwise falls back to DuckDuckGo search-only.
    # In governed mode, web tools are always disabled.
    if governed_mode:
        include_web = False

    if include_web:
        import os
        from pydantic_ai.toolsets import FunctionToolset

        if os.environ.get("FIRECRAWL_API_KEY"):
            from seeknal.ask.agents.tools.web_firecrawl import web_scrape, web_search

            toolsets_list.append(
                FunctionToolset(
                    tools=[web_search, web_scrape],
                    id="seeknal-web",
                )
            )
        else:
            try:
                from pydantic_ai.common_tools.duckduckgo import duckduckgo_search_tool

                toolsets_list.append(
                    FunctionToolset(
                        tools=[duckduckgo_search_tool()],
                        id="seeknal-web",
                    )
                )
            except ImportError:
                import warnings

                warnings.warn(
                    "Web search requires 'ddgs' package or FIRECRAWL_API_KEY. "
                    "Install with: pip install ddgs"
                )

    # Ensure .seeknal directories exist (checkpoints scoped per session)
    seeknal_dir = project_path / ".seeknal"
    seeknal_dir.mkdir(exist_ok=True)
    (seeknal_dir / "plans").mkdir(exist_ok=True)
    checkpoint_dir = seeknal_dir / "checkpoints" / session_id
    checkpoint_dir.mkdir(parents=True, exist_ok=True)

    # Context files: auto-discover SEEKNAL_ASK.md for user-provided instructions
    context_files = []
    ask_md = project_path / "SEEKNAL_ASK.md"
    if ask_md.exists():
        context_files.append(ask_md.name)

    # Cost tracking callback
    _cost_info = {}

    def _on_cost_update(cost_info):
        _cost_info["latest"] = cost_info

    auto_summary_config = get_auto_summarization_config(agent_config)
    cost_config = get_cost_tracking_config(agent_config)
    hooks_config = get_hooks_config(agent_config)
    if governed_mode:
        # The project file cannot turn off the SQL check in a governed cell.
        hooks_config = {**hooks_config, "enabled": True, "sql_security": True}
    plan_config = get_plan_config(agent_config)
    stuck_loop_config = get_stuck_loop_config(agent_config)
    subagents_config = get_subagents_config(agent_config)
    teams_config = get_teams_config(agent_config)

    def _resolve_auto_bool(value, *, default: bool) -> bool:
        return default if value == "auto" else bool(value)

    auto_summary_enabled = bool(auto_summary_config["enabled"])
    context_manager_enabled = auto_summary_enabled and _resolve_auto_bool(
        auto_summary_config["context_manager"],
        default=not analysis_toolset,
    )
    if governed_mode:
        # Its compact_conversation tool is not in GOVERNED_TOOL_NAMES.
        context_manager_enabled = False

    history_processors = []
    if auto_summary_enabled and auto_summary_config["microcompact"]["enabled"]:
        history_processors.append(
            MicrocompactProcessor(
                keep_recent_turns=(
                    auto_summary_config["microcompact"]["keep_recent_turns_analysis"]
                    if analysis_toolset
                    else auto_summary_config["microcompact"]["keep_recent_turns_full"]
                )
            )
        )
    if auto_summary_enabled and auto_summary_config["sql_result_compactor"]["enabled"]:
        history_processors.append(
            SqlResultCompactor(
                min_chars=(
                    auto_summary_config["sql_result_compactor"]["min_chars_analysis"]
                    if analysis_toolset
                    else auto_summary_config["sql_result_compactor"]["min_chars_full"]
                )
            )
        )

    # Safety net — registered LAST so it runs after every other processor and the
    # context-manager summarizer: guarantee the processed history ends with a
    # ModelRequest so compaction/summarization can never trip pydantic-ai's
    # "Processed history must end with a `ModelRequest`" invariant and crash the
    # turn. No-op on well-formed history.
    history_processors.append(ensure_trailing_model_request)

    plan_enabled = _resolve_auto_bool(
        plan_config["enabled"],
        default=(environment == "interactive" and not analysis_toolset),
    )
    subagents_enabled = _resolve_auto_bool(
        subagents_config["enabled"],
        default=not analysis_toolset,
    )
    if governed_ontology or governed_mode:
        # Project-reading subagents have no caller-filtered ontology boundary,
        # and in a governed cell they would run outside the tool allowlist.
        subagents_enabled = False
    teams_enabled = bool(teams_config["enabled"]) and subagents_enabled
    subagent_configs = (
        get_subagent_configs(
            lineage=subagents_config["lineage_investigator"],
            plan=plan_enabled,
            include_builtin=subagents_config["include_builtin"],
            plans_dir=plan_config["plans_dir"],
        )
        if subagents_enabled
        else []
    )
    cost_tracking_enabled = bool(cost_config["enabled"])
    cost_budget = budget if budget is not None else cost_config["budget_usd"]
    _configure_unpriced_model_warning(cost_budget)
    workspace = ProjectWorkspace(project_path.resolve())
    # Google cannot mix function tools and built-in tools.
    _web_kwargs = {"web_search": False, "web_fetch": False, "thinking": False}
    # LLM sampling overrides (temperature, max_tokens, ...). Priority:
    # explicit caller arg > seeknal_agent.yml agent_harness.model_settings >
    # None (pydantic_deep default: Anthropic cache keys only, provider default
    # sampling) -- identical to pre-MS1 behaviour when both are unset.
    _resolved_model_settings = (
        model_settings
        if model_settings is not None
        else get_model_settings_config(agent_config)
    )
    delegate_options = dict(
        model=model_string,
        context_files=context_files,
        include_memory=not analysis_toolset,
        memory_dir=".seeknal/ask_memory",
        workspace=workspace,
        **_web_kwargs,
    )
    subagent_factory = create_subagent_factory(**delegate_options)
    for subagent_config in subagent_configs:
        subagent_config["agent_factory"] = subagent_factory

    if teams_enabled:
        # Upstream's team factory always enables general filesystem tools.
        # Share the delegation registry but build members with Ask's factory.
        from pydantic_deep.agent import DEFAULT_SUBAGENT_ASK_TIMEOUT_SECONDS
        from pydantic_deep.features.teams import create_team_toolset
        from subagents_pydantic_ai import create_subagent_toolset, get_subagent_system_prompt

        delegates = create_subagent_toolset(
            id="deep-subagents",
            subagents=subagent_configs,
            default_model=model_string,
            include_general_purpose=False,
            max_nesting_depth=1,
            ask_timeout_seconds=DEFAULT_SUBAGENT_ASK_TIMEOUT_SECONDS,
        )
        if subagent_configs:
            # include_subagents is off below, so add the subagent list ourselves.
            instructions += "\n\n" + get_subagent_system_prompt(subagent_configs)
        team = create_team_toolset(
            registry=delegates.registry,
            task_manager=delegates.task_manager,
            subagent_toolset=delegates,
            task_fn=delegates.tools["task"].function,
            agent_factory=subagent_factory,
        )
        toolsets_list.extend([delegates, team])

    # Bundled skills are package files. Project resources go through the
    # project workspace. Skill scripts are not offered.
    directories = [
        path if path == str(_BUILTIN_SKILLS_DIR)
        else WorkspaceSkillsDirectory(path=Path(path).relative_to(project_path).as_posix())
        for path in _resolve_skill_directories(project_path)
    ]
    # A governed cell offers only GOVERNED_TOOL_NAMES; skill tools are not among them.
    if directories and not governed_mode:
        toolsets_list.append(
            SkillsToolset(
                id="deep-skills", directories=directories, exclude_tools=["run_skill_script"],
            )
        )

    # Create pydantic-deep agent with full feature set
    agent = create_deep_agent(
        model=model_string,
        instructions=instructions,
        toolsets=toolsets_list,
        hooks=get_ask_hooks(hooks_config),
        # Connected-source analysis is safer and more user-legible when tool
        # calls are sequential. It lets harness state from an authoritative
        # SQL pair stop follow-up drift before sibling tool calls run, while
        # leaving the full/default Seeknal Ask mode unchanged.
        max_tool_concurrency=1 if analysis_toolset else None,
        workspace=workspace,
        include_monitoring=False,
        include_history_archive=False,  # SessionStore owns history, not a host cwd file.
        include_teams=False,
        include_builtin_subagents=False,
        include_skills=False,
        **_web_kwargs,
        model_settings=_resolved_model_settings,
        context_manager_max_tokens=auto_summary_config["context_manager_max_tokens"],
        summarization_model=_project_summarization_model(
            auto_summary_config["summarization_model"], model_string
        ),
        # Off, as it was in effect with 2.15: saving large results failed there,
        # and pydantic-deep's preview tells the agent to use read_file, which
        # Ask does not have.
        eviction_token_limit=None,
        patch_tool_calls=auto_summary_config["patch_tool_calls"],
        stuck_loop_detection=stuck_loop_config["enabled"],
        # Planning: todo checklist + interactive ask_user via planner subagent
        include_todo=not analysis_toolset,
        # pydantic-deep 0.3 always showed the current todo list in the prompt.
        include_current_todos=not analysis_toolset,
        # Planner is configured above. 0.3.17 would append a duplicate.
        include_plan=False,
        plans_dir=plan_config["plans_dir"],
        # Context management: 3-tier compaction + user context files
        context_manager=context_manager_enabled,
        # Keep zero-cost history compaction active in read-only analysis mode
        # too. Connected-source chats often accumulate many SQL result tables;
        # without compaction, a simple follow-up can resend the full previous
        # exploration transcript and explode token usage. Context-manager,
        # memory, and subagents stay disabled for analysis mode, but these
        # deterministic processors are safe and preserve the final answer plus
        # compact SQL digests for multi-turn continuity.
        history_processors=history_processors,
        context_files=context_files,
        # Memory: persistent schema knowledge across sessions
        include_memory=not analysis_toolset,
        memory_dir=".seeknal/ask_memory",
        # Checkpoints: save/rewind in long chat sessions
        include_checkpoints=not analysis_toolset,
        checkpoint_frequency="every_turn",
        max_checkpoints=20,
        # Cost tracking
        cost_tracking=cost_tracking_enabled,
        cost_budget_usd=cost_budget,
        on_cost_update=_on_cost_update if cost_tracking_enabled else None,
        # Output style
        output_style=style or "concise",
        # Subagents
        include_subagents=subagents_enabled and not teams_enabled,
        subagents=[] if teams_enabled else subagent_configs,
        # Disabled: seeknal has domain-specific alternatives
        include_filesystem=False,
        include_execute=False,
    )

    # Gateway/headless environments have no TTY — pass ask_user=None so the
    # planner subagent auto-selects the recommended option instead of calling
    # input() on a non-TTY stdin (which blocks or raises EOFError).
    _ask_user_cb = interactive_ask_user if environment == "interactive" else None
    deps = DeepAgentDeps(ask_user=_ask_user_cb)
    message_history = []

    return agent, deps, message_history, _cost_info


def compact_history_for_analysis_mode(message_history: list) -> None:
    """Apply deterministic history compaction for read-only analysis sessions.

    pydantic-deep receives the same processors at agent construction time, but
    the Seeknal streaming/gateway harness can call pydantic-ai directly. Run the
    zero-cost processors here as a harness-level guard so multi-turn connected
    database chats do not resend every prior SQL table verbatim.
    """
    if not message_history:
        return
    try:
        from seeknal.ask.agents.tools._context import get_tool_context

        if not getattr(get_tool_context(), "disable_quality_gate", False):
            return
    except RuntimeError:
        return

    from seeknal.ask.processors import (
        MicrocompactProcessor,
        SqlResultCompactor,
        ensure_trailing_model_request,
    )

    compacted = MicrocompactProcessor(keep_recent_turns=1)(message_history)
    compacted = SqlResultCompactor(min_chars=250)(compacted)
    compacted = ensure_trailing_model_request(compacted)
    message_history.clear()
    message_history.extend(compacted)


def ask(
    agent,
    deps,
    message_history: list,
    question: str,
) -> str:
    """Send a question to the agent and get a response (sync).

    Uses the Ralph Loop technique: if the agent ends on tool calls without
    producing a final text response, nudge it to summarize its findings.

    Includes two refinements:
    - **Diminishing returns detection**: if 3+ consecutive retries each
      produce fewer than 500 chars, stop early with a graceful message.
    - **Answer quality gate**: checks the final answer for specific data
      and does one retry if the answer is too vague.

    Args:
        agent: The pydantic-ai Agent.
        deps: DeepAgentDeps instance.
        message_history: Conversation history (mutated in place).
        question: User's natural language question.

    Returns:
        The agent's text response.
    """
    from pydantic_ai.exceptions import UsageLimitExceeded

    try:
        return _ask_with_budget(agent, deps, message_history, question)
    except UsageLimitExceeded as exc:
        return _sync_evidence_fallback(agent, deps, message_history, exc)


def _ask_with_budget(
    agent,
    deps,
    message_history: list,
    question: str,
) -> str:
    """Run the synchronous Ralph/quality loop under the configured budget."""
    from pydantic_ai.usage import RunUsage, UsageLimits
    from seeknal.ask.agents.tools._context import get_tool_context

    # Prefer per-session limits from the tool context; fall back to the
    # ToolContext default (100) when no context is set — typical for unit
    # tests that mock the agent without constructing a full session.
    try:
        ctx = get_tool_context()
        _request_limit = ctx.request_limit
        _tool_call_limit = ctx.tool_call_limit
        ctx.current_question = question
    except RuntimeError:
        _request_limit = 100
        _tool_call_limit = None
    compact_history_for_analysis_mode(message_history)
    _usage_limits = UsageLimits(
        request_limit=_request_limit,
        tool_calls_limit=_tool_call_limit,
    )
    _usage = RunUsage()

    result = agent.run_sync(
        question,
        deps=deps,
        message_history=message_history,
        usage_limits=_usage_limits,
        usage=_usage,
    )
    # Update message history for multi-turn
    message_history.clear()
    message_history.extend(result.all_messages())

    response = result.output or ""
    if response:
        return _quality_gate(
            agent,
            deps,
            message_history,
            response,
            usage=_usage,
        )

    # Ralph Loop: nudge the agent to produce a text summary
    low_output_streak = 0

    for _ in range(_MAX_RALPH_RETRIES):
        result = agent.run_sync(
            "Please summarize your findings from the tool calls above "
            "and provide your analysis as a text response.",
            deps=deps,
            message_history=message_history,
            usage_limits=_usage_limits,
            usage=_usage,
        )
        message_history.clear()
        message_history.extend(result.all_messages())

        response = result.output or ""
        if response:
            return _quality_gate(
                agent,
                deps,
                message_history,
                response,
                usage=_usage,
            )

        # Diminishing returns: track low-output retries
        output_chars = len(response)
        if output_chars < _LOW_OUTPUT_THRESHOLD:
            low_output_streak += 1
        else:
            low_output_streak = 0

        if low_output_streak >= _LOW_OUTPUT_RETRIES:
            return _DIMINISHING_RETURNS_MSG

    return _NO_RESPONSE


def _prepare_evidence_fallback(exc: BaseException) -> tuple[str | None, str, int]:
    """Prepare a shared no-tool prompt, deterministic answer, and request limit."""
    from seeknal.ask.agents.tools._context import (
        build_evidence_synthesis_prompt,
        get_tool_context,
        synthesize_evidence_fallback,
        usage_limit_stop_reason,
    )

    reason = usage_limit_stop_reason(exc)
    try:
        ctx = get_tool_context()
        request_limit = ctx.request_limit
        prompt = build_evidence_synthesis_prompt(reason, allow_chart=False)
        deterministic = synthesize_evidence_fallback(reason)
    except RuntimeError:
        # No session context (unit-test/standalone call): there is no
        # evidence to synthesize, so answer deterministically.
        deterministic = (
            "I am stopping further tool use to keep this answer bounded. "
            f"Stop reason: {reason}."
        )
        return None, deterministic, 100

    return prompt, deterministic, request_limit


def _sync_evidence_fallback(
    agent,
    deps,
    message_history: list,
    exc: BaseException,
) -> str:
    """Answer from evidence with no tools after the per-turn budget is spent."""
    from pydantic_ai.exceptions import UsageLimitExceeded
    from pydantic_ai.usage import UsageLimits

    prompt, deterministic, request_limit = _prepare_evidence_fallback(exc)

    if prompt is None or prompt == deterministic:
        return deterministic

    try:
        result = agent.run_sync(
            prompt,
            deps=deps,
            message_history=message_history,
            usage_limits=UsageLimits(
                request_limit=request_limit,
                tool_calls_limit=0,
            ),
        )
    except UsageLimitExceeded:
        return deterministic

    message_history.clear()
    message_history.extend(result.all_messages())
    return result.output or deterministic


async def _async_evidence_fallback(
    agent,
    deps,
    message_history: list,
    exc: BaseException,
) -> str:
    """Mirror synchronous evidence fallback without nesting an event loop."""
    from pydantic_ai.exceptions import UsageLimitExceeded
    from pydantic_ai.usage import UsageLimits

    prompt, deterministic, request_limit = _prepare_evidence_fallback(exc)
    if prompt is None or prompt == deterministic:
        return deterministic

    try:
        result = await agent.run(
            prompt,
            deps=deps,
            message_history=message_history,
            usage_limits=UsageLimits(
                request_limit=request_limit,
                tool_calls_limit=0,
            ),
        )
    except UsageLimitExceeded:
        return deterministic

    message_history.clear()
    message_history.extend(result.all_messages())
    return result.output or deterministic


def _quality_gate(
    agent,
    deps,
    message_history: list,
    answer: str,
    *,
    usage=None,
) -> str:
    """Check answer quality and retry once if the answer lacks specific data.

    This is output validation — not intent routing. If the answer contains
    numbers or is clearly an explanation, it passes. Otherwise, one retry
    is attempted with guidance to cite data.

    Args:
        agent: The pydantic-ai Agent.
        deps: DeepAgentDeps instance.
        message_history: Conversation history (mutated in place).
        answer: The agent's answer to validate.
        usage: Optional cumulative usage shared by the current user turn.

    Returns:
        The original answer if it passes, or the retry answer (regardless
        of whether the retry passes — no infinite loop).
    """
    from seeknal.ask.agents.tools._context import get_tool_context

    try:
        if getattr(get_tool_context(), "disable_quality_gate", False):
            return answer
    except RuntimeError:
        pass

    from seeknal.ask.agents.quality import check_answer_quality

    passes, reason = check_answer_quality(answer)
    if passes:
        return answer

    # One quality retry with guidance
    from pydantic_ai.usage import UsageLimits

    # Same fallback as `ask()` — support unit tests that mock the agent
    # without constructing a full session + ToolContext.
    try:
        ctx = get_tool_context()
        _request_limit = ctx.request_limit
        _tool_call_limit = ctx.tool_call_limit
    except RuntimeError:
        _request_limit = 100
        _tool_call_limit = None
    result = agent.run_sync(
        reason,
        deps=deps,
        message_history=message_history,
        usage_limits=UsageLimits(
            request_limit=_request_limit,
            tool_calls_limit=_tool_call_limit,
        ),
        usage=usage,
    )
    message_history.clear()
    message_history.extend(result.all_messages())

    retry_answer = result.output or ""
    return retry_answer if retry_answer else answer
