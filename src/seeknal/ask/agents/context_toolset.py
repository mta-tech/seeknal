"""Dynamic project context injection via FunctionToolset.

Provides a no-tool toolset that injects seeknal project context (entities,
DAG, intermediates, pipelines) into the agent's system prompt on every turn
via ``get_instructions()``.

Pattern: same as pydantic-deep's ContextToolset — a FunctionToolset subclass
with no tools, only ``get_instructions()``.
"""

from __future__ import annotations

from typing import Any

from pydantic_ai import RunContext
from pydantic_ai.toolsets import FunctionToolset

from seeknal.ask.modules.artifact_discovery.service import ArtifactDiscovery


class SeeknaContextToolset(FunctionToolset[Any]):
    """Toolset that injects seeknal project context into agent system prompt.

    Has no tools — only provides instructions via ``get_instructions()``.
    Calls ``ArtifactDiscovery.get_context_for_prompt()`` to build the context
    string containing entities, DAG, intermediates, and pipelines.
    """

    def __init__(
        self,
        discovery: ArtifactDiscovery,
        context_budget: int = 8000,
    ) -> None:
        """Initialize the context toolset.

        Args:
            discovery: ArtifactDiscovery instance for the current project.
            context_budget: Max characters for context injection (default 8000).
        """
        super().__init__(id="seeknal-context")
        self._discovery = discovery
        self._context_budget = context_budget

    async def get_instructions(self, ctx: RunContext[Any]) -> list[str] | None:
        """Build and return project context for system prompt injection.

        Args:
            ctx: The run context (unused — context comes from ArtifactDiscovery).

        Returns:
            List with formatted project context string, or None if no context.
        """
        context = self._discovery.get_context_for_prompt(
            max_chars=self._context_budget,
        )
        if not context or not context.strip():
            return None
        return [f"## Data Context\n\n{context}"]


class SqlPairPrematchToolset(FunctionToolset[Any]):
    """Inject SQL-pair examples matching the current user question."""

    def __init__(self) -> None:
        super().__init__(id="seeknal-sql-pair-prematch")
        self._key: tuple[str, str] | None = None
        self._block: str | None = None

    async def get_instructions(self, ctx: RunContext[Any]) -> list[str] | None:
        import asyncio

        from seeknal.ask.agents.sql_pair_prematch import (
            prematch_sql_pairs,
            render_prematch_block,
        )
        from seeknal.ask.agents.tools._context import (
            get_tool_context,
            mark_sql_pairs_checked,
        )

        try:
            tool_ctx = get_tool_context()
            question = (tool_ctx.current_question or "").strip()
            if not question:
                return None
            key = (str(tool_ctx.project_path.resolve()), question)
            if key != self._key:
                matches = await asyncio.to_thread(
                    prematch_sql_pairs, tool_ctx.project_path, question
                )
                self._key = key
                self._block = render_prematch_block(matches) if matches else None
            if self._block is None:
                return None
            mark_sql_pairs_checked(tool_ctx)
            return [self._block]
        except Exception:  # noqa: BLE001 - optional prompt context is best-effort
            return None
