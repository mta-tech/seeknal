"""Subagent configurations for seeknal ask.

Defines context-isolated subagents that the main agent can delegate to
via the `task()` tool. The main agent decides autonomously when to
delegate — no keyword routing.
"""

from collections.abc import Callable
from typing import Any

from pydantic_ai.toolsets import FunctionToolset

from pydantic_deep.features.plan import (
    PLANNER_DESCRIPTION,
    PLANNER_INSTRUCTIONS,
    create_plan_toolset,
)
from pydantic_deep.types import SubAgentConfig


_PROJECT_TOOLS_NOTE = """

## Your Tools
Use only the tools you are given. Read the project with `search_pipelines`,
`read_pipeline`, `search_project_files` and `read_project_file`. You have no
shell, no web access and no tools that change project files.
"""


def create_pipeline_toolset() -> FunctionToolset:
    """Create a restricted toolset with only pipeline/file reading tools.

    This toolset is used by the lineage investigator subagent — it cannot
    execute SQL or Python, only read pipeline definitions and project files.
    """
    from seeknal.ask.agents.tools.read_pipeline import read_pipeline
    from seeknal.ask.agents.tools.read_project_file import read_project_file
    from seeknal.ask.agents.tools.search_pipelines import search_pipelines
    from seeknal.ask.agents.tools.search_project_files import search_project_files

    return FunctionToolset(
        tools=[search_pipelines, read_pipeline, search_project_files, read_project_file],
        id="seeknal-pipeline",
    )


_LINEAGE_INSTRUCTIONS = """\
You are a data lineage investigator for seeknal data pipelines.

## Your Job
Trace how data flows through seeknal pipeline definitions. Read YAML and
Python pipeline files to understand transformations, then produce a clear
summary of the data lineage.

## Seeknal Pipeline YAML Structure
Pipeline files use this format:
```yaml
kind: source | transform | feature_group
name: <node_name>
description: <what this node does>
inputs:
  - ref: <kind>.<name>      # e.g. source.raw_orders, transform.orders_cleaned
sql: |
  SELECT ... FROM <input_table>
```

Key fields:
- `kind`: node type (source, transform, feature_group)
- `inputs[].ref`: upstream dependencies in `kind.name` format
- `sql`: the DuckDB SQL transformation applied

## Workflow
1. Use `search_pipelines` to find relevant pipeline files by name or content
2. Use `read_pipeline` to read each YAML/Python definition
3. Follow the `inputs[].ref` chain to trace upstream dependencies
4. Summarize the full lineage from source to final output

## Output Format
For each node in the lineage, document:

### <node_name> (<kind>)
- **Inputs**: list upstream refs
- **Transform**: summarize the SQL or logic (what it filters, joins, aggregates)
- **Output**: key columns produced

## Example Output
### orders_cleaned (transform)
- **Inputs**: source.raw_orders
- **Transform**: Filters to status='completed', calculates revenue = amount * quantity
- **Output**: order_id, customer_id, order_date, amount, category, quantity, revenue

### monthly_revenue (transform)
- **Inputs**: transform.orders_cleaned
- **Transform**: Groups by month, aggregates SUM(revenue), COUNT(*), AVG(revenue)
- **Output**: month, total_revenue, total_orders, avg_order_value

## Rules
- Always trace back to the original source(s)
- If a pipeline file is missing, note it and continue with what you have
- Keep summaries concise but complete — focus on WHAT transforms, not HOW SQL works
- If you're unsure about a ref, ask for clarification
"""


_RESEARCH_INSTRUCTIONS = """\
You are a research agent. Investigate the question you are given in the files of
this project and return a clear, detailed answer.

1. Search broadly first, and try other patterns if the first finds nothing.
2. Read the relevant files in full, not just the first match.
3. Combine what you found into a structured answer that names the files.
4. If you cannot find something, say so. Do not guess.
"""


def _lineage_config() -> SubAgentConfig:
    return SubAgentConfig(
        name="lineage_investigator",
        description=(
            "Investigates data lineage by reading pipeline definitions and "
            "project files. Delegate when you need to understand how a table "
            "is produced, trace data flow, or do impact analysis."
        ),
        instructions=_LINEAGE_INSTRUCTIONS,
        toolsets=[create_pipeline_toolset()],
        can_ask_questions=True,
        max_questions=2,
        typical_complexity="complex",
        agent_kwargs={"retries": 5},
    )


def get_subagent_configs(
    *,
    lineage: bool = True,
    plan: bool = False,
    include_builtin: bool = False,
    plans_dir: str = ".seeknal/plans",
) -> list[SubAgentConfig]:
    """Return the configuration of each enabled subagent."""
    configs = [_lineage_config()] if lineage else []
    if plan:
        configs.append(
            SubAgentConfig(
                name="planner",
                description=PLANNER_DESCRIPTION,
                instructions=PLANNER_INSTRUCTIONS,
                toolsets=[
                    create_plan_toolset(plans_dir=plans_dir),
                    create_pipeline_toolset(),
                ],
            )
        )
    if include_builtin:
        configs.append(
            SubAgentConfig(
                name="research",
                description=(
                    "Researches a question across the project's files. Use when the "
                    "answer requires searching or reading several files."
                ),
                instructions=_RESEARCH_INSTRUCTIONS,
                toolsets=[create_pipeline_toolset()],
            )
        )

    # create_subagent_factory already provides memory. A second memory toolset,
    # which the library adds by default, conflicts on read_memory.
    for config in configs:
        config["extra"] = {"memory": False}
    return configs


def create_subagent_factory(
    *, model, context_files, include_memory: bool, memory_dir: str, **kwargs
) -> Callable[[SubAgentConfig], Any]:
    """Return the factory that builds each subagent from its config.

    The library's own factory gives subagents file and shell tools. Seeknal
    subagents, like the main agent, only get the tools in their config.
    """
    from pydantic_deep import create_deep_agent

    def factory(config: SubAgentConfig) -> Any:
        return create_deep_agent(
            model=model,
            instructions=config["instructions"] + _PROJECT_TOOLS_NOTE,
            # Team members are spawned without toolsets; give them the same
            # project read tools as research.
            toolsets=config.get("toolsets") or [create_pipeline_toolset()],
            eviction_token_limit=None,  # As for the main agent.
            include_filesystem=False,
            include_execute=False,
            include_monitoring=False,
            include_subagents=False,
            include_skills=False,
            include_plan=False,
            include_builtin_subagents=False,
            include_memory=include_memory,
            memory_dir=memory_dir,
            context_files=context_files,
            context_manager=False,
            cost_tracking=False,
            **kwargs,
        )

    return factory
