<div align="center">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logos/seeknal-mark-dark.svg">
      <source media="(prefers-color-scheme: light)" srcset="docs/assets/logos/seeknal-mark.svg">
      <img src="docs/assets/logos/seeknal-mark-dark.svg" alt="Seeknal" width="96" height="96">
    </picture>
    <h1>Seeknal</h1>
    <p><strong>Transform data with SQL and Python. Build ML features with point-in-time joins. Materialize to PostgreSQL and Iceberg — all from one CLI.</strong></p>
    <p>
        <a href="https://pypi.org/project/seeknal/"><img src="https://img.shields.io/pypi/v/seeknal.svg" alt="PyPI version"></a>
        <a href="https://pypi.org/project/seeknal/"><img src="https://img.shields.io/pypi/pyversions/seeknal.svg" alt="Python versions"></a>
        <a href="LICENSE"><img src="https://img.shields.io/github/license/mta-tech/seeknal.svg" alt="License"></a>
        <a href="https://github.com/mta-tech/seeknal/actions"><img src="https://img.shields.io/github/actions/workflow/status/mta-tech/seeknal/release.yml" alt="CI"></a>
    </p>
</div>

Seeknal is an all-in-one platform for data and AI/ML engineering. Define pipelines in YAML or Python, run them through a safe `draft → dry-run → apply` workflow, and materialize outputs to PostgreSQL and Apache Iceberg simultaneously. Python 3.11.5+ required.

**Seeknal 2.17.0** queries Atlas tables in `seeknal repl` as the signed-in user, sends no
values that Seeknal Ask reads from Atlas tables to an AI model outside your machine by
default, and fails a step whose Iceberg write fails. Once an Atlas address is
set, local runs and the local REPL read only Iceberg catalogs you list as your own.
Seeknal Ask starts again with its default Google provider. If you use neither Atlas nor
Iceberg, your projects need no change ([2.17.0 release notes](docs/releases/2.17.0.md)).

**Seeknal 2.16.1** moves dependencies to versions with fixes for published
security advisories ([2.16.1 release notes](docs/releases/2.16.1.md)).

**Seeknal 2.16.0** runs Seeknal Ask on pydantic-deep 0.5.1 and pydantic-ai 2,
checks step audits in `seeknal run`, runs `--nodes` and `--parallel` as documented
and keeps feature groups in the project. It needs Python 3.11.5 or newer, and some
changes can make an existing project behave differently; read the
[2.16.0 release notes](docs/releases/2.16.0.md) before you upgrade.

It includes the subagent fix of 2.15.5 ([2.15.5 release
notes](docs/releases/2.15.5.md)), the fix of 2.15.4 for `seeknal run` with DuckDB 2
([2.15.4 release notes](docs/releases/2.15.4.md)), the fixes of 2.15.3 for runs where only some
steps changed, which could leave old data in feature groups and environments
([2.15.3 release notes](docs/releases/2.15.3.md)), and the security fixes of
2.15.2, which protect your Atlas login and AI provider keys when you open a
project that someone else made, so we recommend that everyone updates. Seeknal is
not a sandbox: use it only with projects you trust. Read the [2.15.2 release
notes](docs/releases/2.15.2.md) for the limits and stricter settings, and the
[upgrade guide](docs/cli/upgrade.md).

## Quick Start

```bash
pip install seeknal
# Optional, only for distributed Spark execution:
# pip install "seeknal[spark]"

seeknal init --name my_project
seeknal draft --name my_pipeline --type transform
seeknal dry-run
seeknal apply
```

Explore your data interactively or search docs from the terminal:

```bash
seeknal repl          # Interactive SQL on pipeline outputs
seeknal docs query    # Search documentation from the CLI
```

```sql
SELECT customer_id, COUNT(*) as order_count
FROM target.my_transform
GROUP BY customer_id;
```

## Key Features

**Dual Pipeline Authoring** — Write pipelines in YAML, Python decorators, or both:

```python
from seeknal.pipeline import source, transform

@source(name="orders", source="csv", table="data/orders.csv")
def orders():
    pass

@transform(name="order_metrics", inputs=["source.orders"])
def order_metrics(ctx):
    df = ctx.ref("source.orders")
    return ctx.duckdb.sql(
        "SELECT customer_id, SUM(amount) as total FROM df GROUP BY customer_id"
    ).df()
```

**Multi-Target Materialization** — Write to PostgreSQL and Iceberg from a single node:

```yaml
materializations:
  - type: postgresql
    connection: local_pg
    table: analytics.my_table
    mode: upsert_by_key
    unique_keys: [id]
  - type: iceberg
    table: atlas.namespace.my_table
    warehouse: silver   # optional; each target writes to its own warehouse
```

**Environment Management** — Isolated namespaces with per-environment profiles:

```bash
seeknal env plan dev --profile profiles-dev.yml
seeknal env apply dev
seeknal run --env dev
```

**Feature Store** — Define ML features in YAML or Python with entity keys, point-in-time joins, and automatic versioning. Supports offline (batch) and online (real-time) serving.

```yaml
# seeknal/feature_groups/customer_features.yml
kind: feature_group
name: customer_features
entity:
  name: customer
  join_keys: ["customer_id"]
materialization:
  event_time_col: latest_order_date
  offline: { enabled: true, format: parquet }
  online: { enabled: false, ttl: 7d }
features:
  total_orders: { dtype: integer }
  total_spent: { dtype: float }
  avg_order_value: { dtype: float }
inputs:
  - ref: transform.customer_orders
```

```python
# Or use Python decorators
@feature_group(name="customer_rfm", entity="customer")
def customer_rfm(ctx):
    df = ctx.ref("transform.clean_transactions")
    return ctx.duckdb.sql("""
        SELECT CustomerID, COUNT(DISTINCT InvoiceNo) as frequency,
               SUM(TotalAmount) as monetary_value
        FROM df GROUP BY CustomerID
    """).df()
```

```bash
seeknal entity list                           # Cross-feature-group consolidation
seeknal entity show customer                  # Inspect entity schema and feature groups
```

**Interactive SQL REPL** — Auto-registers parquets, PostgreSQL, and Iceberg sources at startup. Query pipeline outputs, explore data, iterate on SQL — all without leaving the terminal.

**AI-Powered Thinking Partner** — `seeknal ask chat` is your collaborative partner for data work. The agent uses thin tools for fast data access and fat skills for multi-step workflows like report generation, pipeline building, database analysis, and data profiling — all loaded on demand to keep responses fast:

```bash
seeknal ask chat                        # Start a brainstorm / build session (interactive TUI)
seeknal ask "What are the top 5 customers by revenue?"  # Quick one-shot question
seeknal ask report "customer analysis"  # Generate interactive HTML dashboard
seeknal ask test --project . --sql-only # Validate project prompt-to-SQL tests
seeknal ask chat --web                  # Enable web search for benchmarks
```

`seeknal ask chat` launches an interactive terminal UI (Bun + React + Ink) with streaming tokens, tool visualization, and arrow-key `ask_user` picker for approval gates. The TUI is bundled inside the wheel; end users do not need Bun or Node. One-shot (`seeknal ask "..."`) and report (`seeknal ask report`) commands use Python-only rendering with no TUI.

Ask it to answer questions against existing read-only databases with `seeknal source connect`, reuse project SQL examples from `seeknal/sql_pairs/`, and validate important questions with executable `seeknal/tests/` QA oracles. Ask it to build a pipeline from scratch, and it will draft a plan, walk you through the design, and wait for your go-ahead before generating code. Publish reports to a self-hosted **Seeknal Report Server** and share them with your team via a URL.

Give Ask a curated business vocabulary by placing an ontology in `context/ontology/`, so terms map to the right tables, columns and joins. Behind the gateway, Ask can hand users a download button for a query result or an existing project `.csv`/`.xlsx` (`upload_to_s3`). Atlas governance is optional: Ask runs without Atlas, and access checks and column masking apply only after you opt in with `ATLAS_GOVERNANCE=enforce` ([details](docs/cli/ask.md#atlas-governance-optional)).

For editable installs (`pip install -e .`), set `SEEKNAL_TUI_BINARY_PATH` to your local TUI build. See `src/seeknal/ask/tui/README.md` for full TypeScript contributing guide and development workflow.

```bash
seeknal report-server start             # Host published reports
seeknal gateway start                   # Expose ask as an API (WebSocket/SSE/REST)
seeknal gateway worker --gateway-url http://gateway:8000 --api-token "$SEEKNAL_API_TOKEN"  # Token-routed Temporal worker
```

Supports Google Gemini (default), OpenAI-compatible providers, Anthropic-compatible providers, and Ollama (local). Use `--provider ollama` for fully local, private analysis.

## Documentation

| | |
|---|---|
| **[Getting Started](docs/index.md)** | Installation, configuration, first pipeline |
| **[CLI Reference](docs/reference/cli.md)** | All commands and flags |
| **[YAML Schema](docs/reference/yaml-schema.md)** | Pipeline YAML reference |
| **[CLI Docs Search](docs/cli/docs.md)** | Search documentation from the terminal (`seeknal docs`) |
| **Tutorials** | [YAML Pipelines](docs/tutorials/yaml-pipeline-tutorial.md) · [Python Pipelines](docs/tutorials/python-pipelines-tutorial.md) · [Mixed](docs/tutorials/mixed-yaml-python-pipelines.md) · [Seeknal Ask Agent](docs/tutorials/seeknal-ask-agent.md) · [Report Exposures](docs/tutorials/report-exposures.md) |
| **Guides** | [Python Pipelines](docs/guides/python-pipelines.md) · [Testing & Audits](docs/guides/testing-and-audits.md) · [Iceberg Materialization](docs/iceberg-materialization.md) · [Training to Serving](docs/guides/training-to-serving.md) |
| **Releases** | [2.17.0 release notes](docs/releases/2.17.0.md) · [2.16.1 release notes](docs/releases/2.16.1.md) · [2.16.0 release notes](docs/releases/2.16.0.md) · [2.15.5 release notes](docs/releases/2.15.5.md) · [2.15.4 release notes](docs/releases/2.15.4.md) · [2.15.3 release notes](docs/releases/2.15.3.md) · [2.15.2 release notes](docs/releases/2.15.2.md) · [2.15.1 release notes](docs/releases/2.15.1.md) · [2.15.0 release notes](docs/releases/2.15.0.md) · [2.14.0 release notes](docs/releases/2.14.0.md) · [2.13.0 release notes](docs/releases/2.13.0.md) · [Upgrade guidance](docs/cli/upgrade.md) · [Conditional Iceberg upsert](docs/cli/iceberg-upsert.md) |
| **Servers** | [Gateway Server](docs/cli/gateway.md) · [Report Server](docs/cli/report-server.md) |
| **Concepts** | [Point-in-Time Joins](docs/concepts/point-in-time-joins.md) · [Virtual Environments](docs/concepts/virtual-environments.md) · [Exposures](docs/concepts/exposures.md) · [Glossary](docs/concepts/glossary.md) |

## Changelog

### 2.17.0 (December 2026)

- `seeknal repl` has an Atlas mode that runs each query in Atlas as the signed-in user.
  It is the default for the interactive REPL once an Atlas portal address is set.
- **Breaking:** once an Atlas address is set or an Atlas login is stored, local runs read
  only Iceberg catalogs you list with `seeknal auth config set --own-iceberg-catalog`.
- **Breaking:** a step fails when its Iceberg write fails, in every write mode. Incomplete
  settings are named in the error.
- **Breaking:** the tools of Seeknal Ask send no values that they read from Atlas
  tables to a model outside your machine unless `ATLAS_ASK_EGRESS_TIER` allows it.
  Results already stored in the project are not covered.
- Seeknal Ask starts again with its default Google provider, and custom
  OpenAI-compatible endpoints use Chat Completions again. See the
  [2.17.0 release notes](docs/releases/2.17.0.md) for every change that can affect a
  project, and the [upgrade guide](docs/cli/upgrade.md).

### 2.16.1 (December 2026)

- Dependencies move to versions with fixes for published security advisories:
  anyio, certifi, tornado, opentelemetry-api, bracex and black. See the
  [2.16.1 release notes](docs/releases/2.16.1.md).

### 2.16.0 (December 2026)

- Seeknal Ask runs on pydantic-deep 0.5.1 and pydantic-ai 2. Seeknal now needs
  Python 3.11.5 or newer. Chats saved with 2.15 resume.
- `seeknal run` checks step audits, `--nodes` runs only the named nodes (add
  `--with-downstream` for the ones after them), `--parallel` no longer hangs, and
  feature groups are stored in the project's `target/offline_store/`.
- Python steps take `run_timeout=`; Atlas rules in `seeknal run` refuse only Atlas
  tables; experimental remote runs behind `SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1`. See
  the [2.16.0 release notes](docs/releases/2.16.0.md).

### 2.15.5 (December 2026)

- The subagents of `seeknal ask chat` work again on a new install. They stopped with
  a `read_memory` tool name conflict. See the
  [2.15.5 release notes](docs/releases/2.15.5.md).

### 2.15.4 (December 2026)

- With DuckDB 2, `seeknal run` no longer stops when a second-order aggregation and
  a feature group read the same aggregation. See the
  [2.15.4 release notes](docs/releases/2.15.4.md).
- `seeknal ask chat` no longer prints a pydantic-ai usage warning or, without a
  cost budget, an unknown-model-price warning on every turn.

### 2.15.3 (December 2026)

- A step that runs alone reads the stored results of the steps before it: for
  transforms that name another transform, and for feature groups, which reported
  success without writing anything.
- `seeknal env apply` uses the newest production results, and
  `--continue-on-error` skips the steps after a failed step.
- `seeknal draft --description` accepts quotes, backslashes and line breaks. See
  the [2.15.3 release notes](docs/releases/2.15.3.md).

### 2.15.2 (December 2026)

- **Security:** a project's `.env` and `profiles.yml` can no longer decide where
  your stored Atlas login or your own AI provider key is sent. Other logins are
  only partly protected, so use Seeknal only with projects you trust.
- `seeknal run --env` and `seeknal env apply` make the Atlas access check.
- **Breaking:** several settings in a project's `.env` are ignored, and some
  project SQL must be a single query. See the
  [2.15.2 release notes](docs/releases/2.15.2.md).
- Advanced Iceberg write modes work with DuckDB 2.0, and `upsert` with several
  unique keys no longer crashes on larger batches.
- `seeknal audit` and `seeknal consolidate` work again.

### 2.15.1 (December 2026)

- **Security:** the report server no longer serves files outside a report
  (`GET /r/<slug>/../..`), validates uploaded tarballs strictly and caps their
  size. **Breaking:** it now requires `SEEKNAL_REPORT_SERVER_KEYS` unless
  `SEEKNAL_REPORT_SERVER_AUTH_MODE=open` is set.
- `exposure type: database` and failed required PostgreSQL materialization
  targets now fail the run instead of succeeding silently.
- Atlas-governed cells (`ATLAS_ASK_MODE` / `ATLAS_RUNTIME_MODE=governed`)
  enforce governance without `ATLAS_GOVERNANCE`.
- Prefect fallback decorators expose `.fn`. See the
  [2.15.1 release notes](docs/releases/2.15.1.md).

### 2.15.0 (December 2026)

- Atlas governance enforcement is opt-in (`ATLAS_GOVERNANCE=enforce` or
  `seeknal auth config set --governance`). **Breaking** for deployments that
  relied on `ATLAS_API_URL` alone. Without the opt-in, Ask does not contact Atlas.
- Ask uses a curated ontology in `context/ontology/`, can upload a project-local
  `.csv`/`.xlsx` with `upload_to_s3(file_path=...)`, and the gateway premises
  worker reads governed Atlas tables through an Ask session.
- PostgreSQL passwords no longer appear in run logs, warnings or errors
  ([#145](https://github.com/mta-tech/seeknal/issues/145)).
- Removes the legacy `atlas-data-platform` commands (`seeknal atlas info`,
  `seeknal atlas api ...`). See the
  [2.15.0 release notes](docs/releases/2.15.0.md).

### 2.14.0 (October 2026)

- Configure per-turn Ask tool-call limits and optional model sampling settings.
- Make HTTP worker event delivery idempotent, persist completion delivery, and
  replay bounded interaction events that were not delivered during streaming.
- Include the dependency and Docker fixes originally planned for 2.13.1, plus
  a CI-equivalent Docker test runner. See the
  [2.14.0 release notes](docs/releases/2.14.0.md) for scope and validation limits.

### 2.13.0 (October 2026)

- Conditional Iceberg upserts with explicit target comparison columns,
  NULL-aware project predicates, an independent insert/skip policy for new
  keys, and skipped-row metrics. Complete incoming rows and unique non-null
  keys remain required; concurrent snapshot changes fail with a conflict.
- Date-anchored backfill templates, templated source paths, and Python
  decorator parameters; `LAKEKEEPER_URI` is canonical with `LAKEKEEPER_URL`
  accepted as a fallback alias.
- Typed empty transform outputs replace stale intermediate files, and
  broker-supplied session paths are contained within their storage directories.
- Bundled CLI topics, including `seeknal docs iceberg-upsert` and
  `seeknal docs upgrade`, work from installed wheels outside a checkout.

See the [release notes](docs/releases/2.13.0.md) for upgrade behavior,
verification evidence, and the unresolved macOS ARM large-batch limitation.

### v2.12.1 (September 2026)

**Iceberg warehouse binding fix** — Iceberg `append`/`overwrite` materializations now always write to the warehouse each node declares.

- **Per-node `warehouse:` honoured**: previously the first warehouse attached in a `seeknal run` captured every later Iceberg write, so silver/gold rows could land in (and overwrite tables in) bronze. Each catalog endpoint + warehouse now gets its own connection alias, and a reused alias is checked before writing.
- **Atomic overwrite**: `mode: overwrite` replaces rows in one transaction; if the new data fails to insert (e.g. a schema mismatch), the previous rows are kept instead of the table being left empty.
- **Clearer logs**: every Iceberg write logs its target warehouse (`Iceberg target: warehouse=… table=…`).
- `upsert` and `insert_overwrite` were not affected.
- **Works without Spark out of the box**: a default install (no `seeknal[spark]` extra) runs pipelines with sources, transforms, feature groups and rules; Spark-only commands explain how to install the extra.
- **Feature-store Iceberg fix**: `OfflineStore` Iceberg writes/deletes no longer fail with `AttributeError`.
- **Safer run selection**: `--full` can no longer be combined with `--tags`/`--nodes`/`--types` (it silently ran everything), and `--tags` lists the upstream nodes it adds.
- Dependencies: `duckdb>=1.4.4` (pandas 3 support), `sqlmodel<0.0.45`.

### v2.9.1 (April 2026)

**HTTP-only Ask worker mode** — Adds a gateway-routed worker topology where workers only need outbound HTTP(S) to Seeknal Gateway or a compatible kc-service gateway.

- **HTTP worker transport**: `seeknal gateway worker --transport http` long-polls gateway work-stream endpoints, runs Ask locally near the data, and posts streaming events plus completion back over HTTP.
- **Gateway broker mode**: `seeknal gateway start --temporal --worker-transport http` and `seeknal gateway backend --worker-transport http` keep Temporal routing inside the gateway while external workers avoid Temporal credentials/network access.
- **Token-routed runtime config**: token records can advertise `worker_transport: http`; workers still bootstrap from `SEEKNAL_GATEWAY_URL` + `SEEKNAL_API_TOKEN`.
- **Worker reliability fixes**: project `.env` is loaded in worker mode, gateway polling retries transient connection failures, and Temporal activities heartbeat while waiting for HTTP workers.
- **pydantic-deep compatibility**: skips unsupported `stuck_loop_detection` passthrough on current runtime versions while preserving config compatibility in tests/mocks.

### v2.9.0 (April 2026)

**Read-only Ask source harness + project SQL QA** — Adds a TUI-first workflow for users who already have analytical tables in a database and want Seeknal Ask to answer business questions without building a pipeline.

- **Connected-source registry**: `seeknal source connect/status/inspect/sync/test` writes `seeknal_agent.yml`, generates `.seeknal/context/sources/` metadata, and verifies read-only database attachments.
- **SQL pairs for context**: `seeknal/sql_pairs/*.yml` stores prompt-to-SQL examples the Ask agent can discover with `list_sql_pairs` / `read_sql_pair`.
- **Ask SQL tests**: `seeknal ask test` runs project-local prompt-to-SQL QA cases from `seeknal/tests/`, including SQL-only oracle checks and agent-answer checks.
- **TUI QA cockpit**: Ask chat can list, read, run, and inspect Ask tests via thin tools over the same test engine.
- **Structured grading**: Ask tests support `assert.compare: dataframe` for markdown/JSON table comparison against expected SQL rows.
- **Init guidance**: `seeknal init` now scaffolds `AGENTS.md`, `CLAUDE.md`, `seeknal/sql_pairs/`, and `seeknal/tests/` for project-local agent conventions.

### v2.8.0 (April 2026)

**OpenAI/Anthropic providers + SQL safety + context files** — Adds two new LLM provider families, execution guards on `execute_sql`, a pre-execution `preview_query` tool, persistent context files, and durable preferences.

- **OpenAI + Anthropic support**: `gpt-4o`, `claude-*`, Azure OpenAI, Together, Groq, vLLM, LM Studio, and any OpenAI-compatible proxy via `SEEKNAL_ASK_OPENAI_BASE_URL` / `SEEKNAL_ASK_ANTHROPIC_BASE_URL`
- **`execute_sql` guards**: rows capped at 500, columns at 50, per-cell length at 200 chars, 50 KB markdown budget — every truncation emits an actionable notice with accurate total row count
- **`preview_query` tool**: four pre-execution safety probes (row count, column count, JOIN fan-out, dry-run reachability) — blocks queries returning ≥100k rows; pure aggregations auto-skip
- **Context files**: `list_context_files` and `write_project_file` tools scan/write `{project}/context/` with path-traversal guards
- **Durable preferences**: `save_preference` appends to `preferences.yml`; preferences are injected into the system prompt on every session

## Install from Source

For development or contributing:

```bash
git clone https://github.com/mta-tech/seeknal.git
cd seeknal
uv venv --python 3.11 && source .venv/bin/activate
uv pip install -e ".[all]"
```

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, code style, testing, and PR guidelines.

## License

Seeknal is [Apache 2.0 licensed](LICENSE).
