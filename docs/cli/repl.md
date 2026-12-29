---
summary: Start interactive SQL REPL or run one-shot queries
read_when: You want to interactively explore and query your data sources
related:
  - query
  - entity
  - consolidate
---

# seeknal repl

Start an interactive SQL REPL (Read-Eval-Print Loop) for querying data across
multiple sources using DuckDB as a unified query engine. Supports one-shot
queries via `--exec/-e` for scripting and CI integration.

## Synopsis

```bash
seeknal repl [OPTIONS]
```

## Description

The `repl` command launches an interactive SQL shell that allows you to:

- Connect to PostgreSQL, MySQL, SQLite, StarRocks databases
- Query local parquet and CSV files
- Explore schemas and tables
- Run ad-hoc SQL queries
- Execute one-shot queries for scripting

This is useful for data exploration, debugging, and prototyping queries
before adding them to your pipeline.

When launched from a Seeknal project directory (containing `seeknal_project.yml`),
the REPL automatically registers your pipeline data at startup:

1. **Intermediate parquets** from `target/intermediate/` are registered as views
2. **Consolidated entity parquets** from `target/feature_store/` as `entity_{name}` views
3. **PostgreSQL connections** from `profiles.yml` are attached read-only
4. **Iceberg catalogs** from `profiles.yml` are attached via REST API, except one that
   may be an [Atlas catalog](#atlas-catalog)

Each phase runs independently — a PostgreSQL timeout won't prevent parquet
files from being available. A startup banner shows registration counts and
last pipeline run date.

## Options

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--profile` | PATH | None | Path to profiles.yml for connections |
| `--env` | TEXT | None | Load data from a virtual environment instead of production |
| `--exec`, `-e` | TEXT | None | Execute SQL query and exit (non-interactive). Use `-` for stdin |
| `--format`, `-f` | TEXT | `table` | Output format for `--exec`: `table`, `json`, `csv` |
| `--output`, `-o` | PATH | None | Export `--exec` results to file (.csv, .json, .parquet) |
| `--limit` | INT | None | Limit number of result rows for `--exec` |
| `--atlas` | FLAG | off | Query Atlas as the signed-in user ([Atlas mode](#atlas-mode)) |
| `--local`, `--lokal` | FLAG | off | Query local data even when Atlas is set up |

## Examples

### Start the REPL

```bash
seeknal repl
```

### Query a virtual environment

```bash
seeknal repl --env dev
```

### One-shot queries

```bash
# Execute a query and exit
seeknal repl -e "SELECT * FROM source_transactions LIMIT 5"

# Export results as JSON
seeknal repl -e "SELECT * FROM transform_orders_cleaned" --format json

# Export results to CSV file
seeknal repl -e "SELECT * FROM transform_orders_cleaned" --output results.csv

# Export to Parquet
seeknal repl -e "SELECT * FROM transform_orders_cleaned" --output results.parquet

# Limit rows
seeknal repl -e "SELECT * FROM transform_orders_cleaned" --limit 50

# Read SQL from stdin
echo "SELECT COUNT(*) FROM source_transactions" | seeknal repl -e -
cat query.sql | seeknal repl -e -
```

### REPL commands

```
seeknal> .connect mydb                   (saved source)
seeknal> .connect postgres://user:pass@host/db
seeknal> .connect /path/to/data.parquet
seeknal> SELECT * FROM source_transactions LIMIT 10
seeknal> .tables
seeknal> .quit
```

## Auto-Registration and View Naming

When run inside a project directory, the REPL auto-registers pipeline outputs
as DuckDB views. View names use the **type-prefixed** convention matching the
intermediate parquet filenames:

```
{kind}_{name}
```

Examples:

| Pipeline node | REPL view name |
|---------------|----------------|
| `source.transactions` | `source_transactions` |
| `transform.orders_cleaned` | `transform_orders_cleaned` |
| `feature_group.customer_features` | `feature_group_customer_features` |
| `second_order_aggregation.region_metrics` | `second_order_aggregation_region_metrics` |

This prevents collisions between nodes of different types with the same name
(e.g., `source_products` vs `transform_products`).

Consolidated entity views use the `entity_` prefix:

| Entity | REPL view name |
|--------|----------------|
| `customer` | `entity_customer` |

Entity views contain struct-namespaced columns from each feature group.

## Project-Aware Mode

When run inside a project directory, the REPL prints a startup banner and
auto-registers available data sources:

```
Seeknal REPL v2.2.0  |  project: my_project
  parquet views : 5
  entity views  : 1
  pg connections: 2
  iceberg tables: 8
  last run      : 2026-02-20 14:32:01

seeknal>
```

Use `--profile` to point at a specific profiles file if it is not in the
project root or the default location (`~/.seeknal/profiles.yml`):

```bash
seeknal repl --profile ./profiles-dev.yml
```

## Atlas mode

In Atlas mode each statement runs in Atlas as you: Atlas checks your access,
masks and filters rows on the server, limits how many it returns and records the
query. It uses the login from `seeknal auth login`, through the same API that BI
tools use. Your Atlas administrator must allow the `seeknal-cli` client for that API.

```bash
seeknal auth config set --host <atlas-host>   # once
seeknal auth login
seeknal repl                                  # opens in Atlas mode
seeknal repl --atlas -e "SELECT * FROM sales.orders" --format json
```

| Situation | What `seeknal repl` does |
|-----------|--------------------------|
| Atlas not set up | Local data, as without Atlas |
| Set up and signed in | Atlas mode. `.local` (or `.lokal`) switches to local data, `.atlas` back |
| Set up, not signed in or login expired | Says to run `seeknal auth login`; `.local` still works |
| Atlas unreachable or refuses | The query fails. It is not run on local data |
| `--env`, `--profile` or input from a pipe | Local data, unless `--atlas` is given |
| `--exec` | Local data, unless `--atlas` is given |

"Set up" means a portal address in your own settings: `portal_url` saved by
`seeknal auth config set`, or `ATLAS_PORTAL_URL` in your shell. An address in a
project's `.env` is ignored. Without a portal, give the address of the service that
offers the BI query API. `--portal-url` needs `--host` or `--api-url` in the same command,
and the command saves the sign-in settings again, so repeat a custom `--keycloak-issuer`
or `--client-id`:

```bash
seeknal auth config set --host https://<atlas-host> --portal-url https://<address>
```

With `--host https://<atlas-host>` the derived addresses are https too. Atlas mode also
works with an http address, but then your login and the rows travel unencrypted, and it
says so on stderr (not for an address on this machine). An address that contains a user
name or password is refused.

- Read-only, in the SQL dialect of the Atlas query engine, which can differ from DuckDB.
- 1,000 rows unless `--limit` asks for more; at most 10,000. The output says when
  Atlas cut a result off and which columns it masked.
- The numbers of a column have one type: exact decimals for a decimal column, floats for a
  float column. JSON output writes decimals as text, as in local mode.
- Two result columns with the same name are an error. Give each its own name with `AS`.
- `.tables` and `.schema <table>` show only what you may read.
- Nothing is saved to disk unless you pass `--output`. History is kept apart from
  local history and only you can read it.
- Press Ctrl+C to cancel a running query.
- Seeknal Ask has no tool for Atlas mode, and code it runs gets no Atlas address or
  login unless Atlas rows are allowed for the model (see the limit in
  [Outside a governed pod](../ask/governed-mode.md#outside-a-governed-pod)).
- One query cannot join Atlas and local data.

## Atlas Catalog

`seeknal repl` no longer attaches the Atlas warehouse with the service account in
your environment. Read Atlas tables in [Atlas mode](#atlas-mode).

The same holds for the Iceberg catalog in the project's `profiles.yml`. Once an Atlas
address is set or an Atlas login is stored, local mode attaches it only when you listed
it as your own, and otherwise says so at startup:

```bash
seeknal auth config set --own-iceberg-catalog <address>
```

This is the rule of `seeknal run`; see [Atlas datasets](../atlas-dataset-cli.md).
`seeknal source sync`, `seeknal source test` and `seeknal docs generate` follow it too.

Seeknal Ask and `seeknal ask test` attach the Atlas catalog when governance is opted in
(`ATLAS_GOVERNANCE=enforce` or `seeknal auth config set --governance`) and the model may
receive its values; see [governed mode](../ask/governed-mode.md#outside-a-governed-pod).
Merely configuring Atlas never makes them contact it.

## REPL Commands

| Command | Description |
|---------|-------------|
| `.connect <source>` | Connect to a database or file |
| `.tables` | List available tables and views |
| `.sources` | List registered pipeline sources |
| `.schema <table>` | Show table column details |
| `.duckdb` | Switch back to DuckDB query mode |
| `.atlas` | Switch to Atlas mode |
| `.quit` | Exit the REPL |
| `.help` | Show available commands |

## Managing Sources

Sources can be managed separately:

```bash
# Add a source
seeknal source add mydb --url postgres://user:pass@host/db

# List sources
seeknal source list

# Remove a source
seeknal source remove mydb
```

## Supported Data Sources

- PostgreSQL
- MySQL
- SQLite
- StarRocks
- Parquet files
- CSV files
- JSON files

## See Also

- [seeknal query](query.md) - Query metrics from semantic layer
- [seeknal entity](entity.md) - Manage consolidated entities
- [seeknal consolidate](consolidate.md) - Trigger entity consolidation
