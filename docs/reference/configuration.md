# Configuration Reference

This reference documents all configuration options for Seeknal projects. Configuration is managed through YAML files, TOML application settings, and environment variables.

## Overview

Seeknal uses a multi-layered configuration system:

1. **Project configuration** (`seeknal_project.yml`) - Project metadata and settings
2. **Profiles** (`profiles.yml`) - Database connections and engine configuration
3. **Application config** (`config.toml`) - TOML-based runtime settings
4. **Environment variables** - Sensitive credentials and deployment overrides

## Project Configuration (`seeknal_project.yml`)

Created by `seeknal init`. Controls project-level settings and metadata.

### Location

```
<project_root>/seeknal_project.yml
```

### Schema

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `name` | string | Yes | — | Project name (converted to snake_case) |
| `version` | string | No | "1.0.0" | Project version (semantic versioning) |
| `profile` | string | No | "default" | Profile name to use from profiles.yml |
| `config-version` | integer | No | 1 | Configuration schema version |
| `description` | string | No | — | Project description |

### Example

```yaml
name: my_analytics_project
version: 1.0.0
profile: default
config-version: 1
description: Customer analytics and feature engineering
```

### Usage

The project file is automatically loaded when running CLI commands from the project directory. It determines which profile to use and provides project metadata for the feature store.

## Profiles (`profiles.yml`)

Connection settings for databases, data engines, and materialization targets.

### Location

```
<project_root>/profiles.yml
```

**Security Note**: This file is automatically added to `.gitignore` to prevent credential leakage. Never commit it to version control.

### Schema

#### Profile Structure

```yaml
<profile_name>:
  target: <output_name>
  outputs:
    <output_name>:
      type: <engine_type>
      # Engine-specific configuration
```

#### DuckDB Profile

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `type` | string | Yes | — | Must be "duckdb" |
| `path` | string | No | "target/dev.duckdb" | Path to DuckDB database file |
| `threads` | integer | No | 4 | Number of threads for parallel execution |
| `memory_limit` | string | No | "1GB" | Memory limit (e.g., "1GB", "512MB") |

#### Spark Profile

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `type` | string | Yes | — | Must be "spark" |
| `master` | string | No | "local[*]" | Spark master URL |
| `app_name` | string | No | "seeknal" | Spark application name |
| `config` | object | No | {} | Spark configuration properties |

#### PostgreSQL Profile

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `type` | string | Yes | — | Must be "postgresql" |
| `host` | string | Yes | — | Database host |
| `port` | integer | No | 5432 | Database port |
| `database` | string | Yes | — | Database name |
| `user` | string | Yes | — | Database user |
| `password` | string | Yes | — | Database password (use env var) |
| `schema` | string | No | "public" | Default schema |

#### StarRocks Profile

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `type` | string | Yes | — | Must be "starrocks" |
| `host` | string | Yes | — | StarRocks FE host |
| `port` | integer | No | 9030 | Query port |
| `http_port` | integer | No | 8030 | HTTP port |
| `user` | string | Yes | — | Database user |
| `password` | string | Yes | — | Database password (use env var) |
| `database` | string | Yes | — | Database name |

### Example

```yaml
# Development profile
default:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: target/dev.duckdb
      threads: 4
      memory_limit: 1GB

# Production profile with PostgreSQL
production:
  target: prod
  outputs:
    prod:
      type: postgresql
      host: ${POSTGRES_HOST}
      port: 5432
      database: seeknal_prod
      user: ${POSTGRES_USER}
      password: ${POSTGRES_PASSWORD}
      schema: public

# Spark profile
spark_prod:
  target: prod
  outputs:
    prod:
      type: spark
      master: spark://spark-master:7077
      app_name: seeknal-prod
      config:
        spark.executor.memory: 4g
        spark.driver.memory: 2g
        spark.sql.shuffle.partitions: 200

# StarRocks profile
starrocks:
  default:
    type: starrocks
    host: ${STARROCKS_HOST}
    port: 9030
    user: ${STARROCKS_USER}
    password: ${STARROCKS_PASSWORD}
    database: analytics
```

## Materialization Configuration

Iceberg materialization settings for persisting pipeline outputs. The conditional
options below are available starting with [2.13.0](../releases/2.13.0.md).

### Profile-Level Configuration

Add to `profiles.yml` for global defaults:

```yaml
materialization:
  enabled: true
  catalog:
    type: rest
    uri: ${LAKEKEEPER_URI}
    warehouse: s3://my-bucket/warehouse
    bearer_token: ${LAKEKEEPER_TOKEN}
    verify_tls: true
    connection_timeout: 10
    request_timeout: 30
  default_mode: append
  schema_evolution:
    mode: safe
    allow_column_add: false
    allow_column_type_change: false
  duckdb:
    iceberg_extension: true
    threads: 4
    memory_limit: 1GB
  partition_by: []
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | boolean | false | Enable Iceberg materialization globally |
| `catalog.type` | string | "rest" | Catalog type (currently only "rest" supported) |
| `catalog.uri` | string | — | REST catalog endpoint URL |
| `catalog.warehouse` | string | — | Warehouse path (S3/GCS/Azure/local) |
| `catalog.bearer_token` | string | — | Optional bearer token for authentication |
| `catalog.verify_tls` | boolean | true | Verify TLS certificates |
| `catalog.connection_timeout` | integer | 10 | Connection timeout in seconds |
| `catalog.request_timeout` | integer | 30 | Request timeout in seconds |
| `default_mode` | string | "append" | Iceberg mode: `append`, `overwrite`, `upsert`, or `insert_overwrite` |
| `schema_evolution.mode` | string | "safe" | Schema evolution mode ("safe", "auto", "strict") |
| `schema_evolution.allow_column_add` | boolean | false | Allow adding new columns |
| `schema_evolution.allow_column_type_change` | boolean | false | Allow changing column types |
| `duckdb.iceberg_extension` | boolean | true | Load DuckDB Iceberg extension |
| `duckdb.threads` | integer | 4 | DuckDB thread count |
| `duckdb.memory_limit` | string | "1GB" | DuckDB memory limit |
| `unique_keys` | list[string] | `[]` | Non-empty matching keys required by `upsert` |
| `partition_by` | list[string] | `[]` | Identity partition columns required by `insert_overwrite` |
| `create_table` | boolean | `true` | Allow advanced modes to create a missing table |
| `max_batch_bytes` | integer | `268435456` | Maximum logical Arrow input size for advanced writes (256 MiB) |
| `when_matched_update_if` | string or null | `null` | Optional matched-row predicate; only for `upsert` |
| `compare_columns` | list[string] | `[]` | Extra target columns available to the predicate; requires a predicate |
| `when_not_matched` | string | `insert` | New-key policy for `upsert`: `insert` or `skip` |

### Node-Level Configuration

Override materialization settings per node in YAML:

```yaml
kind: transform
name: clean_orders
materialization:
  enabled: true
  mode: append
  table: warehouse.prod.orders
  partition_by:
    - order_date
```

### Conditional Iceberg upsert defaults

Profile defaults and per-target options use the same three conditional fields:

```yaml
# profiles.yml: add this block to the existing profile/catalog configuration
materialization:
  default_mode: upsert
  unique_keys: [customer_id]
  when_matched_update_if: >-
    target.updated_at IS NULL OR source.updated_at > target.updated_at
  compare_columns: [updated_at]
  when_not_matched: insert
```

A target can inherit these settings or override individual fields:

```yaml
materializations:
  - type: iceberg
    table: atlas.analytics.customers
    mode: upsert
    unique_keys: [customer_id]
    when_not_matched: skip
```

`source` exposes the complete incoming row. `target` exposes the unique keys
plus the declared `compare_columns`. A matched row is accepted only when the
predicate is **true**; false and SQL NULL preserve its existing target row.
New keys follow `when_not_matched` independently of the predicate. Omit the
predicate for ordinary whole-row upsert behavior. Input keys must be unique,
non-null and finite within the batch; deduplicate source rows before writing.

Node/target fields take precedence over profile defaults. An omitted conditional
field inherits its profile value. To remove an inherited predicate in a YAML
or dictionary target, clear the predicate and its comparison columns together:

```yaml
materializations:
  - type: iceberg
    table: atlas.analytics.customers
    mode: upsert
    when_matched_update_if: null
    compare_columns: []
    when_not_matched: insert
```

The public Python `seeknal.pipeline.materialization_config.MaterializationConfig`
keeps the same fields through decorator discovery. Its `None` values are omitted
when converted to a dictionary, so `None` means **inherit**, not explicit clearing.
Use the dictionary/YAML form above to clear a profile predicate. Explicit `[]`
and `"insert"` remain overrides in the typed Python form.

For dispatcher writes, catalog endpoint and warehouse resolution is:

1. Per-target `catalog_uri` / `warehouse`.
2. Profile `materialization.catalog.uri` / `warehouse`.
3. Profile `source_defaults.iceberg.catalog_uri` / `warehouse`.
4. Environment fallback (`LAKEKEEPER_URI`, then `LAKEKEEPER_URL`; `LAKEKEEPER_WAREHOUSE`).

A target without an address or a warehouse fails its node before Seeknal opens a
connection. The same applies when only some of `KEYCLOAK_TOKEN_URL`,
`KEYCLOAK_CLIENT_ID` and `KEYCLOAK_CLIENT_SECRET` are set and the profile has no
`bearer_token`; with none of them, Seeknal connects without sign-in. The error
names each missing setting. `${NAME}`, `${NAME:default}` and `$NAME` work on the
target and in the profile; a reference to an unset variable is a missing setting.
One exception: when `materialization.catalog.uri` contains a `${...}` reference, the
address is read from `LAKEKEEPER_URI` or `LAKEKEEPER_URL`, whatever name or default
the reference gives. `$NAME` works there as described.

Write results expose `input_row_count` (before the conditional filter),
`row_count` (accepted input), `inserted_row_count`, `updated_row_count`,
`skipped_by_condition`, and `skipped_not_matched`. Accepted but identical rows
can still produce a `noop`. Predicate rejection and empty upsert batches do not
publish a replacement snapshot. A conflicting or uncertain commit is surfaced
without automatic retry; inspect the table state before retrying a run yourself.

See [Conditional Iceberg upsert](../cli/iceberg-upsert.md) for version ordering,
NULL examples, missing-table behavior, and `seeknal docs iceberg-upsert`.

## Environment Variables

Environment variables provide flexible configuration, especially for sensitive values and deployment-specific settings.

### Project and Configuration Paths

| Variable | Description | Default |
|----------|-------------|---------|
| `SEEKNAL_BASE_CONFIG_PATH` | Base directory for Seeknal files | `~/.seeknal/` |
| `SEEKNAL_USER_CONFIG_PATH` | User config file path | `~/.seeknal/config.toml` |
| `SEEKNAL_BACKEND_CONFIG_PATH` | Backend config file path | `~/.seeknal/backend.toml` |
| `DEFAULT_SEEKNAL_DB_PATH` | SQLite database location | `~/.seeknal/seeknal.db` |

### Database Credentials

| Variable | Description | Usage |
|----------|-------------|-------|
| `TURSO_DATABASE_URL` | Turso database URL (production) | Cloud-hosted SQLite |
| `TURSO_AUTH_TOKEN` | Turso authentication token | Cloud-hosted SQLite |
| `POSTGRES_HOST` | PostgreSQL host | Reference in profiles.yml with `${POSTGRES_HOST}` |
| `POSTGRES_USER` | PostgreSQL user | Reference in profiles.yml with `${POSTGRES_USER}` |
| `POSTGRES_PASSWORD` | PostgreSQL password | Reference in profiles.yml with `${POSTGRES_PASSWORD}` |
| `STARROCKS_HOST` | StarRocks FE host | Reference in profiles.yml with `${STARROCKS_HOST}` |
| `STARROCKS_USER` | StarRocks user | Reference in profiles.yml with `${STARROCKS_USER}` |
| `STARROCKS_PASSWORD` | StarRocks password | Reference in profiles.yml with `${STARROCKS_PASSWORD}` |

### Iceberg Materialization

| Variable | Description | Usage |
|----------|-------------|-------|
| `LAKEKEEPER_URI` | Canonical Lakekeeper REST catalog endpoint | Preferred environment fallback across source, materialization, REPL, preview and snapshot metadata paths |
| `LAKEKEEPER_URL` | Backward-compatible catalog endpoint alias | Used only when `LAKEKEEPER_URI` is unset, empty, or whitespace-only |
| `LAKEKEEPER_TOKEN` | Lakekeeper bearer token (optional) | Reference in profiles.yml with `${LAKEKEEPER_TOKEN}` |
| `LAKEKEEPER_WAREHOUSE` | Warehouse path (alternative to profiles.yml) | Direct environment variable access |

When both endpoint variables have non-empty values, `LAKEKEEPER_URI` wins.
This changes the old Iceberg source behavior if the variables point to different
catalogs: align the values before upgrading. Explicit per-source/per-target or
profile endpoints still take precedence over environment fallback. Catalog URI
lookup accepts the two names above; arbitrary `${VAR}` placeholders elsewhere
in a profile still resolve the variable they name.

### Atlas

Set these in your own shell. A project's `.env` cannot set them.

| Variable | Description | Usage |
|----------|-------------|-------|
| `ATLAS_API_URL`, `ATLAS_PORTAL_URL`, `SEEKNAL_API_URL`, `ATLAS_CATALOG_URL` | Addresses of Atlas services | Once one of them is set, local runs read an Iceberg source only from a catalog you list as your own. An address saved with `seeknal auth config set` and a stored `seeknal auth login` count too |
| `SEEKNAL_OWN_ICEBERG_CATALOGS` | Iceberg catalogs you run yourself, separated by commas | URL or `host[:port]`. Used instead of the list saved with `seeknal auth config set --own-iceberg-catalog`. See [Atlas datasets](../atlas-dataset-cli.md#use-a-governed-dataset-in-a-pipeline) |
| `ATLAS_ASK_EGRESS_TIER` | How much of the data in Atlas tables Seeknal Ask may send to its model: `E0`, `E1`, `E2` or `E3` | Default outside Atlas: `E3` for a model on this machine, `E0` for any other. See [governed mode](../ask/governed-mode.md#outside-a-governed-pod) |

### Application Configuration Overrides

Use the pattern `SEEKNAL__SECTION__KEY` to override TOML configuration:

```bash
# Override logging level
export SEEKNAL__LOGGING__LEVEL="DEBUG"

# Override database settings
export SEEKNAL__DATABASE__HOST="production-db.example.com"
export SEEKNAL__DATABASE__PORT="5432"

# Override storage paths
export SEEKNAL__STORAGE__BASE_PATH="/mnt/data/seeknal"
```

Type conversion is automatic:
- `"true"` / `"false"` → boolean
- `"42"` → integer
- `"3.14"` → float
- `'["a", "b"]'` → list

## Application Config (`config.toml`)

TOML-based runtime configuration for logging, tasks, and application behavior.

### Location

```
~/.seeknal/config.toml
```

Or custom path via `SEEKNAL_USER_CONFIG_PATH` environment variable.

### Schema

#### Logging Configuration

```toml
[logging]
level = "INFO"
format = "%(asctime)s - %(levelname)s - %(message)s"
datefmt = "%Y-%m-%d %H:%M:%S"
log_attributes = "[]"
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `level` | string | "INFO" | Log level ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL") |
| `format` | string | — | Python logging format string |
| `datefmt` | string | "%Y-%m-%d %H:%M:%S" | Date format for log timestamps |
| `log_attributes` | string | "[]" | Additional log attributes (JSON array as string) |

#### Task Defaults

```toml
[tasks]
[tasks.defaults]
max_retries = 3
retry_delay = 60
timeout = 3600
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_retries` | integer | 0 | Maximum retry attempts for failed tasks |
| `retry_delay` | integer | — | Delay between retries in seconds (or `false` for none) |
| `timeout` | integer | — | Task timeout in seconds (or `false` for none) |

#### Storage Configuration

```toml
[storage]
base_path = "/data/seeknal"
offline_store = "${storage.base_path}/offline"
online_store = "${storage.base_path}/online"
```

Supports variable interpolation with `${section.key}` syntax and environment variables.

### Complete Example

```toml
# Seeknal Application Configuration

[logging]
level = "INFO"
format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
datefmt = "%Y-%m-%d %H:%M:%S"
log_attributes = "[]"

[tasks]
[tasks.defaults]
max_retries = 3
retry_delay = 60
timeout = 7200

[storage]
base_path = "$SEEKNAL_DATA_PATH"
offline_store = "${storage.base_path}/offline"
online_store = "${storage.base_path}/online"
archive_store = "${storage.base_path}/archive"

[database]
host = "$SEEKNAL_DB_HOST"
port = "$SEEKNAL_DB_PORT"
name = "$SEEKNAL_DB_NAME"
username = "$SEEKNAL_DB_USER"
password = "$SEEKNAL_DB_PASSWORD"
```

## Directory Structure

After running `seeknal init`, your project has this structure:

```
my-project/
├── seeknal_project.yml        # Project configuration
├── profiles.yml                # Credentials and connections (gitignored)
├── seeknal_agent.yml           # Ask mode/source registry scaffold
├── SEEKNAL_ASK.md              # Durable Ask project instructions
├── .env.example                # Safe placeholder environment variables
├── AGENTS.md                   # Agent/coding assistant project guide
├── CLAUDE.md                   # Claude Code compatibility guide
├── .gitignore                  # Auto-generated
├── context/                    # User-taught Ask memory and examples
│   ├── sql_pairs/              # Agent/user-taught SQL examples
│   └── tests/                  # Optional context-local Ask tests
├── seeknal/                    # YAML and Python pipelines
│   ├── sources/               # Source definitions (*.yml)
│   ├── transforms/            # Transform definitions (*.yml)
│   ├── feature_groups/        # Feature group definitions (*.yml)
│   ├── models/                # Model definitions (*.yml)
│   ├── pipelines/             # Python pipeline scripts (*.py)
│   ├── sql_pairs/             # Ask context examples (prompt -> SQL)
│   ├── tests/                 # Ask SQL QA tests
│   ├── skills/                # Project-local Ask skills
│   └── templates/             # Custom Jinja templates (optional)
└── target/                     # Output directory (gitignored)
    ├── intermediate/          # Node output storage for cross-references
    ├── cache/                 # Cached node outputs
    │   ├── source/           # Source outputs
    │   ├── transform/        # Transform outputs
    │   └── ...
    ├── manifest.json          # Production manifest
    ├── run_state.json         # Production run state
    └── environments/          # Virtual environments
        └── <env_name>/       # Environment-specific outputs
```

### Directory Purposes

| Directory | Purpose | Gitignored |
|-----------|---------|-----------|
| `seeknal/` | YAML and Python pipeline definitions | No |
| `seeknal/sources/` | Source node definitions | No |
| `seeknal/transforms/` | Transform node definitions | No |
| `seeknal/feature_groups/` | Feature group definitions | No |
| `seeknal/models/` | Model definitions | No |
| `seeknal/pipelines/` | Python pipeline scripts | No |
| `seeknal/sql_pairs/` | Prompt-to-SQL examples used as Ask context | No |
| `seeknal/tests/` | Executable Ask SQL QA cases | No |
| `seeknal/skills/` | Project-local Ask workflow skills | No |
| `context/` | Durable human/agent-taught Ask context | No |
| `context/sql_pairs/` | Agent/user-taught prompt-to-SQL examples | No |
| `SEEKNAL_ASK.md` | Ask project instructions loaded into sessions | No |
| `seeknal_agent.yml` | Ask mode and source registry metadata | No |
| `.env.example` | Safe placeholder env vars | No |
| `.seeknal/context/sources/` | Generated connected-source context | Yes |
| `seeknal/templates/` | Custom Jinja templates | No |
| `target/` | All build outputs | Yes |
| `target/intermediate/` | Cross-node references | Yes |
| `target/cache/` | Incremental execution cache | Yes |
| `target/environments/` | Virtual environment outputs | Yes |

## Ask Agent Configuration (`seeknal_agent.yml`)

`seeknal_agent.yml` controls Seeknal Ask behavior for interactive TUI,
gateway/headless, and connected-source analyst projects.

Performance and safety-related fields:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `request_limit` | integer | `100` | Maximum LLM requests in one Ask turn |
| `tool_call_limit` | integer | `24` | Maximum tool calls in one Ask turn (read-only analysis mode only; full mode is unbounded) |
| `background_threshold` | integer | `60` | Seconds before eligible long-running tools are backgrounded |
| `context_budget` | integer | `8000` | Character budget for injected project context |
| `sql_timeout_seconds` | integer | `60` | Hard timeout for `execute_sql`; use `0` to disable |
| `discovery_cache_ttl_seconds` | integer | `300` | Per-session TTL for table/schema discovery cache; use `0` to disable |

Set `tool_call_limit` to a positive integer; missing, non-positive, or unparseable
values use `24`. This limit applies to read-only analysis in both synchronous and
streaming Ask calls. Full mode does not apply this tool-call ceiling;
`request_limit` remains a separate limit on LLM requests.

Optional sampling overrides are configured as follows:

```yaml
tool_call_limit: 40
agent_harness:
  model_settings:
    temperature: 0.0
    max_tokens: 4096
    top_p: 0.9
    seed: 42
```

Only these four YAML model settings are forwarded. Numeric strings are accepted;
malformed values are ignored. `temperature` must be finite and non-negative,
`top_p` must be between `0` and `1`, and `max_tokens` must be a positive integer.
Provider-specific support and narrower ranges still apply; a seed does not
guarantee deterministic answers across models or providers. Omit this section to
use provider defaults. When calling `create_agent` in Python, an explicit
`model_settings` dictionary takes precedence over YAML; `{}` suppresses YAML
sampling overrides, while `None` inherits them.

Advanced agent-runtime fields live under `agent_harness`. They map to
pydantic-deep features and are optional; omit the section unless a project
needs to tune context, cost, hooks, planning, or delegation behavior.

Example:

```yaml
mode:
  default: auto

sql_timeout_seconds: 60
discovery_cache_ttl_seconds: 300

agent_harness:
  auto_summarization:
    enabled: true
    context_manager: auto      # auto = full mode on, read-only analysis mode off
    context_manager_max_tokens: 128000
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
    budget_usd: null
  hooks:
    enabled: true
    sql_security: true
    sql_self_correction: true
  plan:
    enabled: auto              # auto = interactive full mode only
    plans_dir: .seeknal/plans
  stuck_loop_detection:
    enabled: true
  subagents:
    enabled: auto              # auto = full mode on, read-only analysis mode off
    include_builtin: true
    lineage_investigator: true
  teams:
    enabled: false             # opt-in; higher cost/concurrency surface

sources:
  warehouse:
    source_kind: connected
    source_type: database
    connector: postgresql
    namespace: wh
    access: read_only
    role: business_source_of_truth
```

## Variable Interpolation

Seeknal supports variable interpolation in TOML and YAML files.

### Environment Variable Syntax

Use standard shell syntax `$VAR_NAME` or `${VAR_NAME}`:

```yaml
database:
  host: $DB_HOST
  port: ${DB_PORT}
  username: $DB_USER
```

### Config Reference Syntax

Use `${section.key}` to reference other config values:

```toml
[storage]
base_path = "/data/seeknal"
offline_store = "${storage.base_path}/offline"
online_store = "${storage.base_path}/online"
```

### Nested Interpolation

Environment variables can reference other environment variables:

```bash
export BASE="/data"
export PROJECT="seeknal"
export SEEKNAL_PATH="$BASE/$PROJECT"  # Resolves to /data/seeknal
```

## Configuration Loading Order

Configuration is loaded and merged in this order (later overrides earlier):

1. **Default configuration** - Built-in defaults from `configuration.py`
2. **User config file** - `~/.seeknal/config.toml` or `SEEKNAL_USER_CONFIG_PATH`
3. **Backend config file** - `~/.seeknal/backend.toml` or `SEEKNAL_BACKEND_CONFIG_PATH`
4. **Environment variables** - `SEEKNAL__SECTION__KEY` pattern
5. **Profile configuration** - From `profiles.yml` based on active profile
6. **Node-level overrides** - Materialization settings in individual YAML files

## Best Practices

### Security

- **Never commit credentials** - Use environment variables and add `profiles.yml` to `.gitignore`
- **Use system keyring** - For local development, consider system keyring integration
- **Rotate credentials** - Regularly update passwords and tokens
- **Principle of least privilege** - Grant only necessary permissions to database users

### Organization

- **Environment-specific profiles** - Maintain separate profiles for dev/staging/prod
- **Variable interpolation** - Use `${var}` syntax to avoid duplication
- **Profile inheritance** - Create base profiles and extend them for environments
- **Document custom settings** - Comment your configuration files

### Development Workflow

```yaml
# profiles.yml - Development
default:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: target/dev.duckdb

# profiles.yml - Production (separate file or profile)
production:
  target: prod
  outputs:
    prod:
      type: postgresql
      host: ${POSTGRES_HOST}
      database: seeknal_prod
      user: ${POSTGRES_USER}
      password: ${POSTGRES_PASSWORD}
```

### Validation

Use these commands to validate your configuration:

```bash
# Check project configuration
seeknal init --name test --path ./test-project
cat ./test-project/seeknal_project.yml

# Validate Iceberg materialization
seeknal iceberg validate-materialization

# Show active profile
seeknal iceberg profile-show

# Test database connection
seeknal run --dry-run
```

## CLI Configuration Commands

```bash
# Initialize project with configuration
seeknal init --name my_project --description "My project"

# Show version and configuration info
seeknal info

# Interactive Iceberg setup
seeknal iceberg setup

# Validate materialization config
seeknal iceberg validate-materialization

# Show active profile settings
seeknal iceberg profile-show
```

## Related Documentation

- [Initialization Guide](../examples/initialization.md) - Project setup
- [Iceberg Materialization](../iceberg-materialization.md) - Detailed Iceberg configuration
- [YAML Pipeline Tutorial](../tutorials/yaml-pipeline-tutorial.md) - Using configuration in pipelines
- [Python Pipelines Tutorial](../tutorials/python-pipelines-tutorial.md) - Programmatic configuration

## Troubleshooting

### Configuration Not Found

```
Error: Profile file not found: ~/.seeknal/profiles.yml
```

**Solution**: Run `seeknal init` in your project directory to create default configuration files.

### Environment Variable Not Resolved

```
Error: Required environment variable 'POSTGRES_HOST' is not set
```

**Solution**: Set the environment variable before running Seeknal:

```bash
export POSTGRES_HOST=localhost
# Or add to ~/.bashrc, ~/.zshrc, or .env file
```

### Invalid Profile

```
Error: Profile 'production' not found. Available profiles: default
```

**Solution**: Check `profiles.yml` and ensure the profile exists:

```yaml
production:  # This must match the profile name in seeknal_project.yml
  target: prod
  outputs:
    prod:
      type: postgresql
      # ...
```

### Permission Denied

```
Error: Permission denied: /mnt/data/seeknal
```

**Solution**: Ensure the application has write permissions to the configured directories, or update the path in your configuration.


---

## Additional Resources

- [CLI Reference](cli.md) - Complete command documentation
- [YAML Schema Reference](yaml-schema.md) - Pipeline node definitions
- [Migration Guides](migration.md) - Migrate from other platforms
- [Troubleshooting Guide](troubleshooting.md) - Debug common issues
- [Getting Started Guide](../getting-started-comprehensive.md) - Tutorial
