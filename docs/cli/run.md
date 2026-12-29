---
summary: Execute YAML/Python pipeline with incremental runs and parallel execution
read_when: You want to run a data transformation pipeline
related:
  - plan
  - validate
  - repl
---

# seeknal run

Execute the DAG-based pipeline defined by YAML and Python files in the `seeknal/` directory.

## Synopsis

```bash
seeknal run [OPTIONS]
```

## Description

Executes the pipeline DAG built from YAML and Python files in the `seeknal/` directory.
Supports incremental runs with change detection, parallel execution, interval tracking,
and configurable error handling.

After execution, feature groups with the same entity are automatically consolidated
into per-entity views in `target/feature_store/`.

## Options

| Option | Description |
|--------|-------------|
| `--dry-run` | Show what would be executed without running |
| `--full`, `-f` | Run all nodes regardless of state; cannot combine with `--tags`, `--nodes` or `--types` |
| `--nodes`, `-n` | Run only the named nodes (repeatable), plus any upstream node that has no stored result yet and the rules that check them |
| `--with-downstream` | With `--nodes`, also run every node downstream of the named nodes |
| `--types`, `-t` | Filter by node types (e.g., `transform,feature_group`) |
| `--tags` | Select tagged nodes plus their upstream dependencies (repeatable) |
| `--exclude-tags` | Skip nodes with these tags |
| `--continue-on-error` | Continue after failures; steps after a failed step are skipped |
| `--retry`, `-r` | Number of retries for failed nodes (default: 0) |
| `--show-plan`, `-p` | Show execution plan without running |
| `--parallel` | Execute independent nodes in parallel |
| `--max-workers` | Maximum parallel workers (default: 4) |
| `--materialize/--no-materialize` | Enable/disable materialization (overrides node config) |
| `--env` | Run in isolated virtual environment |
| `--date` | Run as if today were this date (YYYY-MM-DD); see [Parameters](#parameters) |
| `--run-id` | Custom run ID for parameterization |
| `--params` | JSON object of custom parameters, e.g. `'{"region": "EU"}'` |
| `--start-date` / `--end-date` | Values for `{{ start_date }}` / `{{ end_date }}` (YYYY-MM-DD) |
| `--start` | Start timestamp for interval execution (ISO format or YYYY-MM-DD) |
| `--end` | End timestamp for interval execution |
| `--backfill` | Execute backfill for all missing intervals in the date range |
| `--restate` | Process restatement intervals marked for reprocessing |
| `--profile` | Path to profiles.yml for connections |

## Examples

### Run changed nodes only (incremental)

```bash
seeknal run
```

### Run all nodes (full refresh)

```bash
seeknal run --full
```

### Dry run

```bash
seeknal run --dry-run
```

### Show execution plan

```bash
seeknal run --show-plan
```

### Run specific nodes

```bash
seeknal run --nodes transform.clean_data --nodes feature_group.user_features
```

The named nodes read the stored results of the nodes before them. An upstream
node that has no stored result yet, for example in a new project, runs first.
The data-quality rules (`kind: rule`) that check a node of the run also run, when
all their inputs are in the run or already built. Other
nodes after the named ones do not run; add `--with-downstream` to run them too:

```bash
seeknal run --nodes transform.clean_data --with-downstream
```

### Run only transforms and feature groups

```bash
seeknal run --types transform,feature_group
```

### Continue on error

```bash
seeknal run --continue-on-error
```

### Retry failed nodes

```bash
seeknal run --retry 2
```

Retries a failing step up to the given number of times, whether it returns a
failed result or raises an exception (such as a SQL error), even without
`--continue-on-error`. A step is not retried when that could write rows twice:
after an Iceberg commit that conflicts or has an unknown outcome, or when another target of the step
already has its rows appended. Note that `--parallel` does not retry failed nodes.

### Run in parallel

```bash
seeknal run --parallel
seeknal run --parallel --max-workers 8
```

### Run in a virtual environment

```bash
seeknal run --env dev
seeknal run --env dev --parallel
```

### Interval tracking

```bash
# Run with specific interval
seeknal run --start 2024-01-01 --end 2024-01-31

# Backfill missing intervals
seeknal run --backfill --start 2024-01-01 --end 2024-01-31
```

## Parameters

`{{ }}` placeholders are filled in when the DAG is built:

- **YAML nodes:** `params:` values, `transform:` SQL, and a source's `table:`
  (pushdown queries live in `params.query`, so they are covered too).
- **Python nodes:** decorator keyword arguments, e.g.
  `@transform(run_day="{{ today }}")`, read with `ctx.get_param("run_day")`.
  A source's `table=` is also templated.

| Placeholder | Value |
|---|---|
| `{{ today }}`, `{{ today(-1) }}`, `{{ yesterday }}` | Today / offset in days |
| `{{ month_start }}`, `{{ month_start(-1) }}`, `{{ year_start }}` | First day of the (offset) month / year |
| `{{ date }}` | The `--date` value (only set when `--date` is given) |
| `{{ run_date }}` | The `--date` value, or the run's start timestamp |
| `{{ start_date }}`, `{{ end_date }}` | `--start-date` / `--end-date` |
| `{{ <key> }}` | A key from `--params` or the node's `params:` (Python nodes: declared keys only) |
| `{{ env:VAR\|default }}` | Environment variable |
| `{{ run_id }}` | `--run-id`, or a generated UUID |

`--date` sets "today" for the whole run: every date function counts from it, so
`seeknal run --date 2026-10-12` makes `{{ today(-1) }}` resolve to `2026-10-11`.
The date validator limits years to 2000–2100 and dates to at most 365 days in
the future. A `today` supplied through `--params` is validated too. Dedicated
flags replace matching JSON keys. `--start-date` and `--end-date` supply
template values; they are separate from the interval options `--start` and `--end`.

Transform SQL is resolved even without a `params:` block. An unset
`{{ env:VAR }}` without a default fails DAG construction; provide the variable
or write `{{ env:VAR|default }}`.

A CLI value replaces a declared parameter with the same name. Declare defaults in
`params:` (YAML) or as decorator arguments (Python), and override them per run:

```yaml
kind: transform
name: daily_orders
inputs:
  - ref: source.orders
params:
  run_day: "{{ today }}"
  region: EU
transform: |
  SELECT * FROM ref('source.orders')
  WHERE CAST(order_date AS DATE) = CAST('{{ run_day }}' AS DATE)
    AND region = '{{ region }}'
```

```bash
seeknal run                                              # run_day = today, region = EU
seeknal run --date 2026-10-12 --params '{"region": "US"}'
```

A node reruns when its resolved functional configuration changes. Python
decorator parameters and feature-group/SOA parameters participate in that
fingerprint; undeclared Python CLI keys do not invalidate every Python node.
Expect a one-time rerun when moving a pre-2.13.0 project to 2.13.x.

A Python step also reruns when its file's code or PEP 723 header changes.
Comments and formatting do not count; docstrings do. An edit anywhere in the
file reruns every step in that file, except Python sources, whose function does
not run. Edits to code the file imports from elsewhere do not count; use
`seeknal run --full` after changing such code. Expect a one-time rerun of Python
steps after upgrading to 2.16.0, and after changing the Python version Seeknal
runs on.

## Iceberg sources and Atlas

Once an Atlas address is set or an Atlas login is stored, `seeknal run` leaves out each
Iceberg source whose catalog you have not listed as your own, together with the steps
that read it. It names each one, runs the rest and ends with exit code 1, also when the
project has not changed. List a catalog you run yourself with
`seeknal auth config set --own-iceberg-catalog <address>`; see
[Atlas datasets](../atlas-dataset-cli.md#use-a-governed-dataset-in-a-pipeline).
Without an Atlas address or login, and for other kinds of sources, nothing changes.

## Empty SQL outputs and materialization

A SELECT returning zero rows publishes a typed empty intermediate parquet,
replacing the previous run's file. Downstream nodes read the empty batch;
publication errors fail the node. The last SELECT is captured once, including
in multi-statement SQL; a DDL-only transform has no SELECT output to publish.

`--full` changes cache selection, not a target's Iceberg write mode. An empty
upsert against an existing target is a noop that preserves its snapshot after
preflight checks. See [conditional upsert](iceberg-upsert.md) for accepted and
skipped-row counts and conflict outcomes. Do not treat an empty `overwrite`
target as a noop: that mode replaces the whole table.

## Entity Consolidation

After `seeknal run`, feature groups that share the same `entity` are automatically
consolidated into a unified per-entity view:

```
target/
├── intermediate/
│   ├── feature_group_customer_features.parquet
│   └── feature_group_product_preferences.parquet
└── feature_store/
    └── customer/
        ├── features.parquet          ← merged entity view
        └── _entity_catalog.json      ← catalog metadata
```

Use `seeknal entity list` and `seeknal entity show` to inspect consolidated entities.

## Remote runs (experimental)

Remote execution against Atlas Runtime is included as an experimental client
behind the user-only environment variable `SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1`
(a project `.env` cannot turn it on). Its flags (`--remote`, `--detach`,
`--max-minutes`) and the [`seeknal runs`](runs.md) command group are hidden from
`--help` and exit with status 2 until that variable is set.

When enabled, the client supports:

- `seeknal run --remote --dry-run` (bundle, compile, and run-check preflight)
- `seeknal run --remote --detach` (submit a run and print its ULID and digests)
- `seeknal runs status|cancel|logs`

Without `--env`, remote runs target the `dev` environment on Atlas. Remote runs
need macOS or Linux for now (Windows is not supported yet).

Released Atlas versions do not offer the remote-run API yet; against such a
portal the client reports `This Atlas does not offer remote runs yet.` and exits
with status 2. The protocol may change without notice.

The portal address must use HTTPS (HTTP is allowed only on localhost). Set
`ATLAS_PORTAL_URL=https://...` (takes precedence over saved config) or run
`seeknal auth config set --api-url <Atlas API URL> --portal-url https://...`.
`auth config set` also resets the Keycloak issuer and client ID to the values
derived from `--api-url`; if you set custom ones, pass them again or use
`ATLAS_PORTAL_URL`.

Remote bundles only include `seeknal_project.yml`, `pyproject.toml`, `uv.lock`,
`.python-version`, and `.yml`, `.yaml`, `.py`, `.sql`, and `.py.lock` files
under `seeknal/`. They refuse symlinks, non-regular files, and these denied
paths (case-insensitive):

- `profiles.yml` and `.env*`
- `target/` (top level), `.seeknal/`, `.venv/`, `__pycache__/`, `.git/` (the
  local-only `.git`, `.venv`, and `__pycache__` trees anywhere, and top-level
  `target` and `.seeknal`, are silently pruned before scanning; nested `target/`
  or `.seeknal/` paths are refused)
- files whose name contains `.duckdb`
- `*.pem`, `*.key`, `*.p12`, and `id_*` / `id_*.pub`
- data files: `.csv`, `.tsv`, `.parquet`, `.jsonl`, `.avro`, `.orc`, `.xlsx`

`.seeknalignore` does not exempt denied files. Bundle scanning also refuses
literal secrets (including YAML keys ending in `password`, `passwd`, `secret`,
`token`, `api_key`, `private_key`, `access_key`, `secret_key`, `client_secret`,
or `credentials`, connection strings with `://user:pass@`, private key headers,
and AWS-style keys), while allowing `${VAR}` and `{{ env:VAR }}` references.

## See Also

- [2.13.x upgrade guidance](upgrade.md) - Migrate existing pipeline configuration
- [Conditional Iceberg upsert](iceberg-upsert.md) - Protect matched rows from older versions or backfills
- [seeknal plan](plan.md) - Preview changes and execution plan
- [seeknal validate](validate.md) - Validate configuration
- [seeknal entity](entity.md) - Inspect consolidated entities
- [seeknal consolidate](consolidate.md) - Manual entity consolidation
