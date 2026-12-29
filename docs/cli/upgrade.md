---
summary: Upgrade to Seeknal 2.17.0 and migrate existing pipeline configuration
read_when: You are upgrading a 2.16.1, 2.16.0, 2.15.5, 2.15.4, 2.15.3, 2.15.2, 2.15.1, 2.15.0, 2.14.0, 2.13.0 or 2.12.1 project, configuring report-server API keys, listing your own Iceberg catalogs, checking Atlas governance opt-in, or checking conditional Iceberg backfill behavior
related:
  - run
  - iceberg-upsert
  - docs
---

# Upgrading to 2.17.0

## Upgrading from 2.16.1 to 2.17.0

No database, catalog or project-file migration is required, and the Python and
dependency requirements are those of 2.16.1.

```bash
pip install --upgrade seeknal
seeknal --version
```

Find your case first. Two commands show whether this machine has an Atlas address or
login; also check your shell for `ATLAS_API_URL`, `ATLAS_PORTAL_URL`, `SEEKNAL_API_URL`
and `ATLAS_CATALOG_URL`:

```bash
seeknal auth config show
seeknal auth status
```

| Your setup | What to do |
|---|---|
| No Atlas and no Iceberg | Nothing. `seeknal run` and your data stay as they are. Seeknal Ask starts again with its default Google provider and uses Chat Completions for custom OpenAI-compatible endpoints; saved model names that start with `google-gla:` need no change |
| You write to Iceberg | [Check the Iceberg settings](#you-write-to-iceberg) |
| You use Atlas, or used it before on this machine, and read an Iceberg catalog | [List your own catalogs](#you-read-iceberg-and-have-an-atlas-address-or-login) |
| You query Atlas tables in `seeknal repl` or Seeknal Ask | [Use Atlas mode and choose a tier](#you-query-atlas-tables-in-the-repl-or-in-ask) |
| You configured Atlas with an https address, or set Atlas variables in a project's `.env` | [Update the Atlas settings](#you-configured-atlas) |
| You run governed Ask pods | [Move project files](#you-run-governed-ask) |

### You write to Iceberg

**What you see:** a step fails with
`Iceberg materialization needs these settings: ...` and `seeknal run` exits with code 1.
In 2.16.1 an `append` or `overwrite` step that could not write ended as successful, so
also check that the tables of such steps have the rows you expect.

**What to do** before you upgrade:

1. Give every Iceberg target a catalog address and a warehouse: `catalog_uri` and
   `warehouse` on the target, `materialization.catalog` or `source_defaults.iceberg` in
   `profiles.yml`, or `LAKEKEEPER_URI` and `LAKEKEEPER_WAREHOUSE`. There are no built-in
   values.
2. Set every variable that these settings refer to.
3. Set all three of `KEYCLOAK_TOKEN_URL`, `KEYCLOAK_CLIENT_ID` and
   `KEYCLOAK_CLIENT_SECRET`, or none of them for a catalog without sign-in. With only
   some of them set, a step that wrote before now fails. A `bearer_token` in the profile
   replaces them.

An `append` or `overwrite` step now also fails when its settings are complete but the
write fails, for example because the catalog cannot be reached. Steps that read the
failed step do not run. If the error says that the rows may have been written, check the
table before you run the step again.

- A failed step runs again with the next `seeknal run`, also a scheduled one. If it has
  several targets, each target that works with `mode: append` then gets the same rows
  again. Use `upsert` or `overwrite` for such steps, or pause the schedule until the
  failed target works.
- In YAML, a `materialization` block with a `table` counts as enabled when it has no
  `enabled` key. Set `enabled: false` for a step that must not write.

See [failed writes](../iceberg-materialization.md#failed-writes).

### You read Iceberg and have an Atlas address or login

**What you see:** `seeknal run` says that a source "may be an Atlas table", leaves it
out with the steps that read it, and exits with code 1. Heartbeat runs and Prefect flows
fail on these steps, and the local REPL and `seeknal source sync` do not attach the
catalog. In 2.16 this happened only in runs with Atlas rules on.

**What to do** if the catalog is your own, before the next run: list it. The command
replaces the saved list, so repeat every address:

```bash
seeknal auth config set \
  --own-iceberg-catalog http://lakekeeper.example.com:8181 \
  --own-iceberg-catalog https://lakehouse.example.com
```

When `SEEKNAL_OWN_ICEBERG_CATALOGS` is set in your shell, it is used instead of the saved
list; add the address there, separated by commas. Until the catalog is listed, feature
groups that read it are also missing from entity views that are built again. List it,
then run `seeknal run`. `seeknal consolidate` reads no profile: if the address is only in
a profile, use `seeknal run --profile <file>`.

If you no longer use Atlas, delete the config file that `seeknal auth config show` names,
run `seeknal auth logout` and unset the address variables.

If the catalog belongs to Atlas, do not list it. A local run cannot read Atlas tables
yet. Read them with `seeknal repl --atlas` or `seeknal dataset query`.

### You query Atlas tables in the REPL or in Ask

- `seeknal repl` opens in Atlas mode once a portal address is set, and
  `atlas.<namespace>.<table>` is not available in local mode. Sign in, and change scripts
  to `--atlas` with `<database>.<table>`:

    ```bash
    seeknal auth login
    seeknal repl --atlas -e "SELECT * FROM sales.orders" --format csv
    ```

    Use `seeknal repl --local` for local data. Your Atlas administrator must allow the
    `seeknal-cli` client for the BI query API.

- Seeknal Ask with a model outside your machine says that Atlas tables are not attached.
  To allow their values to go to the model, set the tier in your own shell (a project's
  `.env` cannot set it):

    ```bash
    export ATLAS_ASK_EGRESS_TIER=E3
    ```

    `E1` and `E2` filter the results of `query_atlas_table` by column labels and attach no
    tables. See [governed mode](../ask/governed-mode.md#outside-a-governed-pod).

- The tier covers Atlas tables that Ask reads from Atlas. Results already stored in the
  project stay available to Ask. Remove those built from Atlas tables if the model may not
  receive them.

- Python code that Ask runs needs the same `E3` to reach Atlas or your Lakekeeper
  catalog. For a catalog you run yourself, listing it with `--own-iceberg-catalog` keeps
  its settings for that code. At every tier, `execute_python` gets no variables from your
  shell whose names contain `secret`, `token` or `password`. Run code that needs them
  yourself.

### You configured Atlas

- Addresses that an earlier version saved for an https host may be http for the portal
  and the sign-in. Save them again. The command also saves the sign-in settings again, so
  repeat a custom `--realm`, `--keycloak-issuer` or `--client-id`:

    ```bash
    seeknal auth config set --host https://atlas.example.com
    seeknal auth config show
    ```

    If your Atlas serves the portal or the sign-in elsewhere or over http, add
    `--portal-url` and `--keycloak-issuer`.

- Remove user names and passwords from Atlas addresses, and sign in with
  `seeknal auth login`.
- Move `ATLAS_ASK_MODE`, `ATLAS_RUNTIME_MODE` and `ATLAS_CATALOG_URL` from a project's
  `.env` to the process environment.

### You run governed Ask

This applies only with `ATLAS_ASK_MODE=governed`. Keep SQL pairs in `seeknal/sql_pairs/`
or `context/sql_pairs/`, Ask tests in `seeknal/tests/`, `context/tests/` or `tests/`, and
context files in `context/`. Files elsewhere, and links that lead out of these folders,
are not found.

See the [2.17.0 release notes](../releases/2.17.0.md).

## Upgrading from 2.16.0 to 2.16.1

No database, catalog or project-file migration is required. 2.16.1 moves
dependencies to versions with security fixes. With pip, also upgrade the
packages listed in the [2.16.1 release notes](../releases/2.16.1.md).

## Upgrading from 2.15.5 to 2.16.0

No database or catalog migration is required, and chats saved with 2.15 resume.
Check your environment first:

- Python must be 3.11.5 or newer: run `python --version`.
- Seeknal needs pydantic-ai-slim 2.80 to 2.82. If another package in the same
  environment needs pydantic-ai 1, install Seeknal in its own virtual
  environment.

Then check your project for these changes:

- **Audits.** `seeknal run` now runs each step's `audits:`. A failing
  `severity: error` audit fails the run. Run `seeknal audit` after a run to see
  which would fail, and set `severity: warn` where an audit should only warn.
- **`--nodes`.** `seeknal run --nodes X` runs only `X` (and inputs that were never
  built). Scripts that relied on it running everything after `X` need
  `--with-downstream`.
- **Python steps.** Every Python step reruns once. A Python file that cannot be
  imported now fails `plan` and `run`, and a step that returns `None` fails.
- **Feature store.** `seeknal run` copies a project's features from
  `/tmp/feature_store/<project>` to `target/offline_store/` once. Python code that
  calls `OfflineStoreDuckDB()` or `OnlineStoreDuckDB()` without a path now uses
  `~/.seeknal/feature_store` and `~/.seeknal/feature_store_online`; pass a path to
  keep using `/tmp`.
- **Environments.** `seeknal env apply` exits with an error when a step fails, and
  `seeknal env promote` needs a successful apply of the current plan.

See the [2.16.0 release notes](../releases/2.16.0.md).

## Earlier 2.15 releases

2.15.0 was [released on 2026-12-15](https://github.com/mta-tech/seeknal/releases/tag/v2.15.0).
2.15.1 and 2.15.2 are security fix releases on top of it, and 2.15.3, 2.15.4
and 2.15.5 are fix releases. See the [2.15.5 release notes](../releases/2.15.5.md), the
[2.15.4 release notes](../releases/2.15.4.md), the
[2.15.3 release notes](../releases/2.15.3.md), the
[2.15.2 release notes](../releases/2.15.2.md), the
[2.15.1 release notes](../releases/2.15.1.md) and the
[2.15.0 release notes](../releases/2.15.0.md).

## Upgrading from 2.15.4 to 2.15.5

No database, catalog or project-file migration is required. See the
[release notes](../releases/2.15.5.md).

## Upgrading from 2.15.3 to 2.15.4

No database, catalog or project-file migration is required. See the
[release notes](../releases/2.15.4.md).

## Upgrading from 2.15.2 to 2.15.3

No database or catalog migration is required.

- **Inputs of feature groups and aggregations.** Plain text (`- transform.clean`)
  must become `- ref: transform.clean`.
- **Aggregations.** If an aggregation has `inputs:` and no `source:`, run it once
  with `seeknal run --nodes aggregation.<name>`: its stored result can come from
  another transform. Up to 2.15.5 this also runs the steps after it (from 2.16, add
  `--with-downstream` for that), and an Iceberg target in `append` mode gets those
  rows again. If it has more than one input, first put the
  one it must read at the top of the list, or name it with `source:`.
- **Feature groups.** A feature group that was changed on its own with an earlier
  version can still have old features. Run it once with
  `seeknal run --nodes feature_group.<name>`. Up to 2.15.5 this also runs the steps
  after it (from 2.16, add `--with-downstream` for that), and an Iceberg target in
  `append` mode gets those rows again.
- **Environments.** Run `seeknal env plan` and `seeknal env apply` again before
  you promote an environment that was applied more than once.

See the [release notes](../releases/2.15.3.md).

## Upgrading from 2.15.1 to 2.15.2

No database, catalog, or project-file migration is required.

- **Settings in a project's `.env` (breaking).** Atlas, proxy, certificate and
  several PostgreSQL settings there are ignored. Set them in your shell, or save
  the Atlas settings with `seeknal auth config set`.
- **Login protection.** If `repl`, `ask` or `dry-run` warns that a password or
  token was not sent, set `PGHOST` or `LAKEKEEPER_URI` in your shell.
- **Project SQL.** `custom_sql` audits, and SQL in `dry-run` previews of YAML
  transforms, `query` and `audit`, must be a single query.
- **Environments.** `seeknal run --env` and `seeknal env apply` make the Atlas
  access check, so Atlas can refuse a run that passed before.

The [release notes](../releases/2.15.2.md#what-may-need-a-change) have the full
list, and the limits for projects you do not trust.

## Upgrading from 2.15.0 to 2.15.1

No database, catalog, or project-file migration is required.

- **Report server requires API keys (breaking).** `seeknal report-server`
  now defaults to `auth_mode: api_key` and refuses to start without
  `SEEKNAL_REPORT_SERVER_KEYS`. Set keys before upgrading, or opt back in to
  unauthenticated publishing with `SEEKNAL_REPORT_SERVER_AUTH_MODE=open`. The
  compose file and deploy script now bind to `127.0.0.1` unless
  `SEEKNAL_REPORT_SERVER_BIND_ADDRESS` is set. See
  [report-server](report-server.md).
- **Database exposures and PostgreSQL targets fail loudly.** A pipeline with
  `kind: exposure` and `type: database` is rejected at validation, and a
  failed required `type: postgresql` materialization target now fails the node.
  Runs that used to report success while skipping those writes will now fail.
- **Governed Atlas cells enforce.** `ATLAS_ASK_MODE=governed` or
  `ATLAS_RUNTIME_MODE=governed` turns on Atlas access checks and masking
  without `ATLAS_GOVERNANCE`. Nothing changes outside Atlas cells.

## Upgrading from 2.14.0 to 2.15.0

No database, catalog, or project-file migration is required.

- **Atlas governance is opt-in (breaking).** If you relied on `ATLAS_API_URL`
  alone to enforce access checks and column masking, add
  `ATLAS_GOVERNANCE=enforce` (or run `seeknal auth config set --governance`)
  before upgrading, then confirm with `seeknal atlas governance status`.
  Without it, reads pass through ungoverned and Ask does not contact Atlas.
- **Legacy Atlas commands removed.** `seeknal atlas info` and
  `seeknal atlas api start|status` are gone; point scripts at the Atlas
  deployment directly.

The optional Prefect extra requires Apprise 1.11.0 or newer. Its redirect
controls do not disable redirects by default; deployments with untrusted
notification destinations must explicitly configure `redirect=no` or
`AppriseAsset(http_redirects=False)`.

Read this guide from an installation with `seeknal docs upgrade`.
This topic does not add an upgrade command.

## Upgrading from 2.13.0 to 2.14.0

No database, catalog, or project-file migration is required. Existing
`seeknal_agent.yml` files remain valid. Two optional Ask settings are available:

```yaml
tool_call_limit: 40
agent_harness:
  model_settings:
    temperature: 0.2
    max_tokens: 4096
    top_p: 0.9
    seed: 7
```

`tool_call_limit` bounds tool calls in read-only analysis mode. The optional
`agent_harness.model_settings` keys control model sampling; omitted settings
retain existing defaults. See the [configuration reference](../reference/configuration.md)
for validation, precedence, and full-mode behavior.

HTTP worker protocol changes are additive. Event requests may carry
`X-Seeknal-Event-Id`; completion bodies may include `dropped_event_count`,
`answer_dropped`, `done_dropped`, and bounded `undelivered_events`. Existing
workers and gateways can continue to send or accept the earlier fields. Upgrade
both sides to obtain idempotent event delivery, persistent completion delivery,
and replay of interaction events. See the
[gateway worker protocol](../reference/gateway-worker-protocol.md) for limits
and retry/deduplication semantics.

The dependency/Docker fixes formerly planned for 2.13.1 are included directly
in 2.14.0; there was no published 2.13.1 release to install first.

## Upgrading from 2.12.1

## 1. Align catalog environment variables

Prefer one catalog URI name:

```bash
export LAKEKEEPER_URI="https://catalog.example.com"
```

`LAKEKEEPER_URL` continues to work when URI is unset, empty, or whitespace.
If both contain different values, URI wins across source, preview, REPL,
snapshot metadata, materialization and credential fallback paths. Review an
existing project that relied on the two names selecting different catalogs.
Explicit node/profile catalog settings keep their precedence over environment
fallbacks. Retain existing warehouse and authentication configuration.

## 2. Check date and parameter behavior

```bash
seeknal run --date 2026-10-12 --params '{"region": "US"}' --profile profiles.yml
```

`--date` sets `today`, `date`, and `run_date`. For this invocation,
`{{ today(-1) }}` and `{{ yesterday }}` resolve to `2026-10-11`,
`{{ month_start }}` to `2026-10-01`, and `{{ year_start }}` to `2026-01-01`.
`--date` and a `today` supplied through `--params` are validated against the
CLI date contract (use YYYY-MM-DD, years 2000–2100 and at most 365 days in the
future). Dedicated flags override the same keys in `--params`.

- YAML `params`, transform SQL and source `table` paths are resolved during
  DAG construction, including a transform without a `params` block.
- Python decorator parameters reach `ctx.params`; CLI overrides replace
  declared keys. Non-template Python values retain their types.
- Unset `{{ env:VAR }}` with no default now fails construction instead of
  surviving as literal SQL. Set the variable or use `{{ env:VAR|default }}`.
- Python decorator parameters and feature-group/SOA parameters now affect
  fingerprints. Expect a one-time rerun; subsequent functional parameter
  changes invalidate the affected nodes.

`--start-date`/`--end-date` supply template values; `--start`/`--end` drive
interval execution. They are different options. `--full` ignores the cache
for the DAG, subject to `--exclude-tags`, and cannot be combined with `--tags`,
`--nodes`, or `--types`; it does not change an Iceberg target's configured write mode.

## 3. Choose an explicit upsert policy

Existing `mode: upsert` remains unconditional when no predicate is configured
or inherited. To protect newer stored rows:

```yaml
# Within a transform's materializations list
materializations:
  - type: iceberg
    table: lake.analytics.customers
    mode: upsert
    unique_keys: [customer_id]
    when_matched_update_if: |
      target.updated_at IS NULL OR source.updated_at > target.updated_at
    compare_columns: [updated_at]
    when_not_matched: insert
```

Only a true predicate accepts a matched row. False and NULL preserve it; new
keys insert independently unless `when_not_matched: skip` is set. Source rows
must be complete, with non-null unique keys. Deduplicate within transform SQL
before writing. A predicate is not a deduplication or schema-evolution policy.

For older-window backfills, compare a stable source window before extraction
time; a later load time alone must not make old data win. Define NULL and
equal-version tie behavior explicitly. See `seeknal docs iceberg-upsert` for
window ordering, NULL-safe business comparisons and complete examples.

Omitted node values inherit profile defaults. To clear an inherited predicate
in a YAML target dictionary, set `when_matched_update_if: null` together with
`compare_columns: []`; reset inherited skip with `when_not_matched: insert`.
`None` in typed pipeline configuration and `IcebergStoreOutput` means
inheritance, so it does not explicitly clear a predicate.

## 4. Interpret empty results and write outcomes

A SQL SELECT with zero rows publishes a schema-preserving empty intermediate
parquet, replacing the previous run's output. Downstream nodes see the empty
batch. A failed publication fails the node; it does not continue with stale
data. A DDL-only transform with no SELECT has no such output to publish.

For conditional upsert, `input_row_count` counts rows after transform SQL;
`row_count` counts accepted rows. `skipped_by_condition` counts rejected
matched rows and `skipped_not_matched` counts skipped new keys. Accepted
identical rows can be noops, so accepted need not equal inserted plus updated.
Inspect write results under node metadata in `target/run_state.json`.

An existing target keeps its snapshot if no rows survive the upsert filter.
For a missing target, `when_not_matched: skip` with `create_table: true` does
not create a table or namespace; `create_table: false` still fails.

Snapshot conflicts fail rather than internally rebasing a stale predicate
decision. Reconcile the concurrent write and invoke the pipeline again.
For an unknown commit outcome, inspect the target before retrying. Generic
pipeline retries do not automatically retry conflict or unknown outcomes.

## 5. Check custom session identifiers and installed docs

Custom tenant/session names must be 1–128 ASCII letters, digits, dots,
underscores or hyphens, excluding `.` and `..`. Absolute paths, separators,
and symlinks resolving to or outside the storage base are rejected. Existing
projects using malformed custom names need valid identifiers; there is no
automatic identifier migration.

CLI topics are bundled in wheel/sdist. Installed topics take precedence over
a current project's `docs/cli`; source checkouts use repository topics when
bundled topics are absent. Exact topics and `--list` work without ripgrep;
full-text search requires `rg`.

```bash
seeknal docs --list
seeknal docs --json iceberg-upsert
seeknal docs --json upgrade
```

Advanced Iceberg writes require PyIceberg 0.10+ at runtime. Conditional joins
can use more memory than the input batch cap. The 2,400-row macOS ARM native
crash remains unresolved although that case passes Linux CI. Consult the
[2.13.0 release notes](../releases/2.13.0.md) for tested versions and validation limits.
