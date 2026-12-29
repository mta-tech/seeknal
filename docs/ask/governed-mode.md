# Atlas Runtime Governed Seeknal Ask

In Atlas Runtime (P2-S1), Seeknal Ask runs in a sandbox pod **as the user** and holds **no engine or storage credentials**. Every data tool fetches rows strictly through the Atlas Catalog Ask API, aligning Ask execution with the same governed access control and policy evaluation as Superset.

## Environment Contract

Governed mode is activated by setting:

```bash
ATLAS_ASK_MODE=governed
```

Atlas sets this in the process environment. A project's `.env` cannot set it.

When `ATLAS_ASK_MODE` is not set, Seeknal Ask runs in standard mode, retaining full backward compatibility.

### Required Configuration

When governed mode is active, the runtime requires:

- `ATLAS_CATALOG_URL`: The base URL of the Atlas Catalog service.
  - Must use the `https://` protocol.
  - Plain `http://` is strictly prohibited unless `ATLAS_ASK_ALLOW_HTTP=true` is explicitly configured.
- `ATLAS_ASK_SESSION_TOKEN_FILE`: Absolute path to a file containing the short-lived bearer session token.
  - File permissions must be strict: mode `0600` (refuses any group- or world-readable bits).
  - The token is re-read on every HTTP request so the external pod controller can refresh credentials seamlessly without process restarts.

### Prohibited Credentials

To enforce the zero-credential invariant, the runtime refuses to start if any static or engine credential environment variables are set in the pod:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `KEYCLOAK_CLIENT_SECRET`
- `LAKEKEEPER_TOKEN`
- `ATLAS_API_TOKEN`
- `IBA_ENGINE_API_KEY`
- `IBA_STORAGE_API_KEY`
- Any PostgreSQL credential matching `SEEKNAL_PG_*PASSWORD*`

If any prohibited variable is present in the environment, `GovernedAskContext.from_env()` raises a configuration error naming the offending variable.

## Tool Allowlist

Governed mode replaces open-ended tool discovery with an explicit, strict allowlist. Only the following 13 tools are permitted:

### 1. Database Analysis Tools
- `execute_sql`: Sends queries to `POST /api/ask/v1/query` with `maxRows`. Does not perform local unhardened DuckDB execution or secondary row counting.
- `preview_query`: Dry-run query diagnostic tool (inspects schema and limits without engine attachments). At tiers `E0` and `E1` it checks the schema but runs no row counts.
- `list_tables`: Discovers available tables via progressive `GET /api/ask/v1/schema`.
- `describe_table`: Resolves table schemas and column types via `GET /api/ask/v1/schema`.

### 2. Visualization
- `visualize_chart`: Chat chart generator operating purely over in-memory row data already retrieved from the Catalog.

### 3. Read-Only Context Tools
- `list_source_context`: List generated context file paths and descriptions (without sample rows).
- `list_sql_pairs` / `read_sql_pair` / `execute_sql_pair`: Read and execute pre-approved SQL examples.
- `list_ask_tests` / `read_ask_test`: QA regression test inspection. Running tests and reading saved results (`run_ask_test`, `list_ask_test_results`, `read_ask_test_result`) is not available in governed mode; run `seeknal ask test` outside the cell.

Each of these tools opens only files inside its own folders, after resolving links: SQL pairs in `seeknal/sql_pairs/` and `context/sql_pairs/`, Ask tests in `seeknal/tests/`, `context/tests/` and `tests/`, context files in `context/`, source context in `.seeknal/context/sources/`. A path or a link to any other place is reported as not found or left out of the list.

### 4. Memory Read Tools
- `list_context_files`: List project-local context files.
- `read_project_file_governed`: Hardened file reader replacing `read_project_file`. Permits only `.yml`, `.yaml`, `.sql`, `.md`, `.py` files up to 256 KiB outside `target/`, `.seeknal/`, `data/`, `seeds/`, and hidden folders, restricting YAML files to `seeknal/` or root `seeknal_project.yml`.

### Excluded Tools

Any tool not explicitly listed in the allowlist is excluded. Specifically:
- `read_source_context`: Excluded because generated source context files contain sample rows captured by the ungoverned preview path.
- `read_project_file`: Excluded in favor of `read_project_file_governed`.
- `execute_python`: Excluded because its sandbox rebuilds a credentialed REPL.
- Write tools (`write_project_file`, `save_preference`, `write_ingested_table`, `save_metric`, `save_ingestion_skill`, `save_report_exposure`): Excluded; the sandbox pod has no local or remote write authority.
- Pipeline and transformation tools (`run_pipeline`, `plan_pipeline`, `draft_node`, `edit_node`, `dry_run_draft`, `apply_draft`): Excluded.
- Export and upload tools (`upload_to_s3`): Excluded.
- External predictive tools (`run_forecast`, `detect_anomaly`): Excluded; these make direct external IBA HTTP calls.
- Web tools (`web_search`, `web_scrape`, DuckDuckGo): Excluded.
- Proof and report publishing tools (`publish_to_proof`, `publish_to_seeknal_report`, `edit_proof_document`): Excluded.

Any newly added tool is blocked by default unless explicitly added to `GOVERNED_TOOL_ALLOWLIST`.

## Guarantees

1. **No Engine Credentials in Process:**
   The Ask agent never holds database passwords, S3 keys, or lakehouse tokens. It does not load `profiles.yml` or invoke DuckDB `ATTACH`.

2. **Every Row Governed by Atlas Catalog:**
   Data rows are returned exclusively by `POST /api/ask/v1/query` and `GET /api/ask/v1/schema`. Column masking, row-level filtering, and access permissions are enforced upstream by the Catalog.

3. **Scratch DuckDB Lockdown:**
   The scratch DuckDB instance used for in-memory operations is initialized via `seeknal.runtime.duckdb_hardening.connect_hardened(":memory:", read_only=False)` with:
   - `enable_external_access = false` (filesystem operations and `ATTACH` blocked).
   - `autoinstall_known_extensions = false` and `autoload_known_extensions = false`.
   - `memory_limit = '512MB'` and `threads = 2`.
   - `lock_configuration = true`.

4. **Credential Leak Prevention:**
   The bearer session token is never included in exceptions, logs, or error payloads.

## Egress Tiers

In governed mode (`ATLAS_ASK_MODE=governed`), every Ask data tool gets rows from the Catalog through `seeknal.ask.governed.GovernedRepl`/`AskCatalogClient`.

The Catalog's Ask query response labels each column with `classification` (`"phi" | "pii" | "mask" | null`) and `masked` (`bool`). Workspace policy picks one **egress tier** per model provider; the session controller passes it as environment variable `ATLAS_ASK_EGRESS_TIER`.

| Tier | What may reach the model |
|---|---|
| `E0` | Schema, descriptions and metric definitions; **no values** |
| `E1` (default) | E0 plus values only from columns with `classification == null`. Any `pii`, `phi` or `mask` column is **dropped entirely**, not sent masked |
| `E2` | E1 plus masked values of sensitive columns (`masked: true`); unmasked sensitive values are dropped |
| `E3` | All values the user may read (the Catalog already applied the user's rights) |

### Filtering and Fail-Safe Semantics

1. **Fail-safe classification:** Any response without labels is treated as `classification="phi"` for every column. When columns share a name, labels in the order of the columns are matched by position. Otherwise every column of that name gets the strictest label among them.
2. **Tool layer filtering:** In governed mode, every data tool output that goes to the model passes through `filter_result` before formatting: `execute_sql`, `preview_query`, `visualize_chart`, and `describe_table` / `list_tables` values. Schema itself is allowed in every tier.
3. **Withholding notifications:** When columns are dropped by the active tier, the tool output explicitly reports which columns were withheld and why (e.g., `column `email` withheld: classified pii, egress tier E1`).
4. **Visualization and SQL cache:** The structured SQL cache and UI visualization payloads store and emit only filtered data.
5. **Errors and row counts:** At `E0` and `E1` a failed query gives the model a fixed message with the kind of error and an error code, not the engine's own text, which can quote values. An unknown table or column is named when the query itself uses that name. The row count of a result that is withheld entirely is left out as well. `E2` and `E3` show the engine's text and the count. A denial by Catalog policy is shown in every tier. The tier filters results by the labels the Catalog returns; where a column must not be used in queries at all, limit it with a Catalog rule.
6. **Instruction-like text detection:** Any string cell matching common prompt-injection phrasing (`(?i)ignore (all|any|previous|prior) instructions`, `(?i)you are now`, `(?i)system prompt`, `(?i)call the .* tool`) is flagged in the tool result footer as `possible instruction-like text in data; treated as data`.

## Outside a governed pod

An Ask that runs elsewhere, such as `seeknal ask chat` on a laptop, sends no values
from Atlas tables to a model outside this machine:

- A model counts as on this machine only when the provider is Ollama at a loopback
  address, without a cloud model and without a summarization model of another
  provider. Such a model gets what you may read, as before.
- When a proxy is set (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` or the system
  settings), a loopback address counts only if `NO_PROXY` lists that host, written
  as in the model address (for example `localhost,127.0.0.1`), or is `*`.
- With any other model the tier is `E0`. The Atlas catalog is not attached to the
  session and `query_atlas_table` runs no query. `describe_atlas_table` still shows
  columns and types.
- Once an Atlas address is set or a login is stored, a project's Iceberg catalog counts as Atlas and is not
  attached either, unless you list it as your own with
  `seeknal auth config set --own-iceberg-catalog <address>` or
  `SEEKNAL_OWN_ICEBERG_CATALOGS`.
- `ATLAS_ASK_EGRESS_TIER` overrides this. `E1` and `E2` filter the results of
  `query_atlas_table` by its column labels. Attached tables have no labels, so only
  `E3` attaches them.
  Set it in your own environment; a project's `.env` cannot set it.

- `execute_sql` and `visualize_chart` apply the same Atlas access check and masking
  when Atlas governance is on.
- Unless the tier is `E3`, code that Ask runs with `execute_python` or
  `execute_uv_script` starts without the Atlas address, token and login: they are
  left out of its environment, and the `seeknal` commands and Python API it calls do
  not find the saved ones. With Atlas governance on, a `seeknal` command in that code
  that needs an Atlas decision stops. Once an Atlas address is set or a login is stored,
  the `KEYCLOAK_*` and `LAKEKEEPER_*` settings are left out too, from your shell and
  from the project's `.env`, unless `LAKEKEEPER_URI` or `LAKEKEEPER_URL` names a catalog
  you listed as your own. An address given only in `profiles.yml`
  does not count. `execute_python` never gets variables from your shell whose names
  contain `secret`, `token` or `password`, so use `execute_uv_script` for code that signs
  in with them.

**Limit:** that code, and pipelines that Ask runs, run with your own rights and are not in
a sandbox. Where that is not acceptable, use a governed pod: Ask has no Python or
pipeline tools there.

The tier is a default that you control. It covers Atlas tables that the tools of Ask read
from Atlas, not code you run yourself. Results already stored in the project stay
available to Ask; remove those built from Atlas tables if the model may not receive them.

## What is Deferred

- **Write Approvals:** Human-in-the-loop or automated approval workflows for write actions (pipeline execution, report creation, preference saving) are deferred to subsequent Atlas Runtime milestones.
- **Model Gateway:** Network egress filtering and LLM model gateway routing are managed by the surrounding Kubernetes pod network policies and Atlas egress proxies.
