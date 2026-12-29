# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.17.0]

See the [2.17.0 release notes](docs/releases/2.17.0.md) and the [upgrade guide](docs/cli/upgrade.md). Projects that use neither Atlas nor Iceberg need no change.

### Added
- `seeknal repl` Atlas mode (`--atlas`, `.atlas`, `.local`): query Atlas tables as the signed-in user through the BI query API, with access rules and masking applied by Atlas. Decimal columns stay exact, also in JSON and Parquet files written with `--output`. Two result columns with the same name are an error; name them with `AS`. Over a plain http address it works and warns that the login and rows travel unencrypted.

### Changed
- **Breaking:** once an Atlas address is set (`ATLAS_API_URL`, `ATLAS_PORTAL_URL`, `SEEKNAL_API_URL`, `ATLAS_CATALOG_URL` or `seeknal auth config set`) or an Atlas login is stored (`seeknal auth login`), local runs read an Iceberg source only from a catalog you list as your own with `seeknal auth config set --own-iceberg-catalog <address>` or `SEEKNAL_OWN_ICEBERG_CATALOGS` in your shell, with Atlas rules on or off. Without an address or login nothing changes.
  - `seeknal run` and `seeknal env apply` leave out any other Iceberg source and the steps that read it, and exit with code 1. `seeknal run` does so also when the project has not changed, `seeknal env apply` only when its plan includes one of these steps.
  - Heartbeat runs, Prefect flows and `seeknal env promote --rematerialize` fail on such a source and on every step that reads a stored copy of it. `seeknal env promote` reports the failed steps with a warning, and its exit code stays 0. `seeknal dry-run` does not read its catalog; for a source in YAML, rows that an earlier run stored in `target/` are still shown.
  - The entity views in `target/feature_store/` leave out feature groups that read such a source when they are built again. `seeknal consolidate` names each of these groups and exits with code 1.
- **Breaking:** the interactive `seeknal repl` opens in Atlas mode once an Atlas portal address is set. `--local`, `--env`, `--profile`, `--exec` without `--atlas` and input from a pipe use local data.
- **Breaking:** the local mode of `seeknal repl` no longer offers the Atlas warehouse as `atlas.<namespace>.<table>`; read Atlas tables in Atlas mode. Local mode, `seeknal source sync` and `seeknal source test` attach the Iceberg catalog in `profiles.yml` by the same rule as `seeknal run`.
- **Breaking:** the tools of Seeknal Ask send no values that they read from Atlas tables to a model outside this machine unless `ATLAS_ASK_EGRESS_TIER` allows it. Results already stored in the project are not covered. Set it in your own shell; a project's `.env` cannot set it. A local model behind a proxy counts as outside. With such a model Ask does not attach the Atlas catalog (nor, once an Atlas address is set or a login is stored, an Iceberg catalog you have not listed as your own), and `query_atlas_table` runs no query. See [governed mode](docs/ask/governed-mode.md#outside-a-governed-pod).
- **Breaking:** when Atlas rows are not allowed for the model, code that Ask runs with `execute_python` or `execute_uv_script` starts without the Atlas address, token and login. With Atlas governance on, `seeknal` commands in that code that need an Atlas decision stop. The code still runs with your own rights.
- **Breaking:** a failed Iceberg write fails the step in every write mode, and `seeknal run` exits with code 1. Before, an `append` or `overwrite` step ended as successful, for example when the catalog could not be reached. If the outcome of a commit is not known, the error says that the rows may have been written, and `--retry` does not repeat a step that could append rows twice. See [failed writes](docs/iceberg-materialization.md#failed-writes).
- **Breaking:** Iceberg materialization has no built-in catalog address, warehouse or sign-in settings. `seeknal run` checks these settings before it opens a connection. If one is missing, or refers to a variable that is not set, the step fails in every write mode, including `append` and `overwrite`, and the error names each missing setting. A catalog without sign-in works when none of `KEYCLOAK_TOKEN_URL`, `KEYCLOAK_CLIENT_ID` and `KEYCLOAK_CLIENT_SECRET` is set; with only some of them set, the step now fails, also where it wrote before. See [required settings](docs/iceberg-materialization.md#required-settings).
- **Breaking:** `IcebergMaterializationHelper` in Python reads the same settings as `seeknal run`, including `profiles.yml`, and writes to the configured warehouse. Its class attributes with default settings and the `warehouse_id` argument of `get_catalog_url` are gone.
- **Breaking:** a project's `.env` can no longer set `ATLAS_ASK_MODE`, `ATLAS_RUNTIME_MODE` or `ATLAS_CATALOG_URL`. Set them in the process environment.
- **Breaking:** `seeknal auth config set` and `seeknal auth login` with an https host derive https portal and sign-in addresses (ports 4200 and 8080). If your Atlas serves these over http, give them with `--portal-url` and `--keycloak-issuer` of `seeknal auth config set`. Addresses that contain a user name or password are refused.
- **Breaking**, governed Ask only: the tools for SQL pairs, Ask tests, context files and source context open only files inside their own folders, after resolving links. At egress tiers E0 and E1 a failed query shows the kind of error and a code, a fully withheld result shows no row count, and `preview_query` gives no row estimate.

### Fixed
- Seeknal Ask starts again with its default provider, Google. It could not start in 2.16.0 and 2.16.1. Model names that start with `google-gla:` keep working.
- Seeknal Ask uses the Chat Completions API again for custom OpenAI-compatible endpoints (`SEEKNAL_ASK_OPENAI_BASE_URL` or `OPENAI_BASE_URL`), as before 2.16.0. OpenAI itself, also at a regional address such as `https://eu.api.openai.com/v1`, uses the Responses API.
- The Ask tool `execute_uv_script` no longer stops with a SyntaxError before it runs the code, and can read the project's stored results in a normal (not editable) install.
- With Atlas governance on, `visualize_chart` applies the same access check and column masking as `execute_sql`.
- Results with several columns of the same name are filtered by the label of each column, by position when the labels follow the columns and otherwise by the strictest label of that name.
- `seeknal ask test` uses the same catalogs for the expected SQL of every test, and says when an Atlas table is not attached because of the egress tier.
- The catalog address and warehouse of an Iceberg target accept `${NAME}`, `${NAME:default}` and `$NAME`, with names in any letter case, on the target and in `profiles.yml`. A `${...}` reference in `materialization.catalog.uri` is read from `LAKEKEEPER_URI` or `LAKEKEEPER_URL`, as before. An unquoted numeric warehouse name works. With `materialization.enabled: true` in the profile, the address, warehouse and bucket names set on a target are checked in the same way as those in the profile.
- Storage keys that contain a quote work, and an error about a storage key names only the setting. Materialization errors and logs mask the value of every setting whose name ends in `password`, `secret`, `token`, `api_key`, `access_key` or `secret_key`.

## [2.16.1]

See the [2.16.1 release notes](docs/releases/2.16.1.md).

### Fixed
- Dependencies moved to versions with fixes for published security advisories: anyio 4.14.2 (4.16.0 on Python 3.13+), certifi 2026.11.20, tornado 6.6.2, opentelemetry-api 1.46.2 and bracex 3.4 in `uv.lock` (used by `uv sync` and the Docker images built from it), and black 26.12.0 for development. The `prefect` extra needs `tornado>=6.6.1`, and the `dev` extra `black>=26.10.1`.

## [2.16.0]

See the [2.16.0 release notes](docs/releases/2.16.0.md).

### Added
- Atlas Runtime client (`seeknal.runtime`): run plans and `plan_sha256`, run-grant verification, the run-controller `nodes/start` client, governed catalog I/O, OpenLineage events, metering (`python -m seeknal.runtime meter`), release manifests and project pins. Active only with `ATLAS_RUNTIME_MODE=governed`.
- Governed Ask (`ATLAS_ASK_MODE=governed`): Ask reads only through the Atlas Catalog, always runs in analysis mode without web, storage or engine access, and supports egress tiers E0-E3.
- Python steps take `run_timeout=<seconds>` on `@transform`, `@feature_group` and `@second_order_aggregation`, and `SEEKNAL_PYTHON_TIMEOUT` sets the default for all Python steps. Without either, a step may still run for 30 minutes. The time-out error names both settings.
- Experimental: `seeknal run --remote` and `seeknal runs`, behind `SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1`; needs an Atlas with the remote-run API, which released Atlas versions do not have yet.

### Changed
- **Breaking:** `seeknal run` now checks each step's `audits:` after the step, on the result this run wrote and before anything is written to PostgreSQL or Iceberg. A failing `severity: error` audit fails the step and the run; `severity: warn` prints a warning. An audit that cannot run fails the step. A rule on an input with no rows passes and is listed as a data quality warning. Before, only `seeknal audit` checked them.
- **Breaking:** A Python file that cannot be read stops `parse`, `plan`, `env plan` and `run` with an error that names it, also with `--continue-on-error`; before, its steps were dropped. A transform, feature group or second-order aggregation that returns `None` or an object that is not a DataFrame fails. Every Python step reruns once after the upgrade, and when its code or script header changes (not comments or formatting).
- While Seeknal reads Python files, the project root is on `sys.path`, so a step can import a package from the project.
- Seeknal Ask runs on pydantic-deep 0.5.1 and pydantic-ai 2. Seeknal now needs Python 3.11.5 or newer, pydantic 2.12.5 or newer, pydantic-deep 0.5.x and pydantic-ai-slim 2.80 to 2.82. Chats saved with 2.15 resume as before.
- pydantic-ai's startup banner and daily update check are turned off.
- Ask no longer runs scripts that come with a skill. Skills and their files still load.
- The agent and its subagents can also search and delete their own memory notes, and a subagent can ask the main agent a question. In team mode, members read the project with the same tools as `research` instead of general file tools.
- With `auto_summarization` on, the agent no longer has a tool to search the summarized part of the conversation.
- Ask skips `SEEKNAL_ASK.md`, context files, SQL pairs, source context and Ask tests that are links to files outside the project, and does not write memory or plans through such links.
- Ask's tools for context files, SQL pairs, Ask tests, preferences and file imports also refuse `.env` and `profiles.yml` when they are reached through a link or under another name.
- **Breaking:** `seeknal run --nodes` runs only the named nodes, as its help says, plus any upstream node that has no stored result yet, so a named node also works in a new project. The rules that check a node of the run still run when all their inputs are in the run or built; the other nodes after the named ones no longer do. Add `--with-downstream` to run them, for example in scripts that use `--nodes source.x` to refresh everything after it. `DAGRunner.run(nodes=...)` and `print_plan` work the same way and take `with_downstream`; they no longer add the project's other rules.
- Feature groups of `seeknal run` are stored in the project's `target/offline_store/`, not in `/tmp/feature_store/`, which all projects and users shared and which the system can clear. The first time a feature group that an earlier version ran runs again, the project's features in `/tmp/feature_store/<project>` are copied there once; the old folder is left in place.
- **Breaking:** `OfflineStoreDuckDB()` and `OnlineStoreDuckDB()` without a path, and so `FeatureGroupDuckDB` and served online tables, now use `~/.seeknal/feature_store` and `~/.seeknal/feature_store_online` (`$SEEKNAL_BASE_CONFIG_PATH/feature_store` or `$XDG_DATA_HOME/seeknal/feature_store` when set), not `/tmp`. Data in `/tmp` is not moved; to keep using it, pass the path: `OfflineStoreDuckDB(value=FeatureStoreFileOutput(path="/tmp/feature_store"))` or `OnlineStoreDuckDB(value=FeatureStoreFileOutput(path="/tmp/feature_store_online"))`. `seeknal delete-table` removes the files of online tables only from the new folder. To read the features of `seeknal run` from Python, pass `path="<project>/target/offline_store"`.
- Grant checks in the Atlas runtime now match Atlas Serving: strict JSON (duplicate keys refused), typed claims (`max_rows`, `execution_timeout_seconds`, `act`, table rules), and more than one accepted issuer. Governed DuckDB sessions use the same settings as Serving (single-arrow lambdas, no statistics propagation). A refused grant now raises `GrantTokenError` as documented.

### Fixed
- In Ask `execute_python`, `conn.query()`, `conn.table()`/`conn.view()`, relation builders such as `.filter()`, `.project()` and DuckDB 2's `.group_by().agg()`, and a relation's `.query(name, sql)` now use the same read-only SQL check as `conn.sql()`; `conn.execute()` and `conn.register()` return the checked `conn`. A relation's `.query()` needs a name that is not already a project table or view; a name an earlier `.query()` made may be used again. Connection and relation methods that read files or write (`conn.read_csv`, `rel.to_parquet`, `rel.create_view`, ...) are not available there, nor is `conn.values`, and `conn.close()` does nothing.
- `seeknal run --parallel` gives each node of a layer its own DuckDB database, run settings and spill folder, so parallel runs no longer hang or crash, and it builds the entity feature store like a normal run.
- With DuckDB 1.4.x, `seeknal repl`, Ask and a run could read the old rows of a Parquet file that was rewritten within the same second at the same size. Seeknal now turns DuckDB's external file cache off on 1.4.x; DuckDB 2 does not have the problem and keeps it on.
- With DuckDB 2, a feature group `transform:` and Ask Python code that calls `conn.sql()` or `conn.register()` no longer stop with "connection has an unfinished result" when an earlier query left a result unread.
- `seeknal env apply` (and `seeknal run --env`) exits with an error when a step failed. `seeknal env promote` refuses an environment until its current plan has an apply that succeeded: after a new plan, or an apply that failed or stopped. Before, apply exited 0 and a promote copied the results of an earlier apply.
- `seeknal env promote` promotes a changed aggregation; it stopped with "missing outputs". Promoting one environment to another and then to production now updates production; it updated 0 files.
- A `model` step in `seeknal run` now reads its input from the upstream step's stored result instead of looking for a file named after the input kind under `target/state/` or `target/source/`.
- `seeknal run --retry` now retries steps that raise an exception (such as a failing SQL transform) and runs retries even without `--continue-on-error`. Steps that keep failing still fail the run, and Iceberg commits that need reconciliation are still not retried. `DAGRunner.run(retry=...)` behaves the same way.
- In a Python step, `ctx.ref("aggregation.<name>")` reads the aggregation's stored result. `ctx.ref` on a rule, exposure, semantic model, metric or model now says that such steps store no table, instead of "not found".
- `seeknal ask chat` now shows the tokens and cost so far in the chat when cost tracking is on, or "unknown" for a model with no known price.
- In connected-source analysis mode, the agent's tool calls run one at a time, as intended.
- With Atlas rules on (`ATLAS_GOVERNANCE=enforce` or `seeknal auth config set --governance`), `seeknal run` and `seeknal env apply` no longer send every source to Atlas's retired access check, which refused all of them, local files included. Sources that are not Atlas tables run as usual. An Iceberg source counts as an Atlas table unless you list its catalog as your own (`seeknal auth config set --own-iceberg-catalog <address>` or `SEEKNAL_OWN_ICEBERG_CATALOGS` in your shell; a project's `.env` cannot set it). Such a source is refused with one sentence and left out together with the steps that read it, also from a stored copy; the rest runs and the run ends with exit code 1. Reading Atlas tables in a local run with the rules on comes in a later version.
- `seeknal atlas governance stats`, `policies`, `violations`, `access-requests` and `audit-logs` use the configured Atlas address (`ATLAS_API_URL` or `seeknal auth config set`, also with https) and sign in like the other Atlas commands, and they say when Atlas asks for a login or an administrator. `--host` and `--port` now only point a command at a local test server, without sign-in.
- `seeknal gov request-access` and `seeknal dataset request-access` ask you to run `seeknal auth login` instead of sending a request without a login, and `gov request-access` renews an expired login once.

## [2.15.5]

See the [2.15.5 release notes](docs/releases/2.15.5.md).

### Fixed
- On a new install, every subagent of `seeknal ask chat` (`lineage_investigator`, `planner` and `research`) stopped with a `read_memory` tool name conflict, and the main agent had to do the work itself. Subagents now run with every supported pydantic-deep version.

### Changed
- Subagents of `seeknal ask chat` have the same tools with every pydantic-deep version: they read the project with the tools of the main agent, and `planner` can also ask a question and save a plan. They do not run shell commands and, besides plans and Ask's memory notes, do not write files.

## [2.15.4]

See the [2.15.4 release notes](docs/releases/2.15.4.md).

### Fixed
- With DuckDB 2, `seeknal run` stopped with `unfinished result from execute()` when a second-order aggregation and a feature group read the same aggregation and the feature group ran first. The second-order aggregation now runs in the same run.
- `seeknal ask chat` no longer prints `AgentRun.usage is no longer a method` on every turn, or `AgentRunResult.usage is no longer a method` for each subagent task.
- `seeknal ask chat` no longer prints `CostTracking: failed to resolve price` on every turn for a model with no known price, unless a cost budget is set.

## [2.15.3]

See the [2.15.3 release notes](docs/releases/2.15.3.md).

### Fixed
- A YAML transform that reads another transform by name (`FROM transform.clean_orders`) failed when that transform did not run again: with `seeknal run --nodes`, with `seeknal run` after only the later step was changed, and with `seeknal env apply`. It now reads the stored result.
- A feature group whose input did not run again reported success without writing anything. It now reads the stored result of its input, and fails if there is none.
- Transforms (`FROM aggregation.daily`) and feature groups can read the result of an aggregation.
- An aggregation with `inputs:` and no `source:` reads its own input, the first one in the list, not the transform that ran last. If `inputs:` is empty or that input cannot be read, it fails.
- A feature group with an input written as plain text fails with the right form, instead of reporting success without writing anything.
- A feature group in an environment writes to the folder of that environment, `target/environments/<name>/offline_store/`, and no longer changes the features of production.
- `seeknal env promote --rematerialize` to another environment than production stops before it copies anything. Before, it wrote to production.
- With `--continue-on-error`, steps after a failed step are skipped instead of running on old data, in `seeknal run` and `seeknal env apply`.
- `seeknal env apply` uses the newest production results of unchanged steps each time, not the copies of the first apply.
- `seeknal draft --description` makes a valid draft when the text has double quotes, backslashes or line breaks, for YAML and Python. Project templates can use the new `in_quotes` filter.

## [2.15.2]

Security fix release. See the [2.15.2 release notes](docs/releases/2.15.2.md).

### Security
- This release protects the Atlas login and AI provider keys when a project is opened. Database and cloud storage logins are only partly protected, and several commands run code from the project. Only use Seeknal with projects you trust.
- Settings in a project's `.env` and `profiles.yml` are no longer trusted with the user's own credentials. Atlas addresses and tokens, proxy and certificate settings are read only from the user's environment or saved configuration. AI endpoint addresses are accepted from a project only together with the project's own key.
- Names, paths and connection settings taken from project files are quoted before they are used in SQL.
- In `seeknal dry-run` previews of YAML transforms, `seeknal query` and `seeknal audit`, SQL from a project runs without network access and must be a single query. It should use declared inputs and node outputs: opening other files directly is refused, and so is SQL that contains `COPY ... TO`. These commands no longer use a `.tmp` folder for queries that do not fit in memory. This reduces the risk but is not complete protection.
- A `custom_sql` audit must be a single query, also in `seeknal run`.
- Expected SQL in `seeknal ask test` that runs directly on PostgreSQL must be a single statement.
- `seeknal source sync`, `seeknal source connect` and the results of `seeknal ask test` cannot be written to a place outside the project, for example through a link or a source namespace.
- `seeknal dry-run` does not send a saved connection's password to a host or port that the source file sets.
- `seeknal repl`, `seeknal ask` and `seeknal dry-run` send the user's `PGPASSWORD` only to `localhost` or the user's own `PGHOST`, and a token made with the user's `KEYCLOAK_CLIENT_SECRET` only to the user's own `LAKEKEEPER_URI` (or `LAKEKEEPER_URL`). To use another server, set its address in your own shell. Values that the project's own `.env` defines still work, and `seeknal run` is unchanged here.
- A project's `.env` can no longer set `PGHOSTADDR`, `PGSERVICE`, `PGSERVICEFILE`, `PGSYSCONFDIR` or `PGPASSFILE`, and project files cannot refer to the user's `PGPASSWORD` or `KEYCLOAK_CLIENT_SECRET`.
- A project's connection profiles cannot use the user's `*_API_KEY` variables and similar personal secrets. A key that the project's own `.env` defines still works.
- `seeknal run --env` and `seeknal env apply` make the same Atlas access check as `seeknal run`.
- `SEEKNAL_PUBLISH_TOKEN` is sent only to a report server configured in the user's environment or `~/.seeknal/profiles.yml`, and `PROOF_API_KEY` only to the configured Proof server.
- Error reports no longer show the values of variables, which could include keys and passwords. The gateway's `/ask` and `seeknal repl` no longer show connection details when something fails.

### Changed
- `seeknal audit` checks the results of the last run, says so when a step has no result or no audit rules exist, and fails for an unknown step or a rule that is not valid. Failures of rules with `severity: warn` are shown but no longer make it fail.
- `seeknal consolidate` exits with code 1 if an entity could not be consolidated. It names feature groups without a result, whose columns are left out. `--prune` is no longer needed.
- `seeknal run`, `plan`, `env plan` and `consolidate` name project files that cannot be read and inputs that no step provides.

### Fixed
- Iceberg `upsert` with two or more unique keys no longer crashes from about 1,000 rows, and `upsert` with a floating-point key no longer misses rows whose key is `0.0`. An upsert on several or floating-point keys stops before the commit if the row count would be wrong.
- `seeknal audit` found no results after a normal run and could not read other steps in `custom_sql`, and `seeknal consolidate` always failed.
- `seeknal apply` updates the manifest with the same Seeknal that runs it, not another one on the `PATH`.
- `seeknal dry-run` no longer suggests `apply` after a failed preview.
- `seeknal repl` starts when `connections:` in `profiles.yml` is empty, and says which connections failed.
- `seeknal ask` explains a missing key or package in one line, and `/exit` and `/quit` end a chat.
- The gateway's `/ask` answers with a JSON error when the AI service fails. Its chat page closes every tool card and shows an answer only once.
- The charts in `seeknal dq` reports load again.
- A link that leads back to itself gives a clear message.
- Advanced Iceberg write modes work with DuckDB 2.0, which removed `arrow()` and `fetch_arrow_table()` from connections. Seeknal supports DuckDB 1.4 and 2.0.

## [2.15.1] - 2026-12-16

Security fix release. See the [2.15.1 release notes](docs/releases/2.15.1.md).

### Changed
- **Breaking**: `deploy/docker-compose.report-server.yml`, `deploy/deploy-report-server.sh`, and `docker/report-server/README.md` now default to `SEEKNAL_REPORT_SERVER_AUTH_MODE=api_key` and bind port `8787` to `127.0.0.1` (`SEEKNAL_REPORT_SERVER_BIND_ADDRESS:-127.0.0.1`), requiring `SEEKNAL_REPORT_SERVER_KEYS` or an explicit `SEEKNAL_REPORT_SERVER_AUTH_MODE=open` opt-in.
- **Breaking**: `report_server` now requires API-key authentication by default (`ServerConfig.auth_mode = "api_key"`) and refuses to start in `api_key` mode unless `SEEKNAL_REPORT_SERVER_KEYS` is configured; to keep the old unauthenticated behavior, set `SEEKNAL_REPORT_SERVER_AUTH_MODE=open`.

### Security
- Enforce a tarball header-type allowlist (`0`, `\0`, `5`, `x`, `L`), a three-class pax record key policy (allowing `path`, `size`, `mtime`, `uid`, `gid`, `uname`, `gname`; ignoring and stripping `atime`, `ctime`, `comment`, `SCHILY.*`, and `LIBARCHIVE.*`; refusing `GNU.sparse.*`, `linkpath`, `hdrcharset` with a typed non-UTF-8 message, and unknown keys), sparse hook guards (`_proc_sparse`, `_proc_gnusparse_00`, `_proc_gnusparse_01`, `_proc_gnusparse_10`), and an 8-header cap on consecutive extended headers (`x`/`L`) before `tarfile` allocates sparse maps or recurses deeply (S1, S1b, S1c, S2).
- Prevent path traversal in report server asset serving (`GET /r/<slug>/<path>` and `LocalFilesystemStorage.open_asset`): reject NUL bytes, backslashes, `..` segments, and absolute paths, and verify that the resolved candidate path stays strictly inside the resolved slug directory before serving or opening files (H1).
- Bound decompressed tarball reading by stream position (`max_unpacked_bytes + max_tar_members * 4096 + 1 MiB`) and cap individual pax (`x`/`g`) and GNU longname/longlink (`L`/`K`) header payloads at 64 KiB before `tarfile` allocates header buffers in memory (H2, S4).
- Reject blank or whitespace-only entries in `ServerConfig.api_keys` (`SEEKNAL_REPORT_SERVER_KEYS`) at validation time and refuse empty bearer tokens in `require_publish_auth` (L1).
- Atlas-governed cells enforce governance again: `ATLAS_ASK_MODE=governed` or `ATLAS_RUNTIME_MODE=governed` now turns on Atlas access checks and masking regardless of `ATLAS_GOVERNANCE` (which cannot switch it off). Atlas sets these modes in Ask sandbox and run Job pods and never sets `ATLAS_GOVERNANCE`, so 2.15.0's opt-in would otherwise leave governed cells unenforced.

### Fixed
- Move report server `/publish` spool directory creation and `SpooledTemporaryFile` initialization inside the `try`/`finally` block after `semaphore.acquire()` so setup failures cannot leak a concurrency slot, and map `RecursionError` to a typed HTTP `400` response (S2, S3).
- Cap concurrent report server `/publish` requests with a non-queueing `asyncio.Semaphore` (`max_concurrent_publishes`, `SEEKNAL_REPORT_SERVER_MAX_CONCURRENT_PUBLISHES`, default `4`, returning HTTP `503` with `Retry-After: 1` when full), spool upload bodies into `tempfile.SpooledTemporaryFile` under `data_dir` rather than double-buffering in memory, catch `MemoryError` during extraction, and clean up extracted report directories if the database commit fails (M1, L2, L3).
- Enforce streaming tarball resource caps (`max_tar_members=10_000`, `max_unpacked_bytes=512 MiB`, `max_path_depth=32`, `max_member_name_length=1024`) and NUL-byte checks before extraction, stream `/publish` request bodies with early `413` enforcement and `400` validation for invalid `Content-Length`, run extraction off the async event loop, normalise fallback member modes with writable failure cleanup, and map extraction `OSError`/`ValueError` to path-safe `400` responses and logs.
- Enforce version-independent tarball member safety checks in the report server before extraction (rejecting absolute POSIX/Windows/UNC paths, `..` components, symlinks, hardlinks, devices/FIFOs/special files, and resolved destination escapes), layer `tarfile`'s `"data"` filter when available, and return typed 400 responses for `TarSafetyError`, `tarfile.FilterError`, and corrupt `tarfile.TarError` uploads without leaking server filesystem paths.
- Reject unimplemented `kind: exposure` with `type: database` (any case) during config/schema/dry-run/CLI validation (including `env apply` / `env apply --dry-run` and a YAML-only `seeknal validate` scan that does not import user Python files) and fail loudly at run time (including dry-run, legacy runner, and heartbeat execution) instead of returning a no-op success with `records_sent=0`, guiding users to `materializations:` (`type: postgresql` or `iceberg`) or `type: file` exposures. One database exposure anywhere in the project fails the whole run or plan at validation, before any node runs.
- Make `type: postgresql` materialization targets required by default across `transform`, `source`, `python`, and `feature_group` executors so a failed PostgreSQL write marks the node `FAILED` (naming the failed target label, target type, and `failure_category`, with DSNs/passwords scrubbed from logs, metadata, and error messages) and causes `seeknal run` (sequential and `--parallel`) to exit non-zero; support `required: false` to opt a PostgreSQL target back into best-effort execution while keeping other targets running in list order without rolling back targets that succeeded.
- Prefect fallback decorators (used when Prefect is not installed) now expose `.fn` like real Prefect tasks and flows, so `run_node_task.fn(...)` works without Prefect.

## [2.15.0] - 2026-12-15

See the [2.15.0 release notes](docs/releases/2.15.0.md).

### Added
- Ontology context for Seeknal Ask: a reviewed native ontology document in `context/ontology/` gives Ask business terms, physical bindings and joins through `list_ontology_terms`/`read_ontology_term` and pre-matched hints. SQL pairs are pre-matched as well and an exact pair takes precedence. In an Atlas deployment, terms are filtered by the caller's Atlas Ask session (`GET /api/ask/v1/schema`) and governed ontology projects run Ask in analysis mode. Without a `context/ontology` directory no ontology tool is registered and no Atlas configuration is read.
- `upload_to_s3` file mode: `upload_to_s3(filename, file_path=...)` uploads an existing project-local `.csv`/`.xlsx` file (25 MB cap) through the same presigned download flow as the SQL and data modes.
- Premises-worker governed Atlas read: a gateway work item carrying an `atlas` block (`catalog_url`, `ask_session`, `tables`) gives that run `query_atlas_table` and `describe_atlas_table`, which query Atlas `POST /api/ask/v1/query` and `GET /api/ask/v1/schema` under the caller's scoped Ask session. The session secret is redacted from events and errors. Work items without the block are unchanged.

### Changed
- **BREAKING:** Atlas governance enforcement is now opt-in. Access checks and masking in `seeknal run`, Ask `execute_sql`/`upload_to_s3` and source previews apply only when Atlas is configured **and** `ATLAS_GOVERNANCE=enforce` is set (or `seeknal auth config set --governance`). Deployments that relied on `ATLAS_API_URL` alone to enforce governance must add the opt-in. `seeknal atlas governance check` and the `seeknal dataset` commands keep working whenever Atlas is connected.
- The REPL always attaches and lists the Atlas catalog from `seeknal repl` (interactive and `-e`). Ask, the Ask test runner, `seeknal source` and `seeknal document` attach it only when governance is opted in, so merely configuring Atlas no longer adds a catalog request, or a network timeout, to every Ask session. Governed Ask keeps querying `atlas.<namespace>.<table>` as in 2.14.

### Removed
- Legacy `atlas-data-platform` CLI commands: `seeknal atlas info`, `seeknal atlas api start` and `seeknal atlas api status`, the `pip install seeknal[atlas]` placeholder, and the commented-out `atlas` extra. The Atlas platform is deployed separately; `seeknal atlas governance` and `seeknal atlas lineage` remain.

### Security
- `upload_to_s3` file mode is refused while an Atlas governance gate is active, because file bytes cannot be masked.
- `upload_to_s3` file paths go through the shared project path validator: traversal is stripped, paths must stay inside the project (absolute paths only when they resolve inside it), symlink escapes, sensitive files and raw ontology files are rejected. The file's extension is appended to the download filename when missing (so an `.xlsx` is never downloaded as `.csv`), and empty files are rejected.
- PostgreSQL passwords no longer reach run logs, warnings, error messages or tracebacks ([#145](https://github.com/mta-tech/seeknal/issues/145)). DuckDB embeds the full connection string in a failed `ATTACH` error; every Postgres `ATTACH` (materialization, schema creation, sources, watermarks, dry-run preview, REPL, connection test) now goes through one helper that masks the error and drops the original exception. `mask_password` also covers quoted values, any letter case and `@` inside URL passwords, and libpq values with spaces or quotes are now quoted correctly, so such passwords no longer break the connection string.

## [2.14.0] - 2026-10-28

### Added
- Configurable per-turn tool-call limits for read-only Seeknal Ask analysis across synchronous, streaming, quiet/non-TTY, Prefect, and gateway paths.
- Optional LLM sampling settings (`temperature`, `max_tokens`, `top_p`, and `seed`) under `agent_harness.model_settings`, with explicit Python caller overrides.
- HTTP worker event IDs (`X-Seeknal-Event-Id`) and completion loss fields: `dropped_event_count`, `answer_dropped`, `done_dropped`, `undelivered_events`, and `undelivered_evicted_count`.
- Persistent completion delivery carrying the full answer, with an absolute 90-second deadline across requests and sleeps. Shutdown uses one completion attempt bounded to five seconds.
- Built-in gateway reconciliation: replay undelivered `ask_user`, `visualization`, and `upload_complete` events in order, then a dropped non-empty answer, then dropped `done`. Partial replay retries skip already accepted entries; results retain replay metadata.
- CI-equivalent Docker test runner and [HTTP worker protocol documentation](docs/reference/gateway-worker-protocol.md).

### Changed
- Fold the unreleased 2.13.1 patch (PRs #112, #113, #114) into 2.14.0: dependency floors and Docker build fixes ship with this minor release.
- Enforce patched dependency floors for pydantic-ai-slim (1.107.4, retaining the 1.x cap), fsspec/s3fs (2026.6.0), aiohttp (3.14.4), multidict (6.9.1), Mako (1.4.2), and optional Prefect's Apprise (1.11.0). Refresh their required lock closure and enforce the aiohttp floor in gateway/worker image installs.
- Bound replay to five events and 16,384 UTF-8 JSON bytes per event. Preserve fitting payloads; oversized or unserializable payloads become `{type, payload_truncated: true, original_bytes}` placeholders without `data`. Evict charts before clarifications and report evictions.
- Update release and upgrade documentation for 2.14.0. See the [2.14.0 release notes](docs/releases/2.14.0.md).

### Fixed
- Synchronous Ask/Prefect and quiet/non-TTY execution now handle exhausted tool budgets with a no-tool evidence-synthesis pass and deterministic fallback.
- Accept positive integers, integral floats, and integer strings for `tool_call_limit`; default invalid, boolean, fractional, non-finite, or non-positive values to 24. Full-mode tool calls remain unbounded, with a warning once per process per project when the setting is ignored.
- Retry transient event delivery failures for up to three attempts with backoff and jitter; retry `429`/`5xx`, abort vanished work on `404`/`410`, and do not retry other `4xx`. After delivery fails, degraded mode drops non-critical events while preserving critical retries until a successful POST restores normal delivery.
- Keep initial and periodic poll failures at WARNING, or ERROR for rejected worker tokens, and log recovery. Polling retains exponential backoff capped at 30 seconds plus jitter.
- Reserve event IDs before publication and commit only after acceptance, including Redis publication. Failed publishes release reservations; in-flight duplicates receive retryable `503`, while accepted duplicates return success without republishing.
- Close the inner agent generator in its owning task before releasing the session lock, including abort and cancellation. Cleanup failures during consumer shutdown no longer yield or replace the exit.
- Use one shielded terminal `done` publication across cancellation races. Only close/hard cancellation applies a one-second deadline and drains the publisher before unlocking; slow normal completion remains supported and terminal delivery failures preserve original agent errors.
- Bound worker shutdown terminal delivery and cancellation draining. If terminal delivery times out, count the missing `done` and request reconciliation through completion.
- Log gateway run failures with full tracebacks and session/tenant context.
- Preserve explicit empty model settings and ignore malformed or out-of-range YAML sampling values before provider calls.
- Include CLI documentation in Prefect and gateway Docker build contexts so Hatch can package the wheel's required documentation files.
- Exclude `.env`, `.env.*`, local agent state, virtual environments, `node_modules`, worktrees, and lane reports from Docker test contexts using shared tar/ignore rules; remove temporary contexts on exit.

## [2.13.0] - 2026-10-20

Released from [PR #111](https://github.com/mta-tech/seeknal/pull/111).
See the [release notes](docs/releases/2.13.0.md) and [upgrade guide](docs/cli/upgrade.md).

### Added
- Conditional Iceberg upserts with `when_matched_update_if`, declared target `compare_columns`, and independent `when_not_matched: insert|skip` across profiles, YAML, decorators, and feature-store output. False or NULL predicates preserve existing rows; skipped-row metrics appear in materialization results and run state.
- Bundled `seeknal docs iceberg-upsert` guidance, including version ordering, backfills, defaults, and synthetic verification examples. Installed CLI documentation is included in wheel/sdist and takes precedence over the current project's docs.
- `seeknal docs upgrade` covers 2.12.1-to-2.13.0 migration, configuration precedence, changed rerun behavior, and compatibility limits.

### Fixed
- Contain broker-supplied tenant and session identifiers within their storage directories, rejecting malformed, absolute, traversal, and symlink paths resolving to or outside the storage base in session and pairing stores.
- Preserve the observed Iceberg snapshot when committing conditional upserts, so an intervening writer produces a conflict rather than committing a stale predicate decision; internal PyIceberg commit retries are disabled for this guarded transaction.
- `seeknal run --date` now sets "today" for every date function: `{{ today(-1) }}`, `{{ yesterday }}`, `{{ month_start }}` and `{{ year_start }}` counted from the real date and ignored `--date`, which broke backfills. `--date` uses the existing date validation (years 2000-2100, at most 365 days ahead).
- YAML transform SQL is resolved even when the node has no `params:` block and no CLI flags are given; `{{ today }}` used to reach DuckDB unresolved.
- A source's `table:` (YAML) / `table=` (Python `@source`) is now templated, so `data/orders_{{ today }}.csv` works.
- Python `@transform` / `@feature_group` keyword params (e.g. `run_day="{{ today }}"`) now reach `ctx.params` / `ctx.get_param()`, with CLI values (`--date`, `--params`) replacing declared keys. They were dropped before, so Python nodes could not see run parameters. Python `@source` params are now resolved too. Only `{{ }}` strings change; other values keep their Python types.
- Feature groups and second-order aggregations re-run when their resolved `params` change (e.g. a new `--date`), like transforms and sources already did.
- A non-string `--params` value (e.g. `{"limit": 5}`) for a declared param no longer crashes DAG parsing, and an unknown function such as `{{ foo(1) }}` is left as written instead of losing its braces. A `today` passed via `--params` is validated like `--date`.
- The Lakekeeper catalog URI env var is now read consistently. The Iceberg source, REPL, dry-run preview and snapshot metadata read only `LAKEKEEPER_URL`, while Iceberg materialization and the credential manager read only `LAKEKEEPER_URI`, so setting one name left the other path without a catalog. Every path now accepts both: `LAKEKEEPER_URI` is canonical and `LAKEKEEPER_URL` is an alias (used when `LAKEKEEPER_URI` is unset or empty).
- SQL transforms publish schema-preserving intermediate parquet files for zero-row results, replacing stale output and allowing downstream transforms to process empty batches.
- Capture the last SELECT result once and bind the transform view to its published parquet, preventing recursive `input_0` references and preserving results when later SQL drops a temporary input table.
- Publish intermediate files through an atomic replacement and fail the node on publication errors instead of continuing with stale data.

### Changed
- Because transform SQL is now always resolved, `{{ env:VAR }}` without a default fails the build when `VAR` is unset (it previously reached DuckDB as literal text when the node had no `params:` and no CLI flags were given). Use `{{ env:VAR|default }}`.
- One-time re-run after upgrading for Python nodes that declare decorator params, and for feature groups / second-order aggregations with `params`, since those params are now part of the node fingerprint.

## [2.12.1] - 2026-09-23

### Fixed
- Iceberg `append`/`overwrite` materialization now honours each node's `warehouse:`. A run attached every write under one fixed DuckDB alias (`iceberg_catalog`), so the first warehouse attached bound the whole run: later nodes' rows landed in that warehouse and overwrote same-named tables (FIX-11 b). Each (catalog endpoint, warehouse) now gets its own alias, and an existing alias is verified before reuse (re-attached if it points at another warehouse; refused if it is not an Iceberg attachment).
- Iceberg `overwrite` is now atomic: `DELETE` + `INSERT` run in one transaction, so a failed insert (e.g. a schema mismatch) keeps the previous rows instead of leaving the table empty. A failed commit is logged as an unknown outcome.
- Materialization logs now name the target warehouse (`Iceberg target: warehouse=… table=… alias=…`).
- Quote-escape warehouse, endpoint and token values in Iceberg `ATTACH` statements, and escape embedded double quotes in quoted identifiers.
- Feature-store Iceberg writes and deletes (`OfflineStore`, basic modes) called a non-existent `DuckDBIcebergExtension.create_rest_catalog` and always raised `AttributeError`; they now attach the catalog with the existing API.
- Out-of-the-box install without the optional `spark` extra: DuckDB feature groups no longer import Spark, so `seeknal run` pipelines with feature groups work on a default install. `engine: spark` feature groups work again (they raised `NameError`) and report a clear `seeknal[spark]` hint when Spark is missing; Spark-only CLI commands (`version list/show/diff`, `delete feature-group`, `clean`, `debug`, `validate-features`) print the same hint instead of a `ModuleNotFoundError`.
- Dependencies: `duckdb>=1.4.4` (1.4.3 could not read pandas 3 text columns) and `sqlmodel<0.0.45` (0.0.45 rejects the naive timestamps stored by Seeknal's metadata models).

### Changed
- `seeknal run` refuses `--full` combined with `--tags`, `--nodes` or `--types` (it silently ran every node) and lists the upstream nodes that `--tags` adds to a run. The Ask `run_pipeline` tool no longer combines `full=True` with `nodes`.

## [2.12.0] - 2026-09-17

### Added
- Iceberg `upsert` materialization with explicit unique keys for SCD Type 1 dimensions and keyed fact updates.
- Iceberg `insert_overwrite` materialization for complete incoming identity partitions, preserving partitions outside the batch.
- Shared YAML/Python/feature-store configuration, strict input validation, snapshot evidence, and a configurable Arrow batch-size limit for both modes.
- Interactive visual documentation and real PostgreSQL/Lakekeeper/S3 validation evidence using synthetic BPOM-style data.

### Fixed
- Preserve the selected profile and required-failure status across materialization paths, including profile-inherited modes.
- Suppress automatic CLI and runner retries after conflicting or uncertain Iceberg commits, retaining machine-readable failure categories.
- Reject null, duplicate, and non-finite upsert keys before catalog mutation.

## [2.11.1] - 2026-08-28

### Changed
- Bump package version to 2.11.1 across `pyproject.toml`, `__init__.py`, and project documentation.

## [2.10.0] - 2026-06-10

Atlas data-access governance — first-class, config-activated access enforcement for
`seeknal run` and the Ask SQL path, plus the requester/owner access-request CLI loop.
Previously available only on the `feat/atlas-access-request-flow` branch; now mainline.
Also ships the heartbeat daemon, deeper Atlas/DataHub catalog integration, Ask access
policy with an admin approval loop, and two auth/packaging fixes for the failures hit
in real projects (apply rejecting logged-in users; wheels crashing on import).

### Added

- **Config-activated runtime governance gate** — when `ATLAS_API_URL` is set, a pre-run
  access check enforces `can_select` (via the Atlas backend / OpenFGA) for every source
  node a run reads. Denial aborts the run with exit code 1 and a `seeknal gov
  request-access` hint, **before any data is read**. With `ATLAS_API_URL` unset the gate
  is a no-op — fully backward compatible.
- **`seeknal gov request-access <table>`** — request access to a governed dataset through
  the Atlas governance API (`--reason`, `--access read|write`, `--duration`).
- **`seeknal auth login` / `status` / `logout`** — authenticate against the Atlas Keycloak
  realm via PKCE loopback; credentials are cached at `~/.config/seeknal/credentials.json`
  and supply the per-user identity (token + `sub`) used for access checks.
- **Governed Ask SQL execution** — `execute_sql` / REPL reads run through the same
  access-check and apply column masking when the backend reports masked columns.
- **`seeknal heartbeat` daemon** — HEARTBEAT.md-driven polling daemon (`start` /
  `tick` / `status` / `review`): scans inbox folders, ingests new files (smart
  classification, quarantine review), runs the DAG + exposures, and records each tick
  to `target/heartbeat/runs.jsonl`. Scaffolded by `seeknal init`; now actually
  included in published wheels (see Fixed).
- **DataHub-backed `seeknal atlas lineage show`** — real upstream/downstream lineage
  read through the Atlas catalog (shares the `seeknal dataset lineage` resolvers);
  `atlas lineage publish` routes through the always-available contract client, so
  neither needs the optional `atlas-data-platform` package.
- **`seeknal dataset annotate --term / --domain`** — upsert glossary terms (unioned
  with existing) and the business domain (`--domain ''` clears it) alongside tags,
  description, and owners.
- **Richer apply-time asset metadata** — node `owner`/`owners` and column
  descriptions/types from YAML are forwarded to Atlas/DataHub so applied datasets get
  ownership and schema metadata instead of arriving unassigned.
- **Ask access policy + `seeknal admin`** — role-based access rules for Ask
  (roles/registry/middleware) with a pending-approval queue managed via the new
  `seeknal admin` command group; new `extract_finance_document` and
  `write_seeknal_project_asset` agent tools and a `prepare-seeknal-project` builtin
  skill.
- **Gateway media + file ingestion** — `/ask` accepts image attachments for vision
  OCR and generic file uploads with tabular staging.

### Fixed

- **`seeknal apply` rejected logged-in users** — the Atlas contract client only read
  `ATLAS_API_TOKEN` and never the credentials written by `seeknal auth login`, so
  apply failed with `{"detail":"Missing authentication token"}` even after a
  successful login. It now resolves the token like the governance gate and catalog
  client (explicit service token wins, else the stored user token), transparently
  refreshes once on HTTP 401 and retries, persists rotated tokens, and surfaces an
  actionable hint (`Run \`seeknal auth login\``) for logged-out/expired sessions
  instead of the raw backend error.
- **Published wheels crashed on startup (`ModuleNotFoundError:
  seeknal.cli.heartbeat`)** — the heartbeat module (and the lazily-imported
  `workflow.manifest_builder` / `iceberg.ingest_writer`) existed only locally and
  were missing from release builds; v2.9.7's unguarded import killed `seeknal
  --version` on a clean install. The modules are now tracked and optional command
  groups are import-guarded so the CLI degrades gracefully.

### Notes

- Activation is opt-in via `ATLAS_API_URL` (+ `KEYCLOAK_ISSUER` for login). The gate fails
  **closed** on denial; set `ATLAS_FAIL_OPEN=true` to allow on transport error.

## [2.9.7] - 2026-06-01

Ask agent harness robustness + table-name discoverability — fixes that make
`seeknal ask chat` reliable for multi-turn consultant use and let the agent query
the friendly node names it is shown.

### Fixed

- **Ask chat crash on context compaction (F1)** — the `auto_summarization` history
  processors could leave the message history ending in a `ModelResponse`, tripping
  pydantic-ai's "Processed history must end with a `ModelRequest`" invariant and
  crashing ~27% of chat / ask-test turns. A final `ensure_trailing_model_request`
  history processor now guarantees the invariant; `stream_ask` and the gateway
  `_generate` degrade gracefully on `UserError` / `UnexpectedModelBehavior` instead
  of crashing; the Ask `FunctionToolset` now allows `max_retries=3` so one SQL
  self-correction retry no longer kills the turn. `auto_summarization` now defaults
  OFF in `seeknal init` and the config default, and is crash-safe to re-enable.
- **Fabricated answers in `ask test` mode (F3)** — `testing.run_agent_answer` did not
  seed the per-turn governor, so `current_question` stayed `None` and the grounding /
  anti-fabrication guards silently disabled. It now calls `reset_report_approval` +
  `reset_turn_governor`, mirroring the live chat/gateway paths.
- **Stale `__version__`** — `seeknal.__version__` was 2.9.5 while `pyproject.toml`
  was 2.9.6; both now track the release version.

### Added

- **Clean table-name aliases (F2)** — nodes registered as `transform_X` / `source_X` /
  `model_X` are now also queryable under their bare node name (`X`) via a final
  catalog-aware registration pass in the REPL, so the name the Ask agent is shown in
  the manifest / `list_tables` is the name it can query. Aliases never shadow a real
  relation (legacy cache view, consolidated `entity_`, `ingest_`, or attached table);
  base-name collisions resolve deterministically (`source_` before `transform_`).

## [2.9.6] - 2026-05-24

Heartbeat smart-inbox loop — three seeknal-core bugs that blocked
`seeknal heartbeat tick` from completing the full
Scan → Ingest → DAG → Exposure loop for any project with transforms,
plus a UX cleanup to the verbatim re-ask gate.

### Fixed

- **`Manifest` adjacency cache invalidation** (`seeknal.dag.manifest`) —
  partial per-node `pop` left stale entries for transitively-affected
  nodes, but the lazy rebuild in `get_upstream_nodes` /
  `get_downstream_nodes` only fires when the cache dict is *entirely*
  empty. Popped keys then fell through to `.get(node_id, set())` and
  silently reported zero neighbors, so Kahn's algorithm in
  `DAGRunner._get_topological_order` misreported acyclic DAGs as cyclic
  (`"DAG contains cycles"`). Now clears both caches in one shot on every
  mutation. Regression test in `tests/dag/test_manifest.py`.
- **`heartbeat/runner.py::_run_dag` AttributeError** — referenced
  `summary.fingerprints`, which is not on `ExecutionSummary`. Now reads
  from `runner._current_fingerprints` (where `DAGRunner` actually stores
  the per-node fingerprints it computed this run) and maps each to its
  `.combined` hash, so `DagResult.fingerprints: dict[str, str]` populates
  correctly.
- **Cached transform-input view registration**
  (`workflow/executors/transform_executor.py`) — `_load_views_from_inputs`
  was creating views as quoted-literal `"source.x"`, while the existence
  check in the same method and every transform SQL reference
  `source.x` schema-qualified. DuckDB parses unquoted `source.x` as
  `schema.table`, so incremental DAG re-runs hit
  `Catalog Error: Table with name x does not exist`. Now emits
  `CREATE SCHEMA IF NOT EXISTS "kind"` + `CREATE OR REPLACE VIEW
  "kind"."name"`, matching the rest of the executor.

### Changed

- **Verbatim re-ask gate is a silent passthrough**
  (`ask/agents/tools/_context.py`) —
  `build_verbatim_restate_response(prior_answer)` now returns
  `prior_answer` unchanged. The old bilingual banner ("Pertanyaan ini
  sama dengan giliran sebelumnya / This question is the same as the
  prior turn") is gone. `seed_prior_turn_from_history` is triple-ask
  safe by construction — a restate is byte-identical to the canonical
  answer, so re-seeding can never compound. Gate tests
  (`tests/ask/test_verbatim_restate_gate.py`) updated for the no-banner
  behaviour.
- **Heartbeat success-notification log**
  (`heartbeat/tick_notifier.py`) — emits
  `[heartbeat] tick notification delivered to chat <id>` when the
  Telegram POST returns `ok=true`. Used as an assertion target by the
  heartbeat QA scenarios.

### Docs

- `docs/cli/heartbeat.md` is now part of the published CLI reference,
  listed in `docs/cli/index.md` under a new **Smart Inbox / Daemon**
  category alongside the existing Servers & APIs section.

## [2.9.5] - 2026-05-21

Ask agent reliability — PostgreSQL EXTRACT pushdown, psycopg2 oracle path,
verbatim-restate gate, and connection / assertion hardening.

### Added

- **`_rewrite_for_pg_pushdown` in `execute_sql.py`** (closes #64) — transforms
  `EXTRACT(YEAR/MONTH+YEAR/QUARTER+YEAR/DAY+MONTH+YEAR FROM col) ∈ {=, !=, <>,
  IN, BETWEEN}` to half-open date-range form so DuckDB's `postgres_scanner`
  can push the filter to PostgreSQL instead of full-table-`COPY`-ing then
  filtering locally. Step-0 masking guards string-literal / `--` / `/* */`
  false positives; boundary years (1..9999), invalid date triples (Feb 29
  non-leap), inverted `BETWEEN`, and dedup `IN (2023, 2023)` are all handled.
  Wired into `_repair_common_sql_before_execution` so `execute_sql_pair` (via
  delegation) and ad-hoc agent SQL both benefit; `_sql_pair_drift_notice`
  normalizes both sides through the same rewrite to prevent spurious drift
  warnings on `EXTRACT`-based pairs.
- **`seeknal.ask._pg_oracle` module** (closes #64) — `detect_pg_only_namespace`,
  `resolve_pg_dsn`, `strip_namespace`, `execute_via_psycopg2`. `execute_expected_sql`
  in `testing.py` routes PG-only oracle SQL through `psycopg2` directly for
  server-side ground truth, with deterministic namespace-scan routing
  (multi-source SQL falls back to DuckDB with the rewrite applied; psycopg2
  execution errors surface as `SqlOracleResult.error`, never silent fallback).
  Uses `contextlib.closing(...)` + `autocommit=True` + `set_session(readonly=True)`
  set before any cursor; distinct timing label `execute_sql_pg_direct`.
- **TCP keepalives on `PostgreSQLConfig`** (closes #67) — four new fields
  (`keepalives=1`, `keepalives_idle=30`, `keepalives_interval=10`,
  `keepalives_count=3`) emitted by `to_libpq_string()`. Keeps connections
  alive over SSH tunnels and VPNs with idle-timeout policies during
  long-running queries. Tunable via DSN query params (`?keepalives_idle=60`)
  or `profiles.yml`; set `keepalives=0` to disable.
- **Verbatim re-ask short-circuit gate** — when Turn N's normalized question
  equals Turn N-1's, bypass LLM/tool dispatch and return the prior answer
  with a bilingual (Indonesian / English) restate prefix. Lives in
  seeknal-core; benefits every Ask project (BPOM, KAFI, future tap-in /
  managed) without per-project config. Deterministic (zero LLM call on
  verbatim turns), safe (empty answers and tool-error JSON never become a
  "prior answer"), session-coherent (gateway persists via `store.save_messages`;
  streaming appends to in-place `message_history`), and no wrapper compounding
  on triple-asks. Helpers in `agents/tools/_context.py`
  (`_normalize_question`, `record_prior_turn_answer`, `lookup_prior_turn_answer`,
  `build_verbatim_restate_response`); gate wired on both
  `streaming.stream_ask` and `gateway.server._run_agent_inner`.

### Fixed

- **`execute_expected_sql` REPL leak** (closes #66) — DuckDB REPL block now
  wrapped in `try/finally` with explicit `repl.conn.close()` so libpq
  connections release deterministically. Pre-fix, suites of 20+ oracle tests
  could exhaust PG `max_connections` mid-run with
  `IO Error: server closed the connection unexpectedly`.
- **Zero-assertion silent pass** (closes #68) — `check_answer` now emits
  `warnings.warn` when a test has no `answer_contains`,
  `answer_not_contains`, or `expected_values: true` active, so misconfigured
  YAML surfaces in CI logs instead of always passing.
- **`_value_variants` locale-unaware** (closes #68) — threads an optional
  `locale` parameter through `run_ask_sql_tests → _run_one_case →
  check_answer → _check_answer_dataframe → _value_variants`. Reads the
  project's `locale.number_format` (fallback `locale.language`) once via
  the new `_read_project_number_locale` helper. Dot-as-thousands locales
  (`id`, `de`, `nl`, `pt`, `it`, `es`, `fr`, `tr`, `el`, `ro`, `pl`, `cs`)
  get the extra `30.276` form for ints and `1.234,56` form for floats so
  `expected_values: true` stops always-failing on Indonesian/German/etc.
  projects.
- **`check_answer` docstring** (closes #68) — clarifies that `expected_values`
  is mutually exclusive with `answer_contains` and is treated as `false`
  when `answer_contains` is present. No behavior change.

### Notes

- 88 new ACs total across `test_pg_pushdown_rewrite.py` (65),
  `test_oracle_psycopg2.py` (23), and `test_verbatim_restate_gate.py` (18),
  plus B-tier integration in `test_execute_sql.py`.
- Engine divergence between DuckDB and PostgreSQL semantics (integer
  division, string coercion, type rules) is real and explicitly accepted
  for the psycopg2 oracle path — deterministic namespace-scan routing
  keeps blast radius small.
- CTE-aliased `EXTRACT` (`WITH x AS (SELECT EXTRACT(...) AS y) WHERE y = N`)
  is out of scope for the regex-based pass; queued for a future AST-based
  upgrade.
- Lint notice for the EXTRACT rewrite is visible only on success branches,
  matching existing `TRY_CAST` / `ILIKE` repair UX.
- `psycopg2-binary>=2.9.0` was already a top-level dependency; no install
  change.
- `ProfileLoader._load_profile_data()` is private API; AC-D6 regression
  test guards against silent breakage if it's ever renamed (the public
  promotion is a follow-up).

## [2.9.4] - 2026-05-21

HTTP-only Ask worker — in-process concurrency.

### Added

- **`--max-concurrency` on `seeknal gateway worker`** (closes #63) — HTTP-only worker mode now supports fanning out N work items per process via `asyncio.Semaphore` + `asyncio.create_task`. Default `1` preserves the historical sequential behavior; bump via the flag or `SEEKNAL_WORKER_CONCURRENCY` env. Reaches parity with the Temporal worker's `--max-activities` for deployments that cannot run Temporal. Backpressure: the semaphore is acquired before polling the gateway so the worker does not claim items it cannot start — preserves broker fairness across horizontally scaled workers.
- **`--shutdown-timeout` on `seeknal gateway worker`** — bounded graceful shutdown for HTTP-only workers. On `SIGINT`, in-flight tasks drain up to `SEEKNAL_WORKER_SHUTDOWN_TIMEOUT` (default `60`s) and the broker receives `complete` POSTs for every claimed item (no leaks on rolling deploys). Stragglers are cancelled cleanly after the timeout.
- **Per-task lifecycle logging** — every concurrent task tags its log lines with `work_id` + `session_id` so concurrent execution stays debuggable.
- **Operator sizing guidance** — `deploy/docker-compose.worker.yml` documents the memory / LLM rate-limit / DB-connection math for sizing `SEEKNAL_WORKER_CONCURRENCY` per deployment tier.
- **Multi-worker demo harness** (`tools/`) — `demo_gateway.py`, `demo_worker.py`, `demo_dispatcher.py`, `run_multi_worker_demo.sh`. Spawns a tmux session with 1 gateway + 3 workers + 1 dispatcher to validate horizontal scaling end-to-end without an LLM key.

### Fixed

- HTTP worker no longer blocks the entire container on a single slow agent run (30-90s LLM latency). Pre-fix, one in-flight item blocked all subsequent items per container; horizontal scaling was the only mitigation.
- HTTP worker now installs explicit `SIGINT` / `SIGTERM` handlers via `loop.add_signal_handler` so K8s / systemd / `docker stop` trigger the bounded drain reliably. The default `asyncio.run` SIGINT handling can fail to cancel the main task when child tasks are in flight, leaving the worker polling after a shutdown signal — verified against the live multi-worker harness.

### Notes

- Backward-compatible by construction: with `--max-concurrency 1` (default) the worker is observationally identical to the pre-#63 sequential loop. Existing regression test for the retry path continues to pass unchanged.
- No changes to `HttpWorkerBroker` (already concurrency-safe via `asyncio.Condition`) or to `_run_agent_streaming` (already concurrency-safe via per-task `ContextVar` isolation — proven in production by the Temporal worker at `max_activities=15`).

## [2.9.3] - 2026-05-21

Ask agent reliability — SQL-pair guard fixes + multi-turn hygiene.

### Fixed

- **SQL-pair lock-in (Fix A)** — Guard 3 (`execute_sql` after authoritative pair) now demotes the first un-overridden drift attempt to RETRYABLE and only escalates to TERMINAL on a second attempt without `allow_sql_pair_drift=True`. The override flag is now a meaningful escape hatch instead of being silently ignored.
- **Zero-row authoritative rejection (Fix B)** — `execute_sql_pair(authoritative=True)` no longer locks the turn to a result that is empty or all-NULL/zero aggregates. A SQL pair with a wrongly quoted qualified table name (silent UNION-ALL failure shape) now returns a non-authoritative `SQL_PAIR_RESULT` with explicit "the pair's SQL likely has a bug" guidance, freeing the agent to query directly.
- **Read multi-doc YAML pairs without arming Guard 1 forever** — `read_sql_pair` now calls `mark_sql_pairs_checked` unconditionally on a successful read. Previously, list-format pair files (top-level YAML list of pairs) failed the dict-only check inside `_record_loaded_sql_pair` and skipped marking, so Guard 1 re-fired turn after turn.
- **Session-scoped `sql_pairs_checked`** — `reset_turn_governor` no longer clears the checked flag between turns. Once the agent has consulted project pairs in a session, Guard 1 stays dormant for the rest of the session. Stops the per-turn "list pairs again" tax on simple follow-up questions.

### Added

- **`sql_pairs.mode: advisory` project config (Fix D)** — opt-in setting in `seeknal_agent.yml` that treats curated pairs as cheatsheets only: Guard 2 lets drifting SQL through without `allow_sql_pair_drift=True`, and Guard 3 never escalates to TERMINAL. Default remains `authoritative` (legacy behavior).

### Changed

- **Filter-tweak triggers in `_question_requests_post_sql_analysis` (Fix C)** — added Indonesian/English keywords (`exclud`, `tanpa`, `kecuali`, `selain`, `filter`, `breakdown`, `saja`, `khusus`) so follow-ups that narrow scope release Guard 3 instead of being treated as ordinary business questions.
- **Drop `context/sql_pairs/` from Guard 1 roots (Fix E)** — only `seeknal/sql_pairs/` now triggers the mandatory-lookup nudge. `context/sql_pairs/` is reserved for generated source context per CLAUDE.md and was conflating two storage layers.
- **Temporal-scope hygiene prompt rule** — workflow section teaches the agent to issue a fresh `execute_sql` with an open-ended filter or `MAX(<col>)` probe when follow-ups expand the time window (`dan seterusnya`, `sampai sekarang`, `terkini`, `onwards`, `since`, `to date`, `latest`, or years beyond the prior SQL's date bound). Fixes the "Q3 returned 50 instead of 94" extrapolation bug.
- **Multi-turn hygiene prompt rule** — workflow section teaches the agent to reuse the SAME date column, filter values, and predicate set from the prior turn — change ONLY the dimension the user varied. For verbatim re-asks, restate the prior answer instead of re-querying. Eliminates filter drift across multi-turn conversations.

### Tests

- 84 ask-agent tests pass, including new regression tests covering: Guard 3 first-hit RETRYABLE, second-hit TERMINAL escalation; zero-row + null-only authoritative rejection; advisory-mode dormant guards; `context/sql_pairs/` not triggering Guard 1; filter-tweak Guard 3 release; multi-turn hygiene rule presence; hardcode-guard against domain-specific tokens leaking into the generic rule.
- Base prompt still under the 160-line leanness budget.

## [2.8.0] - 2026-04-18

Ask agent improvements batch — addresses open issues #23, #24, #25, #26, #27.

### Added

- **OpenAI + Anthropic provider support** (#23) — `get_model_string()` now resolves `openai` and `anthropic` providers alongside Google and Ollama, using pydantic-ai's native `openai:<model>` / `anthropic:<model>` strings (not langchain). Custom base URLs honoured via `SEEKNAL_ASK_OPENAI_BASE_URL` and `SEEKNAL_ASK_ANTHROPIC_BASE_URL`, bridged to pydantic-ai's `OPENAI_BASE_URL` / `ANTHROPIC_BASE_URL` at factory time. Enables Azure OpenAI, Together, Groq, vLLM, LM Studio, enterprise Anthropic proxies, MiniMax — anything API-compatible.
- **Pre-execution query safety hooks** (#27) — new `preview_query` tool runs four cheap diagnostic probes against a SELECT before `execute_sql` touches data:
  - **Row count pre-check** — warns at ≥10k rows, blocks at ≥100k
  - **Column count pre-check** — warns when projection exceeds 50 columns
  - **Fan-out detection** — after a JOIN, warns when result rows exceed the primary table by ≥3×
  - **Reachability dry-run** — surfaces unreachable tables with the set of accessible schemas before the real query runs

  Pure aggregations and `LIMIT 1` queries auto-skip the probes. Callers can pass `run_hooks=False` for known-small queries.
- **Context files + durable preferences** (#24, #25) — three new tools:
  - `list_context_files` — scans `{project}/context/` for `.md / .yml / .yaml / .txt` files with first-line hints so the agent can pick what to load via `read_project_file`
  - `write_project_file` — path-safe writes into `context/` with traversal/absolute-path/extension guards and a 100 KB per-file cap
  - `save_preference` — appends durable one-line rules to `{project}/preferences.yml`; deduplicates, escapes YAML specials, and caps at 500 chars per entry

  Preferences are auto-loaded and injected into the system prompt on every session start (see `load_preferences` in `agent.py`).

### Changed

- **`execute_sql` context-window guards** (#26) — results are now capped to prevent LLM context bloat:
  - Row count hard cap at 500 regardless of caller's `limit` argument
  - Column count hard cap at 50
  - Per-cell length cap at 200 chars (with `…` ellipsis)
  - 50 KB markdown byte budget — trailing rows dropped to fit
  - Pipe and newline characters in cell values are now escaped so table rows stay aligned

  Every truncation emits a `⚠ Result truncated:` notice explaining the cause and suggested remediation (WHERE, GROUP BY, narrower SELECT). When the hard cap clamps, a COUNT(*) round-trip populates the accurate total in the footer (`12 of 4,823 rows shown`).

### Tests

65 new tests across four files. 874/874 passed in 59s (up from 809/809).
- `test_providers.py` — 21 tests (4 providers × env var resolution × happy path × failures)
- `test_execute_sql.py` — 11 tests (hard caps, truncation notices, caller-limit pagination, SQL error passthrough)
- `test_preview_query.py` — 12 tests (OK / WARN / BLOCK transitions, fan-out, reachability error, identifier guard)
- `test_context_preferences.py` — 21 tests (context discovery, path-traversal / oversize / extension rejection, preferences dedup + YAML escape round-trip, malformed-file tolerance)

## [2.7.1] - 2026-04-18

Combined parallel session work with 2.7.0 — additive merge, two aligned conflicts.

### Added

- **Gateway pairing** — `FilePairingStore`, `TelegramLinkStore`, `PublicSessionStore` wired into the app lifespan. New Telegram `/pair` command redeems admin-generated one-time codes; expired-code cleanup runs on the eviction loop.
- **`execute_uv_script`** — Ask tool to run uv-managed Python scripts from the agent.
- **Pipeline runtime helpers**:
  - `ctx.llm` — Ask-aligned text/JSON generation inside `@transform` functions
  - `ctx.state` — lightweight per-node persistent state keyed to the run
- **Config discovery** — `find_agent_config_path()` locates `seeknal_agent.yml` under both project root and `seeknal/`.
- **Draft normalisation** — `normalize_python_deps()` preserves user order, deduplicates, and ensures `seeknal` is present first so generated Python drafts can import the local package when executed via `uv run`.
- Tests: `test_gateway_pairing`, `test_telegram_channel`, `test_execute_uv_script`, `test_apply_draft`, `test_draft_node`, `test_session_cli`, `test_pipeline_runtime_helpers`, `test_python_executor_runtime_context`.

### Changed

- Gateway startup banner prints plain-string endpoints (no unnecessary f-strings).
- `test_create_worker` consolidates both fix styles: compact `return_value=` patch plus full-kwargs assertions against `task_queue`, `workflows`, and `activities`.

## [2.7.0] - 2026-04-18

### Added

- **Conversational data ingestion** — drop an `.xlsx / .csv / .tsv / .json` file or a direct-download URL into chat and the `data-ingest` built-in skill walks the user through schema preview → business key → append-or-create → reusable SKILL.md. Re-runs surface a self-defending drift/dedup report before any append write.
  - New tools: `read_tabular`, `write_ingested_table`, `save_ingestion_skill`, `check_ingestion_drift`
  - Every write emits a provenance JSON sidecar with SHA-256 of the source, row counts, and drift decisions
- **Record entry from text or image** — `/record fitra, 1 mie ayam, 1 mineral water` or a BCA/Mandiri/GoPay/OVO/DANA fund-transfer screenshot becomes one row in a kind-appropriate `ingest_*` table. The `record-entry` skill classifies across `transfer`, `order`, `expense`, `activity`, `meeting`, `health`, `note`, and custom kinds, and asks for clarification until every required field is resolved.
  - New tools: `parse_record` (kind-aware hint extractor), `extract_from_image` (Gemini vision via pydantic-ai `BinaryContent`), `propose_record_table` (table-aware schema router with per-kind templates + agent-supplied `_columns` override)
- **Gateway endpoints**
  - `POST /upload` — accepts tabular and image uploads with a shared body, returns `kind` (`"tabular"` | `"image"`) and a `next` hint. Tenant-scoped staging under `target/ask_ingest/_staging/{tenant}/{uuid}/`
  - `POST /record` — runs the record-entry skill on free-form text via the streaming runner
- **Telegram channel**
  - `filters.Document.ALL` handler routes file uploads into `data-ingest`
  - `filters.PHOTO` handler routes screenshots into `record-entry` with live status edits
- **REPL Phase 1c** — on startup, `target/ask_ingest/*.parquet` files auto-register as `ingest_{stem}` DuckDB views (non-recursive `glob` deliberately excludes `_staging/` subdirectories)
- **Built-in skills**: `data-ingest`, `record-entry`
- **Dependency**: `openpyxl>=3.1` added to `seeknal[ask]` extras for `.xlsx` parsing

### Changed

- `WRITABLE_DIRS` in the ask agent's write-security allowlist now includes `target/` (canonical pipeline output scope)
- `ToolContext` gained `last_read_staging_path` for tool-to-tool handoff of parsed file locations
- Gateway startup banner now lists `/upload` and `/record` alongside the existing endpoints

### Security

- **SSRF** — `read_tabular` blocks private / loopback / link-local / reserved IP ranges (incl. `169.254.169.254` cloud metadata) and disables HTTP redirect following so a public URL cannot bounce into an internal host
- **Content-Disposition traversal** — attacker-controlled filenames from HTTP responses normalised via `Path(...).name` before joining to the staging root
- **Tenant isolation** — `POST /upload` resolves tenant via `X-Tenant-ID` and stages under per-tenant UUID directories
- **fs_lock** — `write_ingested_table`'s parquet swap + provenance write are now serialised against sibling filesystem tools (`draft_node`, `apply_draft`, `save_ingestion_skill`)
- **Self-defending write** — `write_ingested_table(mode='append', user_confirmed=False)` returns the drift report without touching disk, eliminating any reliance on the per-turn `reset_report_approval()` flag reset

### Fixed

- `TestTemporalWorkerFactory::test_create_worker` now patches `Worker` at the call site instead of passing a `MagicMock` to the constructor (newer `temporalio` versions enforce that the client argument is a real bridge client)

## [2.6.0] - 2026-04-16

### Added
- **Thin tools + fat skills architecture** for the ask agent: 16 thin tools provide fast schema discovery and execution; 11 built-in skills deliver multi-step workflows (report generation, pipeline building, data profiling, semantic modeling, metric codification, Python analysis, publishing) via progressive disclosure — skills are loaded on demand, keeping the agent's context lean
- **Seeknal Report Server** (`seeknal report-server start`): self-hosted server for publishing and sharing Evidence.dev reports via unique URLs with token-based authentication
- **Report publishing**: publish reports from the chat TUI menu or via the `publish_to_seeknal_report` agent tool — both paths write to the Report Server and return a shareable URL
- **Chat session options**: `--style` (concise, explanatory, formal, conversational), `--budget` (max USD per session), `--web` (enable DuckDuckGo web search), `--session` (resume named session), `--name` (create named session)
- **Gateway improvements**: `seeknal gateway backend` for cloud-only mode (no local project), `seeknal gateway worker` for standalone Temporal workers, `--redis` for multi-replica scaling, split topology support with `--callback-url` and `--worker-project-path`
- **Auto-load project `.env`**: `seeknal ask --project <path>` now loads `<path>/.env` automatically — no manual `source .env` needed
- **Network error classification**: chat loop errors are classified into DNS, connection, timeout, and unknown categories with actionable hints instead of raw tracebacks
- **Error log persistence**: chat errors are saved to `~/.seeknal/logs/` with full tracebacks for debugging
- **Background task messaging**: backgrounded tool messages no longer leak internal `task_id` values
- **`execute_python` sandbox guard**: detects `duckdb.connect()` calls that shadow the sandbox connection and returns a helpful hint
- **Built-in skills**: `profile-data`, `report-generation`, `build-pipeline-node`, `execute-python-analysis`, `query-metric`, `save-metric`, `save-report-exposure`, `bootstrap-semantic-model`, `publish-memo-to-proof`, `publish-to-seeknal-report`, `edit-proof-document`

### Changed
- Ask agent tool count reduced from 34 to 16 thin tools; complex multi-step workflows moved to 11 progressively-disclosed skills
- System prompt streamlined — workflow instructions moved from prompt to skills, reducing baseline token usage
- `request_limit` moved from module-level global to per-session `ToolContext` for concurrent session safety

### Fixed
- `seeknal ask --project <path>` now resolves `.env` from the project directory, not the shell's cwd
- Chat loop no longer dumps raw `OSError` / `gaierror` — shows classified error with provider/DNS hints
- `generate_report` overwrite warning only shown when target directory already contains built files
- `ask()` and `_quality_gate()` gracefully handle missing `ToolContext` in unit tests (fallback to default request limit)
- `pytest-asyncio` added to dev dependencies for async temporal integration tests

## [2.5.0] - 2026-04-06

### Added
- **Interactive chat mode** (`seeknal ask chat`) with multi-turn conversation, streaming UI, and auto-backgrounding for long tasks
- **Session management** (`seeknal session list/show/delete`) with persistent message history and named sessions
- **Gateway server** with WebSocket, SSE, and REST endpoints for web clients; optional Telegram bot integration
- **ask_user tool** for interactive arrow-key menus that clarify user intent before analysis
- **open_in_browser tool** to open generated reports directly in the browser
- **UI components**: animated fox mascot, interactive menus, ask spinner, keyreader

### Changed
- Iceberg source executor and materialization now support no-auth Lakekeeper catalogs (`AUTHORIZATION_TYPE 'none'` fallback when OAuth2 credentials are absent)

## [2.1.0] - 2026-02-10

### Added - RUN Command Parity with SQLMesh

This release brings comprehensive workflow capabilities for production data pipelines, achieving feature parity with SQLMesh's RUN command functionality.

#### Interval Tracking
- **IntervalCalculator**: Calculate time intervals for incremental processing with cron-based scheduling
  - Support for cron expressions (`0 2 * * *`) and shorthand (`@daily`, `@hourly`)
  - Track completed intervals to prevent duplicate processing
  - Query pending intervals for backfill operations
  - 44 tests passing

#### Change Detection
- **SQL-aware diffing**: Automatically categorize changes as breaking or non-breaking
  - Column-level lineage tracking for impact analysis
  - SQLGlot integration for AST-based SQL comparison
  - Automatic downstream impact calculation
  - 266+ tests passing across all DAG modules
- **Change categories**:
  - `BREAKING` - Schema/logic changes requiring downstream rebuild
  - `NON_BREAKING` - Changes affecting only this node
  - `METADATA` - Description/format changes with no rebuild needed

#### Plan/Apply Workflow
- **Environment Manager**: Safe deployments with isolated testing environments
  - Create plans showing categorized changes before execution
  - Apply changes in isolated dev/staging environments
  - Atomic promotion from dev to production
  - Virtual environments reference production outputs for unchanged nodes
  - TTL-based automatic cleanup (default 7 days)
  - 33 tests passing

#### State Backends
- **Pluggable state backend protocol**: Support for distributed execution
  - `FileBackend` - JSON file storage (default, single-node)
  - `DatabaseBackend` - SQLite/Turso for concurrent access
  - Transactional integrity with atomic updates
  - Optimistic locking for concurrent execution
  - Migration CLI: `seeknal migrate-state --backend database`
  - 25 tests passing

#### Distributed Execution
- **Prefect Integration**: Scheduled pipeline runs with horizontal scaling
  - `seeknal_run_flow()` - Execute full pipeline as Prefect flow
  - `seeknal_backfill_flow()` - Backfill historical data across intervals
  - `create_prefect_deployment()` - Deploy flows for cron-scheduled execution
  - Built-in retry logic and flow monitoring
  - CLI: `prefect worker work-queue` for distributed execution

#### CLI Commands
- Interval tracking:
  - `seeknal intervals show` - Show completed intervals
  - `seeknal intervals pending --schedule @daily` - List pending intervals
  - `seeknal intervals complete --interval "2024-01-01"` - Mark interval complete
- Plan/Apply workflow:
  - `seeknal plan dev` - Create plan for environment
  - `seeknal env apply dev` - Execute plan in environment
  - `seeknal env promote dev prod` - Promote to production
  - `seeknal env list` - List all environments
  - `seeknal env delete dev` - Delete environment
  - `seeknal env cleanup` - Remove expired environments
- State migration:
  - `seeknal migrate-state --backend database` - Migrate state (dry-run)
  - `seeknal migrate-state --backend database --no-dry-run` - Execute migration

#### Documentation
- **[Interval Tracking Guide](docs/guides/interval-tracking.md)** - Time-series incremental processing
- **[Change Detection Guide](docs/guides/change-detection.md)** - SQL-aware change detection
- **[Plan/Apply Workflow Guide](docs/guides/plan-apply-workflow.md)** - Safe deployments
- **[State Backends Guide](docs/guides/state-backends.md)** - Pluggable state storage
- **[Distributed Execution Guide](docs/guides/distributed-execution.md)** - Prefect integration
- **[Workflow API Reference](docs/api/workflow.md)** - Complete API documentation
- Updated Getting Started Guide with workflow feature references

#### Dependencies
- `sqlglot>=20.0.0` - SQL parsing and AST analysis
- `prefect>=3.0.0` (optional) - Distributed execution

### Migration Guide

#### Upgrading from 2.0.0

No breaking changes - all existing APIs remain compatible.

To enable new features:

```bash
# Install new dependencies
pip install sqlglot

# For distributed execution (optional)
pip install prefect

# Migrate state to database backend for production
seeknal migrate-state --backend database --no-dry-run
```

#### Using New Features

```python
# Interval tracking
from seeknal.workflow.intervals import IntervalCalculator

calculator = IntervalCalculator()
intervals = calculator.calculate_intervals(
    start_date="2024-01-01",
    end_date="2024-01-31",
    schedule="@daily"
)

# Change detection
from seeknal.dag.diff import ManifestDiff

diff = ManifestDiff.compare(old_manifest, new_manifest)
to_rebuild = diff.get_nodes_to_rebuild(new_manifest)

# Plan/Apply workflow
from seeknal.workflow.environment import EnvironmentManager

manager = EnvironmentManager(target_path="target")
plan = manager.plan("dev", manifest)
result = manager.apply("dev")
manager.promote("dev", "prod")

# State backend
from seeknal.state.backend import create_state_backend

backend = create_state_backend("database", db_path="target/state.db")

# Prefect integration
from seeknal.workflow.prefect_integration import seeknal_run_flow

results = seeknal_run_flow(project_path="/path/to/project", parallel=True)
```

## [2.0.0] - 2026-01-14

### Breaking Changes
- **SparkEngineTask**: Scala-based implementation replaced with pure PySpark
  - No JVM or Scala installation required
  - Same public API - user code unchanged
  - All transformers ported to PySpark
  - Internal directory structure changed: `pyspark/` → `py_impl/` to avoid namespace collision

### Removed
- Scala spark-engine wrapper code (~3600 lines)
- `findspark` dependency (no longer needed)
- Old transformer implementations using JavaWrapper

### Added
- Pure PySpark transformer implementations:
  - Column operations: ColumnRenamed, FilterByExpr, AddColumnByExpr
  - Joins: JoinById, JoinByExpr
  - SQL: SQL transformer
  - Special: AddEntropy, AddLatLongDistance (with UDFs)
- PySpark aggregator: FunctionAggregator
- PySpark extractors: FileSource, GenericSource
- PySpark loaders: ParquetWriter
- Comprehensive test suite: 22 tests (20 unit tests + 2 integration tests)
- PySpark base classes for transformers, aggregators, extractors, loaders

### Changed
- SparkEngineTask now orchestrates PySpark transformations instead of Scala wrappers
- All transformers use PySpark DataFrame API directly
- Removed dependency on external Scala/Java compilation

### Migration
- Users: Update to v2.0.0 via pip
- No code changes required for existing users - API remains compatible
- See updated CLAUDE.md for PySpark-specific notes

## [1.0.0] - Previous Release
- Initial release with Scala-based Spark engine
