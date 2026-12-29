# Atlas data catalog from the CLI (`seeknal dataset`)

When Atlas is configured, the `seeknal dataset` command group gives the CLI the
same capabilities as the Atlas web portal — discover datasets, inspect their
schema and lineage, preview governed rows, request access, and wire a governed
dataset straight into a pipeline. Every read flows the logged-in user's identity
to Atlas, so you see exactly what you are permitted to see.

## Configure (one command)

Point the CLI at your Atlas host once — it derives the seeknal-api, portal, and
Keycloak URLs and persists them to `~/.config/seeknal/atlas.json`, so no per-shell
env vars are needed:

```bash
seeknal auth config set --host atlas.example.com  # api :8000 · portal :4200 · keycloak :8080/realms/atlas
# with https: --host https://atlas.example.com keeps the api address as given and derives
# https portal and keycloak addresses on ports 4200 and 8080
seeknal auth login                                # sign in (Keycloak PKCE)
seeknal dataset list                              # ready — no env vars
```

Or do both in one step, and inspect/override later:

```bash
seeknal auth login --host atlas.example.com  # configure + sign in together
seeknal auth config show                     # effective values + where each comes from (env/config/default)
```

Non-standard deployment? Override any piece: `--api-url`, `--portal-url`,
`--keycloak-issuer`, `--realm`, `--client-id`. **Environment variables still win**
over the config file (`ATLAS_API_URL`, `ATLAS_PORTAL_URL`, `KEYCLOAK_ISSUER`,
`SEEKNAL_OIDC_CLIENT_ID`), so CI/automation can override without editing the file.

With none of these set the whole group is inactive (commands exit with a hint) and
`seeknal run` is ungoverned — full backward compatibility.

Once an Atlas address is set, local runs no longer read Atlas tables, even without the
opt-in below: see "Use a governed dataset in a pipeline".

Runtime governance enforcement is **opt-in**. Connecting to Atlas enables the
`seeknal dataset` catalog commands, but the Atlas rules for `seeknal run`, Ask
`execute_sql`/`upload_to_s3` and source previews apply only once you opt in:

```bash
seeknal auth config set --host atlas.example.com --governance   # persist the opt-in
export ATLAS_GOVERNANCE=enforce                                  # or per shell / deployment
seeknal atlas governance status                                  # confirm it is active
```

## Discover → inspect

```bash
seeknal dataset list                       # the same catalog the web shows (Lakekeeper tables + cubes)
seeknal dataset list -q sales --type table
seeknal dataset show retail_demo.sales     # metadata + columns/schema + your live ALLOW/DENY
seeknal dataset lineage retail_demo.sales  # upstream/downstream (DataHub-backed)
seeknal dataset query retail_demo.sales --limit 5   # governed, access-checked + masked preview
```

`show` and `query` print your live access decision; a denied `query` points you at
`request-access`.

## Use a governed dataset in a pipeline

```bash
seeknal dataset use retail_demo.sales --write    # scaffolds seeknal/sources/sales.yml
```

This writes a governed iceberg source:

```yaml
kind: source
name: sales
source: iceberg
table: atlas.retail_demo.sales
# catalog_uri + warehouse resolve from profiles.yml (materialization.catalog) or source_defaults.iceberg.
# Once an Atlas address is set, `seeknal run` cannot read Atlas tables yet and leaves this source out.
```

Reference it in a transform with `ref('source.sales')` and run:

```bash
seeknal run
```

Once an Atlas address is set (`ATLAS_API_URL`, `ATLAS_PORTAL_URL`,
`SEEKNAL_API_URL`, `ATLAS_CATALOG_URL`, `seeknal auth config set` or `seeknal auth login`), `seeknal run` does not read Atlas tables, with Atlas rules on or
off: Atlas decides
access and masking where the rows come from, which a local run does not use. Each
source that reads an Atlas table is refused with one sentence and left out with the
steps after it; the rest of the run goes on and the run ends with exit code 1. Seeknal
decides which sources are Atlas tables: every Iceberg source counts as one, because the
Atlas catalog is often reached by an IP or an internal name, unless its catalog is one
you listed as your own. A step that reads a stored copy of such a source is left out
too. Seeknal finds these steps by the references written in the project, so write the
full name in Python steps, as in `ctx.ref("source.sales")`. Files and your own databases
are not sent to Atlas.

To read an Iceberg catalog of your own once an Atlas address is set, list it in your saved config
or your shell (a project's `.env` cannot set this):

```bash
seeknal auth config set --own-iceberg-catalog http://lake.mycompany.example:8181
# or, for this shell only (comma-separated)
export SEEKNAL_OWN_ICEBERG_CATALOGS=http://lake.mycompany.example:8181
```

An entry matches the catalog's host name, and its port when the entry gives one.
Without `--host`/`--api-url`, `config set` changes only this list, and it replaces the
saved one: repeat `--own-iceberg-catalog` for every catalog of your own. When
`SEEKNAL_OWN_ICEBERG_CATALOGS` is set, it is used instead of the saved list.
`--clear-own-iceberg-catalogs` removes the list, and `seeknal auth config show` shows it.
Do not list the Atlas catalog: listing a catalog exempts every warehouse on it.
If you no longer use Atlas, delete the saved config file that `seeknal auth config show`
names and run `seeknal auth logout`.
`seeknal env apply` works the same way. `seeknal dry-run` does not read the catalog of
such a source. For a source in YAML, rows that an earlier run stored in `target/` are still shown, for the
source and for the steps after it; without them there is no preview. Other runs
(heartbeat, Prefect flows, `seeknal env promote --rematerialize`) fail on it and on every
step that reads a stored copy of it. The entity views in
`target/feature_store/` leave out feature groups that read it when they are built again.
Seeknal does not ask the catalog of such a source whether it has new data, so `seeknal run`
and heartbeat refuse it also in a project that has not changed.

## Request access · annotate

```bash
seeknal dataset request-access retail_demo.sales --reason "need it for the churn model"
seeknal dataset annotate retail_demo.sales --tag pii --owner data-team
```

`request-access` files an Atlas access request in your name, so it needs
`seeknal auth login` first (an expired session is renewed once before giving up); annotations are written back to the unified catalog.
