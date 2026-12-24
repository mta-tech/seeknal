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
seeknal auth config set --host atlas-dev-server   # api :8000 · portal :4200 · keycloak :8080/realms/atlas
seeknal auth login                                # sign in (Keycloak PKCE)
seeknal dataset list                              # ready — no env vars
```

Or do both in one step, and inspect/override later:

```bash
seeknal auth login --host atlas-dev-server   # configure + sign in together
seeknal auth config show                     # effective values + where each comes from (env/config/default)
```

Non-standard deployment? Override any piece: `--api-url`, `--portal-url`,
`--keycloak-issuer`, `--realm`, `--client-id`. **Environment variables still win**
over the config file (`ATLAS_API_URL`, `ATLAS_PORTAL_URL`, `KEYCLOAK_ISSUER`,
`SEEKNAL_OIDC_CLIENT_ID`), so CI/automation can override without editing the file.

With none of these set the whole group is inactive (commands exit with a hint) and
`seeknal run` is ungoverned — full backward compatibility.

Runtime governance enforcement is **opt-in**. Connecting to Atlas enables the
`seeknal dataset` catalog commands, but the Atlas rules for `seeknal run`, Ask
`execute_sql`/`upload_to_s3` and source previews apply only once you opt in:

```bash
seeknal auth config set --host atlas-dev --governance   # persist the opt-in
export ATLAS_GOVERNANCE=enforce                          # or per shell / deployment
seeknal atlas governance status                          # confirm it is active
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
# With Atlas rules on, `seeknal run` cannot read Atlas tables yet and leaves this source out.
```

Reference it in a transform with `ref('source.sales')` and run:

```bash
seeknal run
```

With Atlas rules on, `seeknal run` does not read Atlas tables yet: Atlas decides
access and masking where the rows come from, which a local run does not use. Each
source that reads an Atlas table is refused with one sentence and left out with the
steps after it; the rest of the run goes on and the run ends with exit code 1. Seeknal
decides which sources are Atlas tables: Iceberg sources whose catalog is on the host of
the Atlas address, or that have no catalog address. A step that reads a stored copy of
such a source is left out too. Files, your own databases and other catalogs are not
sent to Atlas.
`seeknal env apply` works the same way.

## Request access · annotate

```bash
seeknal dataset request-access retail_demo.sales --reason "need it for the churn model"
seeknal dataset annotate retail_demo.sales --tag pii --owner data-team
```

`request-access` files an Atlas access request in your name, so it needs
`seeknal auth login` first (an expired session is renewed once before giving up); annotations are written back to the unified catalog.
