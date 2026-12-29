---
summary: Manage Apache Iceberg tables and Atlas Data Platform integration
read_when: You need to work with Iceberg tables or data governance features
related:
  - iceberg
  - validate
---

# seeknal atlas

The Atlas command group provides integration with the Atlas Data Platform for
data governance and lineage tracking. The commands talk to an Atlas deployment
over HTTP; no extra package is needed.

## Synopsis

```bash
seeknal atlas [COMMAND] [OPTIONS]
```

## Description

Atlas commands enable advanced data platform features including:

- **Governance**: Check enforcement status and access decisions; view
  governance statistics, policies, and violations
- **Lineage**: Track and publish data lineage information

Runtime governance enforcement is **opt-in** (since 2.15.0). Connecting to
Atlas does not enforce anything by itself; set `ATLAS_GOVERNANCE=enforce` or run
`seeknal auth config set --governance`. With the rules on or off, once an Atlas
address is set or an Atlas login is stored, `seeknal run` leaves out Iceberg sources unless you list their catalog
as your own with `--own-iceberg-catalog`; see [Atlas datasets](../atlas-dataset-cli.md).
`atlas governance status` reports
whether enforcement is active; `atlas governance check` works whenever Atlas is
connected. The legacy `atlas info` and `atlas api start|status` commands
(which required the `atlas-data-platform` package) were removed in 2.15.0.

`stats`, `policies`, `violations`, `access-requests` and `audit-logs` ask the
Atlas you configured (`ATLAS_API_URL` or `seeknal auth config set`) and sign in
like the other Atlas commands: with `ATLAS_API_TOKEN` or your `seeknal auth login`.
Some of them, such as `audit-logs`, need an Atlas administrator. `--host` and `--port` point a command at a local test server
instead; Seeknal sends no sign-in there.

## Commands

| Command | Description |
|---------|-------------|
| `atlas governance status` | Show whether runtime enforcement is active |
| `atlas governance check <resource>` | Check the Atlas access decision for a resource |
| `atlas governance stats` | Display governance statistics |
| `atlas governance policies` | List governance policies |
| `atlas governance violations` | List policy violations |
| `atlas lineage show <name>` | Show lineage for a resource |
| `atlas lineage publish <pipeline>` | Publish lineage to DataHub |

## Examples

### Check whether governance enforcement is active

```bash
seeknal atlas governance status
```

To turn enforcement on for this machine or deployment:

```bash
seeknal auth config set --host atlas.example.com --governance   # persisted
export ATLAS_GOVERNANCE=enforce                                  # or per shell
```

### View governance statistics

```bash
seeknal atlas governance stats
```

### Show lineage for a feature group

```bash
seeknal atlas lineage show user_features
```

## See Also

- [seeknal iceberg](../materialization_cli.md) - Iceberg materialization commands
- [seeknal validate](validate.md) - Validate configurations
