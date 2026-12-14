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
