---
summary: Manually trigger entity consolidation
read_when: You want to consolidate feature groups into per-entity views
related:
  - entity
  - run
  - repl
---

# seeknal consolidate

Manually trigger entity consolidation. Merges feature group outputs that
share the same entity into unified per-entity views with struct-namespaced
columns.

## Synopsis

```bash
seeknal consolidate [OPTIONS]
```

## Description

Consolidation happens automatically after `seeknal run`. Use this command when
you need to trigger consolidation manually, for example:

- After running individual nodes with `seeknal run --nodes`
- After removing a feature group from the project

Only feature groups that are in the project and have a result are included. If a
file cannot be read or a result is missing, `consolidate` names it and leaves
the columns of that group out until you correct it and consolidate again.

A feature group that reads a source which `seeknal run` refuses (see
[Atlas datasets](../atlas-dataset-cli.md)) is left out too, and the command ends with
exit code 1. The command reads no profile: when the address of a catalog of your own is
only in a profile, `seeknal run --profile <file>` consolidates with it.

## Options

| Option | Description |
|--------|-------------|
| `--project`, `-p` | Project name |
| `--path` | Project path (default: current directory) |
| `--prune` | No longer needed: only feature groups of the project with a result are included |

## Examples

### Basic consolidation

```bash
seeknal consolidate
```

### After running individual nodes

```bash
seeknal run --nodes feature_group.customer_features
seeknal consolidate    # Re-consolidate with updated data
```

### After removing a feature group

```bash
seeknal consolidate    # The columns of the removed group are left out
```

### Specify project path

```bash
seeknal consolidate --path /my/project
```

## Output Example

```
ℹ Found 2 entities to consolidate...
✓   customer: 2 FGs, 6 rows (0.1s)
✓   product: 1 FGs, 10 rows (0.0s)
✓ Consolidation complete: 2/2 entities
```

## Exit Codes

| Code | Description |
|------|-------------|
| 0 | All entities consolidated, or none found |
| 1 | The project could not be read, an entity failed, or a feature group reads a refused source |

## See Also

- [seeknal entity](entity.md) - Inspect consolidated entities
- [seeknal run](run.md) - Execute pipeline (auto-consolidates)
- [seeknal repl](repl.md) - Query entity views interactively
