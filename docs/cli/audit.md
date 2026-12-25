---
summary: Run data quality audits on the results of the last run
read_when: You want to verify data quality without re-running the pipeline
related:
  - validate-features
  - validate
  - run
---

# seeknal audit

Run data quality audits on the results of the last pipeline execution.
Audits are defined in node YAML configurations and executed against the result
files in the target directory.

## Synopsis

```bash
seeknal audit [OPTIONS] [NODE]
```

## Description

The `audit` command executes audit rules defined in your YAML node configurations
against the results that the last `seeknal run` saved. This allows you
to verify data quality without re-executing the entire pipeline.
`seeknal run` already checks the same audits after each step, and a failing
`severity: error` audit fails that run.

Audits are defined using the `audits:` key in your node YAML files and can include
checks like row count thresholds, null value checks, uniqueness constraints, and
custom SQL assertions.

## Options

| Option | Description |
|--------|-------------|
| `NODE` | Specific node to audit (e.g., `source.users`). If omitted, audits all nodes |
| `--target-path` | Path to target directory (default: `target`) |

## Examples

### Audit all nodes

```bash
seeknal audit
```

### Audit a specific node

```bash
seeknal audit source.users
```

### Audit a transform

```bash
seeknal audit transform.clean_data
```

## Defining Audits in YAML

```yaml
# seeknal/transforms/clean_data.yml
kind: transform
name: clean_data
description: Clean and validate user data
audits:
  - type: row_count
    min: 100
  - type: not_null
    columns: [user_id, email]
  - type: unique
    columns: [user_id]
```

## Exit Codes

| Code | Description |
|------|-------------|
| 0 | No audit failed. Failures of rules with `severity: warn` are only shown |
| 1 | An audit failed, a rule is not valid, a step with audit rules has no result, or the step does not exist |

## See Also

- [seeknal validate-features](validate-features.md) - Validate feature group data
- [seeknal validate](validate.md) - Validate configurations
- [seeknal run](run.md) - Execute pipeline
