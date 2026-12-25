---
summary: Inspect, follow, and cancel experimental Atlas remote runs
read_when: You are testing the experimental Atlas remote-run client
related:
  - run
---

# seeknal runs (experimental)

Inspect, follow, and cancel remote pipeline runs on Atlas Runtime.

> **Experimental:** This command group is hidden from `--help` and requires
> `SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1` in your shell environment (a project
> `.env` cannot enable it). Released Atlas versions do not offer the remote-run
> API yet, and the protocol may change without notice.

## Synopsis

```bash
SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1 seeknal runs status <RUN_ID>
SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1 seeknal runs cancel <RUN_ID> --reason "<reason>"
SEEKNAL_EXPERIMENTAL_REMOTE_RUN=1 seeknal runs logs <RUN_ID> --follow [--since <SEQ>] [--json]
```

## Subcommands

### `status`

Show the current status of a remote run identified by its 26-character ULID.

### `cancel`

Request cancellation of a remote run. `--reason` is required (1 to 1024 UTF-16
code units).

### `logs`

Follow live run events over SSE until a verified `run_end` event. Non-follow
reads are not available yet; pass `--follow`. Use `--since <SEQ>` to resume
after the last received cursor, and `--json` for canonical JSON lines.

## Portal Requirements

- Remote runs need macOS or Linux for now (Windows is not supported yet).
- Without `--env`, `seeknal run --remote` targets the `dev` environment on Atlas.
- Atlas must expose the remote-run API (`/api/runtime/v1/projects/...`,
  `/bundles`, `/runs:check`, `/runs:submit`, `/runs/{id}`, `/runs/{id}/cancel`,
  `/runs/{id}/events`). Against portals without it, the client prints
  `This Atlas does not offer remote runs yet.` and exits with status 2. A 404
  when fetching a project environment reports that no matching project/env was
  found (and notes that this Atlas may not offer remote runs yet); until Atlas
  offers this API, a 404 for a run ID is also reported as
  `This Atlas does not offer remote runs yet.`
- The portal URL must be HTTPS (HTTP is allowed only on localhost). Set
  `ATLAS_PORTAL_URL=https://...` (takes precedence over saved config) or run
  `seeknal auth config set --api-url <Atlas API URL> --portal-url https://...`.
  `auth config set` also resets the Keycloak issuer and client ID to the values
  derived from `--api-url`; if you set custom ones, pass them again or use
  `ATLAS_PORTAL_URL`.

## See Also

- [seeknal run](run.md#remote-runs-experimental)
