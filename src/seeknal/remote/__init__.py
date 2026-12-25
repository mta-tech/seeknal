"""Remote execution support for Seeknal.

Decision D25: Client-side bundler silent pruning rules
-----------------------------------------------------
The client bundler silently prunes local-only trees without reporting errors:
- `.git/`, `.venv/`, and `__pycache__/` anywhere at any depth (case-insensitive,
  including `.git` files such as worktree pointers);
- `target/` and `.seeknal/` at the top level only.

After walking the project tree, a single summary line is written to stderr with
pruned counts, e.g.:
`seeknal: pruned 3 local-only trees (.git x1, .venv x1, __pycache__ x1)`

Contract classification remains 'deny' on the server side so that ingest continues
to reject these paths if they ever appear. Hard deny rules still fail the build for
any other forbidden paths, including nested `target` or `.seeknal` trees below top level.
"""

import os

WINDOWS_REMOTE_UNSUPPORTED_MESSAGE = (
    "Remote runs are not supported on Windows yet (macOS or Linux is required)."
)


def is_windows_platform() -> bool:
    """Return True when running on Windows where safe POSIX file checks are unavailable."""
    return os.name == "nt"
