"""Seeknal Ask — NL-to-Analysis Agent.

Natural language interface for querying seeknal project artifacts.
Translates questions into DuckDB SQL, executes via the read-only REPL,
and returns data-backed answers.

Install: pip install seeknal
"""

import os

# All entry points (including the gateway and standalone report agents) import
# this package before their first run. Both flags are checked at run time.
os.environ.setdefault("PYDANTIC_AI_NO_BANNER", "1")
os.environ.setdefault("PYDANTIC_AI_NO_VERSION_CHECK", "1")
