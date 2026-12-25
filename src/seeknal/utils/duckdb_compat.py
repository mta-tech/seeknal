"""Work around differences between DuckDB 1.4.x and 2.x on a shared connection."""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

__all__ = ["avoid_stale_file_reads", "finish_pending_result"]


def finish_pending_result(con: Any) -> None:
    """Drop a result that an earlier ``execute()`` left unread.

    DuckDB 2 refuses ``register()`` and ``sql()`` while such a result is open
    ("connection has an unfinished result"); DuckDB 1.4.x replaced it silently.
    """
    complete = getattr(con, "complete", None)
    if callable(complete):
        complete()


def avoid_stale_file_reads(con: Any) -> None:
    """Make DuckDB 1.4.x read a rewritten file again instead of its cached copy.

    DuckDB 1.4.x can return the old rows of a Parquet file that was replaced within
    the same second with a file of the same size, when the connection read it before.
    DuckDB 2 does not, so its file cache stays on.
    """
    import duckdb

    if int(duckdb.__version__.split(".")[0]) >= 2:
        return
    try:
        con.execute("SET enable_external_file_cache = false")
    except duckdb.Error as exc:  # e.g. a connection whose settings are already locked
        logger.debug("Could not turn off DuckDB's external file cache: %s", exc)
