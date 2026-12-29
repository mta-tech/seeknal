"""Keep project files from doing more in DuckDB than they should.

File names, connection names and namespaces come from project files, so they are
data, never SQL. SQL that a project does supply runs on a locked connection.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

_PART = r'(?:"(?:[^"]|"")*"|[^".]+)'
_RELATION = re.compile(rf"{_PART}(?:\.{_PART})*")


def quote_identifier(name: str) -> str:
    """Return *name* as a quoted DuckDB identifier."""
    return '"' + str(name).replace('"', '""') + '"'


def quote_literal(value: object) -> str:
    """Return *value* as a quoted DuckDB string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def set_secret_setting(execute: Callable[[str], object], name: str, value: str) -> None:
    """Run ``SET name = 'value'``. An error names the setting, never its value."""
    try:
        execute(f"SET {name} = {quote_literal(value)}")
        return
    except Exception as exc:
        reason = type(exc).__name__
    # Raised here, not in the handler, so the DuckDB error is not chained to it.
    raise RuntimeError(f"DuckDB did not accept the setting '{name}' ({reason})")


def quote_relation(name: str) -> str:
    """Return a dotted table name with every part quoted.

    Parts that are already quoted are kept, so ``public."My Table"`` works.
    """
    text = str(name).strip()
    if not _RELATION.fullmatch(text):
        return quote_identifier(text)
    parts = re.findall(_PART, text)
    return ".".join(p if p.startswith('"') else quote_identifier(p) for p in parts)


def require_plain_path(con: Any, path: Path) -> None:
    """Raise ValueError if DuckDB reads *path* as a pattern that matches other files.

    ``e?.parquet`` would load ``e0.parquet``, and then allow a link named ``e?.parquet``.
    """
    name = str(path.absolute())
    if con.execute("SELECT file FROM glob(?)", [name]).fetchall() != [(name,)]:
        raise ValueError(f"{path.name} is not a plain file name")


def lock_to_files(con: Any, files: Iterable[Path]) -> None:
    """Cut *con* off from the network, and refuse direct reads of other files.

    This is not a sandbox: DuckDB's path rules differ between versions, and SQL can also
    write to an allowed file. Pass no files where possible. Do not rely on this alone to
    contain an untrusted project.

    Call this after creating the views and before running SQL that a project supplies.
    Folders are not allowed on purpose: a symlink in a project would lead out of them.
    """
    paths = sorted({quote_literal(f.absolute()) for f in files})
    # DuckDB always allows this folder. By default it is ".tmp" in the project.
    con.execute("SET temp_directory = ''")
    con.execute(f"SET allowed_paths = [{', '.join(paths)}]")
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")


def require_select(sql: str) -> None:
    """Raise ValueError unless *sql* is one query. Other statements can write files."""
    import duckdb

    # DuckDB 2.0 runs WITH x AS (COPY ... TO 'file') SELECT ... and calls it a SELECT.
    # Match the plain text: a stricter parser could read it differently from DuckDB.
    if re.search(r"\bcopy\b.*\bto\b", sql, re.IGNORECASE | re.DOTALL):
        raise ValueError("COPY ... TO is not allowed here")

    kinds = [str(s.type).rpartition(".")[2] for s in duckdb.extract_statements(sql)]
    # A PIVOT is reported as MULTI, or as CREATE and SELECT by DuckDB 1.4. So are statements
    # that only contain one, such as COPY (PIVOT ...), so the first word decides.
    pivot = kinds in (["MULTI"], ["CREATE", "SELECT"]) and re.match(
        r"\s*(SELECT|WITH|FROM|PIVOT)\b", sql, re.IGNORECASE
    )
    if kinds != ["SELECT"] and not pivot:
        raise ValueError("Only a single SELECT query is allowed here")
