"""The Atlas mode of ``seeknal repl``.

Atlas mode sends each statement to Atlas and shows what comes back. It holds no
local query engine, so a statement never runs on local data when Atlas refuses it
or cannot be reached. Local mode (:mod:`seeknal.cli.repl`) holds no Atlas login.
Only the ``seeknal repl`` command opens Atlas mode. The REPL objects that Ask and
other code build cannot.
"""

from __future__ import annotations

import os
import readline
from pathlib import Path
from urllib.parse import urlparse

from tabulate import tabulate

from seeknal.integrations.atlas_query import (
    ADDRESS_WITH_LOGIN,
    DEFAULT_MAX_ROWS,
    MAX_ROWS_CEILING,
    AtlasQueryClient,
    AtlasQueryError,
    QueryResult,
    atlas_query_url,
    printable,
)

PROMPT = "seeknal[atlas]> "
#: Rows shown on screen. ``--exec`` with ``--output`` writes all returned rows.
_DISPLAY_ROWS = 100

SETUP_HELP = (
    "Atlas is not set up. Set it with `seeknal auth config set --host <atlas-host>`, "
    "then sign in with `seeknal auth login`."
)

_HELP = """
Atlas mode. Statements run in Atlas as you, with its access rules and masking.

Commands:
  .tables           List the Atlas tables you may read
  .schema <table>   Show the columns of database.table
  .local            Switch to local data (also .lokal)
  .quit             Exit the REPL

Read-only. SQL is in the dialect of the Atlas query engine, which can differ
from DuckDB. Press Ctrl+C to cancel a running query.
"""


def atlas_unavailable_reason() -> str:
    """Why Atlas mode cannot be used here, or ``""`` when it can."""
    from seeknal.integrations.atlas_config import atlas_withheld
    from seeknal.integrations.atlas_governance import governed_mode_active

    if governed_mode_active():
        return "Atlas mode is for a person at a terminal, not for a governed Atlas job."
    if atlas_withheld():
        return "Atlas mode is for a person at a terminal, not for code that Seeknal Ask runs."
    if not atlas_query_url():
        return SETUP_HELP
    if "@" in atlas_query_url():
        return ADDRESS_WITH_LOGIN
    return ""


def project_only_notice() -> str:
    """One line when a project's ``.env`` names an Atlas the user has not set."""
    from seeknal.utils.project_env import ignored_names

    if atlas_query_url():
        return ""
    if not {"ATLAS_PORTAL_URL", "ATLAS_API_URL"} & set(ignored_names()):
        return ""
    return (
        "An Atlas address in this project's .env is ignored, so the REPL uses local data. "
        "To use Atlas, set the address yourself: `seeknal auth config set --host <atlas-host>`."
    )


def result_notes(result: QueryResult) -> list[str]:
    """What the person must know besides the rows."""
    notes = []
    if result.masked_columns:
        notes.append(f"Masked columns: {', '.join(result.masked_columns)}")
    if result.truncated:
        notes.append("Atlas cut the result off. There are more rows than shown.")
    if result.truncated_cells:
        notes.append("Atlas shortened some long values.")
    notes.append(f"Request ID: {result.request_id}")
    return notes


def format_table(columns: list[str], rows: list[tuple]) -> str:
    """Render cells as Atlas sent them: no number re-formatting, no control codes."""
    cells = [
        tuple(None if value is None else printable(str(value)) for value in row) for row in rows
    ]
    return tabulate(
        cells,
        headers=[printable(name) for name in columns],
        tablefmt="simple",
        missingval="NULL",
        disable_numparse=True,
    )


class AtlasShell:
    """The interactive loop of Atlas mode."""

    def __init__(self, client: AtlasQueryClient) -> None:
        self.client = client
        self._history_path = Path.home() / ".seeknal" / ".repl_atlas_history"

    def run(self) -> bool:
        """Run until the user leaves. True means: switch to local mode."""
        self._load_history()
        self._print_banner()
        try:
            while True:
                try:
                    line = input(PROMPT).strip()
                    if not line:
                        continue
                    if line in (".quit", ".exit"):
                        return False
                    if line in (".local", ".lokal"):
                        return True
                    self.handle(line)
                except KeyboardInterrupt:
                    print("\nCancelled.")
        except EOFError:
            print()
            return False
        finally:
            self._save_history()

    def handle(self, line: str) -> None:
        """Run one command or statement and print the outcome."""
        try:
            if line == ".help":
                print(_HELP)
            elif line == ".atlas":
                print("Already in Atlas mode.")
            elif line == ".tables":
                self._show_tables()
            elif line.startswith(".schema "):
                self._show_schema(line[len(".schema ") :].strip())
            elif line.startswith("."):
                print(
                    f"Not available in Atlas mode: {line.split()[0]}. "
                    "Type .help, or .local for local data."
                )
            else:
                self._show_result(self.client.query(line, max_rows=DEFAULT_MAX_ROWS))
        except AtlasQueryError as exc:
            suffix = f" (request ID {exc.request_id})" if exc.request_id else ""
            print(f"Error: {exc}{suffix}")

    def _print_banner(self) -> None:
        host = urlparse(self.client.base_url).netloc or self.client.base_url
        try:
            user = self.client.signed_in_user()
            print(
                f"Atlas: {host} as {user}. Read-only, at most {MAX_ROWS_CEILING:,} rows, "
                "Atlas access rules apply."
            )
        except AtlasQueryError as exc:
            print(f"Atlas: {host}. {exc} Or type .local for local data.")
        print("Commands: .tables, .schema <table>, .local, .help, .quit")

    def _show_result(self, result: QueryResult) -> None:
        print(format_table(result.columns, result.rows[:_DISPLAY_ROWS]))
        if len(result.rows) > _DISPLAY_ROWS:
            print(f"\n({_DISPLAY_ROWS} of {len(result.rows)} returned rows displayed)")
        else:
            print(f"\n({len(result.rows)} rows)")
        for note in result_notes(result):
            print(note)

    def _show_tables(self) -> None:
        tables, unavailable = self.client.tables()
        for table in tables:
            print(printable(table))
        if not tables:
            print("No tables are available to you.")
        if unavailable:
            print(f"Could not list: {printable(', '.join(unavailable))}")

    def _show_schema(self, table: str) -> None:
        print(format_table(["Column", "Type"], self.client.columns(table)))

    # History is kept apart from local mode and is readable by its owner only.

    def _load_history(self) -> None:
        try:
            readline.clear_history()
            self._history_path.parent.mkdir(parents=True, exist_ok=True)
            os.close(os.open(self._history_path, os.O_WRONLY | os.O_CREAT, 0o600))
            os.chmod(self._history_path, 0o600)
            if self._history_path.stat().st_size:
                readline.read_history_file(str(self._history_path))
        except Exception:
            pass

    def _save_history(self) -> None:
        try:
            readline.set_history_length(1000)
            readline.write_history_file(str(self._history_path))
        except Exception:
            pass
        finally:
            readline.clear_history()
