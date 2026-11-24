"""Governed Atlas Ask client and strict `atlas` work-item block parser."""

from __future__ import annotations

import json
import re
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import httpx

_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_WS_TABLE_ID_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,127}$")
_FORBIDDEN_BLOCK_KEYS = frozenset(
    {"rows", "bearer", "access_token", "user_token", "refresh_token"}
)
_FORBIDDEN_SQL_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "ALTER",
        "CREATE",
        "TRUNCATE",
        "COPY",
        "ATTACH",
        "DETACH",
        "INSTALL",
        "LOAD",
        "PRAGMA",
        "SET",
        "CALL",
        "GRANT",
        "REVOKE",
        "MERGE",
        "EXPORT",
        "IMPORT",
        "EXEC",
        "EXECUTE",
    }
)
_BEARER_RE = re.compile(r"Bearer\s+[A-Za-z0-9._~+/=-]+", re.IGNORECASE)
_ASK_SESSION_KV_RE = re.compile(
    r'(["\']?ask_session["\']?\s*[:=]\s*["\']?)([^"\'\s,;}\]]+)',
    re.IGNORECASE,
)
_MAX_TABLES = 128
_MAX_COLUMNS = 1024
_DEFAULT_MAX_ROWS = 1000
_MAX_ROWS_CEILING = 10000


class AtlasBlockError(ValueError):
    def __init__(self, reason_class: str, message: str) -> None:
        super().__init__(message)
        self.reason_class = reason_class
        self.safe_message = message


class AtlasGovernedError(RuntimeError):
    def __init__(
        self,
        reason_class: str,
        message: str,
        *,
        status_code: int | None = None,
        terminal: bool = True,
    ) -> None:
        super().__init__(message)
        self.reason_class = reason_class
        self.safe_message = message
        self.status_code = status_code
        self.terminal = terminal


@dataclass(frozen=True)
class AtlasTableColumn:
    name: str
    type: str


@dataclass(frozen=True)
class AtlasTableRef:
    workspace_table_id: str
    catalog: str
    schema: str
    table: str
    qualified_name: str
    columns: tuple[AtlasTableColumn, ...] = ()


@dataclass(frozen=True)
class AtlasWorkContext:
    catalog_url: str
    ask_session: str = field(repr=False)
    tables: tuple[AtlasTableRef, ...]

    def __repr__(self) -> str:
        return (
            f"AtlasWorkContext(catalog_url={self.catalog_url!r}, "
            f"tables={len(self.tables)}, ask_session=<redacted>)"
        )

    def lookup(self, workspace_table_id: str) -> AtlasTableRef | None:
        needle = workspace_table_id.strip()
        for ref in self.tables:
            if ref.workspace_table_id == needle or ref.qualified_name == needle:
                return ref
        return None


def redact_ask_session(text: str, secret: str | None = None) -> str:
    if not text:
        return ""
    redacted = text
    if secret:
        clean = secret.strip()
        if clean:
            redacted = re.sub(
                r"Bearer\s+" + re.escape(clean),
                "Bearer [REDACTED]",
                redacted,
                flags=re.IGNORECASE,
            )
            redacted = redacted.replace(clean, "[REDACTED]")
    redacted = _BEARER_RE.sub("Bearer [REDACTED]", redacted)
    redacted = _ASK_SESSION_KV_RE.sub(r"\1[REDACTED]", redacted)
    return redacted


def parse_atlas_block(raw: Any) -> AtlasWorkContext | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise AtlasBlockError(
            "invalid_atlas_block", "Invalid Atlas block: expected an object."
        )
    if any(k in _FORBIDDEN_BLOCK_KEYS for k in raw):
        raise AtlasBlockError(
            "invalid_atlas_block",
            "Invalid Atlas block: forbidden field present.",
        )

    raw_url = raw.get("catalog_url")
    if not isinstance(raw_url, str) or not raw_url.strip():
        raise AtlasBlockError(
            "invalid_atlas_block",
            "Invalid Atlas block: catalog_url is required.",
        )
    catalog_url = raw_url.strip().rstrip("/")
    parsed = urllib.parse.urlsplit(catalog_url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    valid_url = (
        not parsed.username
        and not parsed.password
        and not parsed.query
        and not parsed.fragment
        and (
            (scheme == "https" and bool(host))
            or (scheme == "http" and host in _LOOPBACK_HOSTS)
        )
    )
    if not valid_url:
        raise AtlasBlockError(
            "invalid_atlas_block",
            "Invalid Atlas block: catalog_url must be https (or loopback http).",
        )

    raw_session = raw.get("ask_session")
    if (
        not isinstance(raw_session, str)
        or not raw_session.strip()
        or any(ch.isspace() or ord(ch) < 32 for ch in raw_session)
    ):
        raise AtlasBlockError(
            "invalid_atlas_block",
            "Invalid Atlas block: ask_session is required.",
        )
    ask_session = raw_session.strip()

    raw_tables = raw.get("tables")
    if not isinstance(raw_tables, list) or not raw_tables or len(raw_tables) > _MAX_TABLES:
        raise AtlasBlockError(
            "invalid_atlas_block",
            "Invalid Atlas block: tables must be a non-empty bounded list.",
        )

    parsed_tables: list[AtlasTableRef] = []
    seen_ids: set[str] = set()
    for entry in raw_tables:
        if not isinstance(entry, Mapping):
            raise AtlasBlockError(
                "invalid_atlas_block",
                "Invalid Atlas block: each table entry must be an object.",
            )
        if any(k in _FORBIDDEN_BLOCK_KEYS for k in entry):
            raise AtlasBlockError(
                "invalid_atlas_block",
                "Invalid Atlas block: forbidden field in table entry.",
            )
        ws_id = entry.get("workspace_table_id")
        cat = entry.get("catalog")
        sch = entry.get("schema")
        tbl = entry.get("table")
        qname = entry.get("qualified_name")
        if (
            not isinstance(ws_id, str)
            or not _WS_TABLE_ID_RE.fullmatch(ws_id)
            or not isinstance(cat, str)
            or not _IDENT_RE.fullmatch(cat)
            or not isinstance(sch, str)
            or not _IDENT_RE.fullmatch(sch)
            or not isinstance(tbl, str)
            or not _IDENT_RE.fullmatch(tbl)
            or not isinstance(qname, str)
            or qname != f"{cat}.{sch}.{tbl}"
        ):
            raise AtlasBlockError(
                "invalid_atlas_block",
                "Invalid Atlas block: malformed table reference.",
            )
        if ws_id in seen_ids:
            continue
        seen_ids.add(ws_id)

        raw_cols = entry.get("columns", [])
        if not isinstance(raw_cols, list) or len(raw_cols) > _MAX_COLUMNS:
            raise AtlasBlockError(
                "invalid_atlas_block",
                "Invalid Atlas block: malformed columns list.",
            )
        cols: list[AtlasTableColumn] = []
        for col in raw_cols:
            if not isinstance(col, Mapping):
                raise AtlasBlockError(
                    "invalid_atlas_block",
                    "Invalid Atlas block: each column must be an object.",
                )
            cname = col.get("name")
            ctype = col.get("type")
            if (
                not isinstance(cname, str)
                or not cname.strip()
                or not isinstance(ctype, str)
                or not ctype.strip()
            ):
                raise AtlasBlockError(
                    "invalid_atlas_block",
                    "Invalid Atlas block: column requires name and type.",
                )
            cols.append(AtlasTableColumn(name=cname.strip(), type=ctype.strip()))

        parsed_tables.append(
            AtlasTableRef(
                workspace_table_id=ws_id,
                catalog=cat,
                schema=sch,
                table=tbl,
                qualified_name=qname,
                columns=tuple(cols),
            )
        )

    return AtlasWorkContext(
        catalog_url=catalog_url,
        ask_session=ask_session,
        tables=tuple(parsed_tables),
    )


def _strip_sql_literals_and_comments(sql: str) -> str:
    out: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":
            out.append("''")
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            while i < n and sql[i] != "\n":
                i += 1
            out.append(" ")
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i += 2
            out.append(" ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def validate_single_select(sql: str) -> str:
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError("SQL query must be a non-empty SELECT statement.")
    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    if not cleaned:
        raise ValueError("SQL query must be a non-empty SELECT statement.")

    stripped = _strip_sql_literals_and_comments(cleaned)
    if ";" in stripped:
        raise ValueError("Only a single SELECT statement is allowed.")

    tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", stripped)
    if not tokens or tokens[0].upper() not in ("SELECT", "WITH"):
        raise ValueError("Only a single SELECT statement is allowed.")
    if tokens[0].upper() == "WITH" and "SELECT" not in {t.upper() for t in tokens}:
        raise ValueError("CTE query must contain a SELECT statement.")

    for tok in tokens:
        if tok.upper() in _FORBIDDEN_SQL_KEYWORDS:
            raise ValueError(
                f"Statement keyword '{tok.upper()}' is not allowed in Atlas governed queries."
            )
    return cleaned


def rewrite_workspace_table_id(sql: str, ref: AtlasTableRef) -> str:
    stripped_input = _strip_sql_literals_and_comments(sql)
    if ref.qualified_name in stripped_input:
        return sql
    ws = re.escape(ref.workspace_table_id)
    pattern = re.compile(
        rf'(?<![A-Za-z0-9_.])(?:`{ws}`|"{ws}"|\b{ws}\b)(?![A-Za-z0-9_.])'
    )

    result: list[str] = []
    i = 0
    n = len(sql)
    buf: list[str] = []

    def _flush() -> None:
        if buf:
            result.append(pattern.sub(ref.qualified_name, "".join(buf)))
            buf.clear()

    while i < n:
        ch = sql[i]
        if ch == "'":
            _flush()
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            result.append(sql[start:i])
            continue
        buf.append(ch)
        i += 1
    _flush()
    rewritten = "".join(result)
    stripped_rewritten = _strip_sql_literals_and_comments(rewritten)
    if (
        ref.qualified_name not in stripped_rewritten
        and f"{ref.schema}.{ref.table}" not in stripped_rewritten
    ):
        raise ValueError(
            f"SQL must reference workspace table '{ref.workspace_table_id}' or '{ref.qualified_name}'."
        )
    return rewritten


def build_atlas_instructions(ctx: AtlasWorkContext) -> str:
    lines = [
        "",
        "## Governed Atlas Tables (Authoritative for This Request)",
        "",
        "The user's workspace includes governed Atlas tables. For any question about "
        "these tables, Atlas data takes precedence over local project tables (such as "
        "`ingest_sales`). Always use `query_atlas_table(workspace_table_id, sql)` with "
        "a single read-only `SELECT` statement (and `describe_atlas_table` if you need "
        "live schema details). Never use local DuckDB `execute_sql` for these tables.",
        "",
    ]
    for ref in ctx.tables:
        cols_desc = ", ".join(f"{c.name} ({c.type})" for c in ref.columns) or "(columns via describe_atlas_table)"
        lines.append(
            f"- workspace_table_id: `{ref.workspace_table_id}` -> `{ref.qualified_name}`"
        )
        lines.append(f"  columns: {cols_desc}")
    return "\n".join(lines)


class AtlasGovernedClient:
    def __init__(
        self,
        ctx: AtlasWorkContext,
        *,
        transport: httpx.BaseTransport | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        self._ctx = ctx
        self._transport = transport
        self._timeout_s = timeout_s

    def _classify_response_error(self, status_code: int) -> AtlasGovernedError:
        if status_code == 401:
            return AtlasGovernedError(
                "atlas_auth_failed",
                "Atlas Ask session expired or unauthorized.",
                status_code=401,
                terminal=True,
            )
        if status_code == 403:
            return AtlasGovernedError(
                "atlas_access_denied",
                "Atlas access denied for the requested table.",
                status_code=403,
                terminal=True,
            )
        if status_code == 409:
            return AtlasGovernedError(
                "atlas_conflict",
                "Atlas table or workspace state is expired.",
                status_code=409,
                terminal=True,
            )
        if status_code == 429:
            return AtlasGovernedError(
                "atlas_rate_limited",
                "Atlas query rate limit exceeded.",
                status_code=429,
                terminal=True,
            )
        if status_code in (400, 422):
            return AtlasGovernedError(
                "atlas_invalid_query",
                "Atlas rejected the governed SQL query.",
                status_code=status_code,
                terminal=False,
            )
        return AtlasGovernedError(
            "atlas_unavailable",
            "Atlas governed query service is unavailable.",
            status_code=status_code,
            terminal=True,
        )

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self._ctx.catalog_url}{path}"
        headers = {
            "Authorization": f"Bearer {self._ctx.ask_session}",
            "Accept": "application/json",
        }
        try:
            with httpx.Client(
                follow_redirects=False,
                trust_env=False,
                timeout=self._timeout_s,
                transport=self._transport,
            ) as client:
                resp = client.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    headers=headers,
                )
        except httpx.TimeoutException:
            raise AtlasGovernedError(
                "atlas_timeout",
                "Atlas governed query service timed out.",
                terminal=True,
            ) from None
        except httpx.HTTPError:
            raise AtlasGovernedError(
                "atlas_unavailable",
                "Atlas governed query service is unavailable.",
                terminal=True,
            ) from None

        if resp.status_code != 200:
            raise self._classify_response_error(resp.status_code)

        try:
            data = json.loads(resp.content.decode("utf-8"))
        except Exception:
            raise AtlasGovernedError(
                "atlas_unavailable",
                "Atlas governed query service returned malformed JSON.",
                terminal=True,
            ) from None
        if not isinstance(data, dict):
            raise AtlasGovernedError(
                "atlas_unavailable",
                "Atlas governed query service returned an invalid payload.",
                terminal=True,
            )
        return data

    def query(
        self,
        sql: str,
        *,
        catalog: str,
        max_rows: int = _DEFAULT_MAX_ROWS,
    ) -> dict[str, Any]:
        bounded_rows = max(1, min(int(max_rows), _MAX_ROWS_CEILING))
        return self._request_json(
            "POST",
            "/api/ask/v1/query",
            json_body={
                "sql": sql,
                "catalog": catalog,
                "maxRows": bounded_rows,
            },
        )

    def schema(
        self,
        *,
        catalog: str | None = None,
        db: str | None = None,
        table: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, str] = {}
        if catalog:
            params["catalog"] = catalog
        if db:
            params["db"] = db
        if table:
            params["table"] = table
        return self._request_json("GET", "/api/ask/v1/schema", params=params)
