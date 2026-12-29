"""Read Atlas tables as the signed-in person, through the Atlas BI query API.

``POST /api/bi/v1/query`` and ``GET /api/bi/v1/schema`` are the endpoints BI tools
use: Atlas checks the person's access, masks and filters the rows on the server,
limits their number and records the query under the person's name.

This client holds only the login stored by ``seeknal auth login``. It never uses a
service token or a storage key, and it has no local query engine. The address it
sends the login to comes from the user's own environment or saved configuration,
never from a project's ``.env``.
"""

from __future__ import annotations

import ipaddress
import json
import os
import time
import unicodedata
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Optional
from urllib.parse import urlsplit

import httpx

from seeknal.integrations.atlas_config import atlas_config
from seeknal.integrations.atlas_governance import (
    refresh_access_token,
    user_email_from_credentials,
    user_sub_from_credentials,
    user_token_from_credentials,
)

QUERY_PATH = "/api/bi/v1/query"
SCHEMA_PATH = "/api/bi/v1/schema"
#: Atlas returns this many rows when the caller does not ask for a number.
DEFAULT_MAX_ROWS = 1_000
#: Atlas never returns more rows than this for one query.
MAX_ROWS_CEILING = 10_000

# Atlas stops a query after 30 seconds and may hold it in a queue before that.
_TIMEOUT_SECONDS = 70.0
_BUSY_RETRIES = 2
_MAX_RETRY_AFTER_SECONDS = 5.0
#: Schema levels that have tables below them.
_DATABASE_KINDS = ("database", "schema")

SIGN_IN_HINT = "Run `seeknal auth login`"

#: Such an address would replace the person's login and be printed in messages.
ADDRESS_WITH_LOGIN = (
    "The Atlas address contains a user name or password, so it is not used. Set the address "
    f"without them, then sign in. {SIGN_IN_HINT}."
)


class AtlasQueryError(RuntimeError):
    """A query or schema request that Atlas did not answer with a result."""

    def __init__(
        self, message: str, *, status: Optional[int] = None, request_id: Optional[str] = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.request_id = request_id


class AtlasSignInRequired(AtlasQueryError):
    """There is no usable login."""


@dataclass(frozen=True)
class QueryResult:
    columns: list[str]
    rows: list[tuple[Any, ...]]
    truncated: bool
    masked_columns: tuple[str, ...]
    truncated_cells: bool
    request_id: str


def atlas_query_url() -> str:
    """The Atlas address for queries, or ``""`` when the user has not set one."""
    url = os.getenv("ATLAS_PORTAL_URL", "").strip() or atlas_config().portal_url
    return url.rstrip("/")


def unencrypted_warning(url: str) -> str:
    """What to tell the person when ``url`` is plain http to another machine, else ``""``."""
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower()
    except ValueError:
        return ""
    if parts.scheme != "http" or host == "localhost":
        return ""
    try:
        if ipaddress.ip_address(host).is_loopback:
            return ""
    except ValueError:
        pass
    if os.getenv("ATLAS_PORTAL_URL", "").strip():
        way_out = "set it in ATLAS_PORTAL_URL"
    else:
        way_out = (
            "set it with `seeknal auth config set --host https://<atlas-host> "
            "--portal-url https://<portal-address>`"
        )
    return (
        "Warning: the Atlas address is http, so your login and the rows travel unencrypted. "
        f"If your Atlas has an https address, {way_out}."
    )


def printable(text: str) -> str:
    """Drop control characters so server text cannot drive the terminal.

    Other spaces, such as the non-breaking one, become an ordinary space.
    """
    return "".join(
        " " if unicodedata.category(ch) == "Zs" else ch
        for ch in text
        if ch.isprintable() or ch in "\n\t" or unicodedata.category(ch) == "Zs"
    )


def _decimals(value: Any) -> Iterator[Decimal]:
    """Every decimal in a cell, also inside lists and objects."""
    if isinstance(value, Decimal):
        yield value
    elif isinstance(value, (list, dict)):
        for item in value.values() if isinstance(value, dict) else value:
            yield from _decimals(item)


def _is_exact_float(number: Decimal) -> bool:
    """Whether a float prints this number with the digits Atlas sent."""
    return Decimal(repr(float(number))).as_tuple() == number.as_tuple()


def _one_number_type(cells: list[Any], declared: str) -> list[Any]:
    """The cells of one column with one type for its numbers: exact decimals or floats.

    The declared type decides. When it says neither, the column holds decimals as soon as
    one number needs them.
    """
    declared = declared.strip().lower()
    if declared.startswith(("decimal", "numeric")):
        exact = True
    elif declared.startswith(("double", "float", "real")):
        exact = False
    else:
        numbers = [number for cell in cells for number in _decimals(cell)]
        if not numbers:
            return cells
        # Only a float column holds NaN or Infinity, which are parsed as floats.
        exact = not any(isinstance(cell, float) for cell in cells) and (
            any(not _is_exact_float(number) for number in numbers)
            or any(type(cell) is int and abs(cell) > 2**53 for cell in cells)
        )

    def convert(value: Any) -> Any:
        if isinstance(value, Decimal):
            return value if exact else float(value)
        if isinstance(value, list):
            return [convert(item) for item in value]
        if isinstance(value, dict):
            return {key: convert(item) for key, item in value.items()}
        return value

    whole = Decimal if exact else float
    return [whole(cell) if type(cell) is int else convert(cell) for cell in cells]


class AtlasQueryClient:
    """Calls the Atlas BI API with the signed-in person's token."""

    def __init__(self, base_url: str, *, transport: Optional[httpx.BaseTransport] = None) -> None:
        if not base_url:
            raise AtlasQueryError("No Atlas address is set.")
        if "@" in base_url:
            raise AtlasQueryError(ADDRESS_WITH_LOGIN)
        self.base_url = base_url.rstrip("/")
        self._transport = transport

    # -- identity ----------------------------------------------------------------

    def signed_in_user(self) -> str:
        """Name the signed-in person, or raise :class:`AtlasSignInRequired`."""
        if not user_token_from_credentials():
            raise AtlasSignInRequired(f"You are not signed in to Atlas. {SIGN_IN_HINT}.")
        return printable(
            user_email_from_credentials() or user_sub_from_credentials() or "signed-in user"
        )

    # -- requests ----------------------------------------------------------------

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[dict[str, str]] = None,
        body: Optional[dict[str, Any]] = None,
    ) -> tuple[Any, httpx.Headers, str]:
        token = user_token_from_credentials()
        if not token:
            raise AtlasSignInRequired(f"You are not signed in to Atlas. {SIGN_IN_HINT}.")

        request_id = str(uuid.uuid4())
        url = f"{self.base_url}{path}"
        refreshed = False
        busy_retries = 0
        # Leaving this block closes the connection, also on Ctrl+C. Atlas cancels
        # the query of a caller that disconnects.
        try:
            with httpx.Client(
                follow_redirects=False, timeout=_TIMEOUT_SECONDS, transport=self._transport
            ) as client:
                while True:
                    response = client.request(
                        method,
                        url,
                        params=params,
                        json=body,
                        headers={
                            "Authorization": f"Bearer {token}",
                            "Accept": "application/json",
                            "X-Request-Id": request_id,
                        },
                    )
                    if response.status_code == 401 and not refreshed:
                        refreshed = True
                        renewed = refresh_access_token()
                        if renewed:
                            token = renewed
                            continue
                    if response.status_code == 429 and busy_retries < _BUSY_RETRIES:
                        delay = _retry_after(response)
                        if delay is not None:
                            busy_retries += 1
                            time.sleep(delay)
                            continue
                    break
        except httpx.TimeoutException:
            raise AtlasQueryError("Atlas did not answer in time.", request_id=request_id) from None
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            raise AtlasQueryError(
                f"Cannot reach Atlas at {self.base_url} ({type(exc).__name__}).",
                request_id=request_id,
            ) from None

        request_id = printable(response.headers.get("x-request-id", request_id))
        if response.status_code != 200:
            raise _refusal(response, request_id)
        try:
            data = json.loads(response.content, parse_float=Decimal)
        except ValueError:
            data = None
        if not isinstance(data, dict):
            raise AtlasQueryError(
                "Atlas sent an answer that is not a result. Check the Atlas address.",
                status=200,
                request_id=request_id,
            )
        return data, response.headers, request_id

    def query(self, sql: str, *, max_rows: int = DEFAULT_MAX_ROWS) -> QueryResult:
        """Run one read-only statement. Atlas decides what the person may read."""
        statement = sql.strip().rstrip(";").strip()
        if not statement:
            raise AtlasQueryError("No SQL provided.")
        if max_rows < 1:
            raise AtlasQueryError("The row limit must be 1 or more.")
        data, headers, request_id = self._request(
            "POST",
            QUERY_PATH,
            body={"sql": statement, "maxRows": min(max_rows, MAX_ROWS_CEILING)},
        )
        try:
            names = [str(column["name"]) for column in data["columns"]]
            types = [str(column.get("type") or "") for column in data["columns"]]
            # A row is an object, so it holds one value for each name.
            for name in names:
                if names.count(name) > 1:
                    raise AtlasQueryError(
                        f"The result has more than one column called '{printable(name)}'. "
                        "Give each column its own name with AS.",
                        status=200,
                        request_id=request_id,
                    )
                if any(name not in row for row in data["rows"]):
                    raise AtlasQueryError(
                        f"Atlas sent a row with no value for column '{printable(name)}'.",
                        status=200,
                        request_id=request_id,
                    )
            cells = [
                _one_number_type([row[name] for row in data["rows"]], declared)
                for name, declared in zip(names, types)
            ]
            rows = list(zip(*cells)) if names else [() for _ in data["rows"]]
        except (KeyError, TypeError, AttributeError):
            raise AtlasQueryError(
                "Atlas sent a result in an unknown form.", status=200, request_id=request_id
            ) from None
        masked = headers.get("x-masked-columns", "")
        return QueryResult(
            columns=names,
            rows=rows,
            truncated=data.get("truncated") is True,
            masked_columns=tuple(
                printable(part.strip()) for part in masked.split(",") if part.strip()
            ),
            truncated_cells=headers.get("x-truncated-cells", "").lower() == "true",
            request_id=request_id,
        )

    # -- schema ------------------------------------------------------------------

    def schema(self, **params: str) -> list[dict[str, Any]]:
        """One level of the tables the person may see: ``catalog``, ``db``, ``table``."""
        data, _, _ = self._request("GET", SCHEMA_PATH, params=params or None)
        nodes = data.get("nodes")
        if not isinstance(nodes, list):
            raise AtlasQueryError("Atlas sent a table list in an unknown form.", status=200)
        return [node for node in nodes if isinstance(node, dict) and node.get("name")]

    def tables(self) -> tuple[list[str], list[str]]:
        """Every table the person may see, and the catalogs that could not be listed."""
        found: list[str] = []
        unavailable: list[str] = []
        for catalog in self.schema():
            name = str(catalog["name"])
            try:
                for database in self.schema(catalog=name):
                    if database.get("kind") not in _DATABASE_KINDS:
                        continue
                    for table in self.schema(catalog=name, db=str(database["name"])):
                        found.append(
                            str(
                                table.get("qualifiedName")
                                or f"{name}.{database['name']}.{table['name']}"
                            )
                        )
            except AtlasSignInRequired:
                raise
            except AtlasQueryError:
                unavailable.append(name)
        return sorted(found), unavailable

    def columns(self, table: str) -> list[tuple[str, str]]:
        """(name, type) of the columns of ``db.table`` or ``catalog.db.table``."""
        parts = table.split(".")
        if len(parts) == 2:
            params = {"db": parts[0], "table": parts[1]}
        elif len(parts) == 3:
            params = {"catalog": parts[0], "db": parts[1], "table": parts[2]}
        else:
            raise AtlasQueryError("Give the table as database.table or catalog.database.table.")
        return [
            (str(node["name"]), str(node.get("dataType", ""))) for node in self.schema(**params)
        ]


def _retry_after(response: httpx.Response) -> Optional[float]:
    try:
        delay = float(response.headers.get("retry-after", ""))
    except ValueError:
        return None
    return delay if 0 <= delay <= _MAX_RETRY_AFTER_SECONDS else None


def _refusal(response: httpx.Response, request_id: str) -> AtlasQueryError:
    status = response.status_code
    detail = ""
    try:
        error = response.json()["error"]
        detail = printable(str(error["message"]))[:500]
    except (ValueError, KeyError, TypeError):
        pass

    if status == 401:
        return AtlasSignInRequired(
            f"Your Atlas sign-in has expired or was not accepted. {SIGN_IN_HINT}.",
            status=status,
            request_id=request_id,
        )
    if status == 403 and "authorized party" in detail.lower():
        message = (
            "This Atlas does not yet accept queries from the Seeknal command line. "
            "Ask your Atlas administrator to allow its client for the BI query API."
        )
    elif 300 <= status < 400:
        message = "Atlas answered with a redirect. Check the Atlas address."
    else:
        fallback = {
            403: "Atlas refused access.",
            429: "Atlas is busy. Try again shortly.",
            503: "Atlas cannot run queries right now.",
            504: "The query ran longer than Atlas allows.",
        }
        message = detail or fallback.get(status, f"Atlas answered with HTTP {status}.")
    return AtlasQueryError(message, status=status, request_id=request_id)
