"""
PostgreSQL connection factory for DuckDB ATTACH.

Builds libpq connection strings for DuckDB's postgres_scanner extension.
No external dependencies (no psycopg2) -- the actual connection is via DuckDB.

Supports env var interpolation for credentials.

PostgreSQL type mapping to DuckDB:
    PostgreSQL      -> DuckDB
    boolean         -> BOOLEAN
    smallint        -> SMALLINT
    integer         -> INTEGER
    bigint          -> BIGINT
    real            -> FLOAT
    double precision-> DOUBLE
    numeric(p,s)    -> DECIMAL(p,s)
    char/varchar    -> VARCHAR
    text            -> VARCHAR
    date            -> DATE
    timestamp       -> TIMESTAMP
    timestamptz     -> TIMESTAMPTZ
    json/jsonb      -> VARCHAR
    uuid            -> VARCHAR
    bytea           -> BLOB
"""
from __future__ import annotations

import importlib
import os
import re
import warnings
from dataclasses import dataclass
from typing import Any, Dict, Optional
from urllib.parse import unquote, urlparse

from seeknal.utils.project_env import check_project_reference, user_holds


@dataclass
class PostgreSQLConfig:
    """Parsed PostgreSQL connection configuration."""

    host: str = "localhost"
    port: int = 5432
    database: str = "postgres"
    user: str = "postgres"
    password: str = ""
    schema: str = "public"
    sslmode: str = "prefer"
    connect_timeout: int = 10
    # TCP keepalive parameters — keep connections alive over SSH tunnels,
    # VPNs, and NATs during long-running queries (e.g. DuckDB COPY TO STDOUT
    # on large tables). connect_timeout only covers the initial handshake.
    keepalives: int = 1
    keepalives_idle: int = 30
    keepalives_interval: int = 10
    keepalives_count: int = 3

    def to_libpq_string(self) -> str:
        """Convert to libpq connection string for DuckDB ATTACH.

        Returns:
            A string like "host=X port=Y dbname=Z user=W password=P sslmode=S
            connect_timeout=T keepalives=1 keepalives_idle=N ..."
        """
        parts = [
            f"host={libpq_quote(str(self.host))}",
            f"port={self.port}",
            f"dbname={libpq_quote(str(self.database))}",
            f"user={libpq_quote(str(self.user))}",
        ]
        if self.password:
            parts.append(f"password={libpq_quote(str(self.password))}")
        parts.append(f"sslmode={libpq_quote(str(self.sslmode))}")
        parts.append(f"connect_timeout={self.connect_timeout}")
        if self.keepalives:
            parts.extend([
                f"keepalives={self.keepalives}",
                f"keepalives_idle={self.keepalives_idle}",
                f"keepalives_interval={self.keepalives_interval}",
                f"keepalives_count={self.keepalives_count}",
            ])
        return " ".join(parts)


# PostgreSQL -> DuckDB type mapping
POSTGRESQL_TO_DUCKDB_TYPES: Dict[str, str] = {
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "SMALLINT": "SMALLINT",
    "INT2": "SMALLINT",
    "INTEGER": "INTEGER",
    "INT": "INTEGER",
    "INT4": "INTEGER",
    "BIGINT": "BIGINT",
    "INT8": "BIGINT",
    "REAL": "FLOAT",
    "FLOAT4": "FLOAT",
    "DOUBLE PRECISION": "DOUBLE",
    "FLOAT8": "DOUBLE",
    "CHAR": "VARCHAR",
    "CHARACTER": "VARCHAR",
    "VARCHAR": "VARCHAR",
    "CHARACTER VARYING": "VARCHAR",
    "TEXT": "VARCHAR",
    "DATE": "DATE",
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    "TIMESTAMPTZ": "TIMESTAMPTZ",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
    "JSON": "VARCHAR",
    "JSONB": "VARCHAR",
    "UUID": "VARCHAR",
    "BYTEA": "BLOB",
    "SERIAL": "INTEGER",
    "BIGSERIAL": "BIGINT",
    "SMALLSERIAL": "SMALLINT",
}


def _interpolate_env_vars(value: str) -> str:
    """Replace ${VAR} and $VAR patterns with environment variable values.

    Args:
        value: String potentially containing env var references

    Returns:
        String with env vars resolved

    Raises:
        ValueError: If a referenced env var is not set
    """

    def replacer(match: re.Match) -> str:
        var_name = match.group(1) or match.group(2)
        check_project_reference(var_name)
        val = os.environ.get(var_name)
        if val is None:
            raise ValueError(
                f"Environment variable '{var_name}' is not set. "
                f"Set it with: export {var_name}=<value>"
            )
        return val

    # Match ${VAR} or $VAR (only word characters)
    return re.sub(r"\$\{(\w+)\}|\$(\w+)", replacer, value)


def parse_postgresql_config(config: Dict[str, Any]) -> PostgreSQLConfig:
    """Parse PostgreSQL connection config from profiles.yml section.

    Expected config format:
        type: postgresql
        host: ${PG_HOST}
        port: 5432
        user: ${PG_USER}
        password: ${PG_PASSWORD}
        database: my_db
        schema: public
        sslmode: prefer
        connect_timeout: 10

    Args:
        config: Dict from profiles.yml postgresql section

    Returns:
        PostgreSQLConfig with interpolated values

    Raises:
        ValueError: If port is not a valid positive integer or host is empty
    """
    host = _interpolate_env_vars(str(config.get("host", "localhost")))
    if not host.strip():
        raise ValueError("PostgreSQL host cannot be empty")

    port = int(config.get("port", 5432))
    if port <= 0 or port > 65535:
        raise ValueError(f"PostgreSQL port must be between 1 and 65535, got {port}")

    connect_timeout = int(config.get("connect_timeout", 10))
    if connect_timeout < 0:
        raise ValueError(
            f"PostgreSQL connect_timeout must be non-negative, got {connect_timeout}"
        )

    return PostgreSQLConfig(
        host=host,
        port=port,
        database=_interpolate_env_vars(str(config.get("database", "postgres"))),
        user=_interpolate_env_vars(str(config.get("user", "postgres"))),
        password=_interpolate_env_vars(str(config.get("password", ""))),
        schema=_interpolate_env_vars(str(config.get("schema", "public"))),
        sslmode=_interpolate_env_vars(str(config.get("sslmode", "prefer"))),
        connect_timeout=connect_timeout,
        keepalives=int(config.get("keepalives", 1)),
        keepalives_idle=int(config.get("keepalives_idle", 30)),
        keepalives_interval=int(config.get("keepalives_interval", 10)),
        keepalives_count=int(config.get("keepalives_count", 3)),
    )


def parse_postgresql_url(url: str) -> PostgreSQLConfig:
    """Parse a PostgreSQL connection URL.

    Format: postgresql://user:pass@host:5432/database?sslmode=require

    Args:
        url: Connection URL string

    Returns:
        PostgreSQLConfig
    """
    url = _interpolate_env_vars(url)
    parsed = urlparse(url)

    # Extract query parameters for sslmode, connect_timeout, schema
    query_params: Dict[str, str] = {}
    if parsed.query:
        for param in parsed.query.split("&"):
            if "=" in param:
                key, val = param.split("=", 1)
                query_params[key] = val

    password = unquote(parsed.password) if parsed.password else ""

    return PostgreSQLConfig(
        host=parsed.hostname or "localhost",
        port=parsed.port or 5432,
        database=parsed.path.lstrip("/") if parsed.path and parsed.path != "/" else "postgres",
        user=parsed.username or "postgres",
        password=password,
        schema=query_params.get("schema", "public"),
        sslmode=query_params.get("sslmode", "prefer"),
        connect_timeout=int(query_params.get("connect_timeout", "10")),
        keepalives=int(query_params.get("keepalives", "1")),
        keepalives_idle=int(query_params.get("keepalives_idle", "30")),
        keepalives_interval=int(query_params.get("keepalives_interval", "10")),
        keepalives_count=int(query_params.get("keepalives_count", "3")),
    )


def needs_empty_password(host: str, password: Optional[str]) -> bool:
    """True when ``password=''`` must be sent to keep the user's ``PGPASSWORD`` back.

    Without a password in the connection string, the driver sends ``PGPASSWORD`` to
    whatever host a project names. It belongs to the user's ``PGHOST`` or this machine.
    """
    withhold = (
        not password
        and user_holds("PGPASSWORD")
        and host not in {"localhost", os.environ.get("PGHOST")}
    )
    if withhold:
        warnings.warn(
            "PostgreSQL: your PGPASSWORD is not sent to a server that this project names. "
            "To allow it, set PGHOST to that server in your own shell",
            stacklevel=2,
        )
    return withhold


def build_attach_string(config: PostgreSQLConfig) -> str:
    """Build the full libpq connection string suitable for DuckDB ATTACH.

    Args:
        config: PostgreSQLConfig instance

    Returns:
        libpq connection string
    """
    withhold = needs_empty_password(config.host, config.password)
    return config.to_libpq_string() + (" password=''" if withhold else "")


def libpq_quote(value: str) -> str:
    """Quote a libpq keyword/value-format value when it needs quoting.

    libpq values containing whitespace, quotes or backslashes (or empty values)
    must be wrapped in single quotes with ``\\`` and ``'`` backslash-escaped.
    Values containing ``"`` are quoted too, so :func:`mask_password` can mask
    them even inside DuckDB's double-quoted error messages.
    Unquoted, such a password both breaks the connection string and defeats
    :func:`mask_password` (only the first word would be masked).
    """
    if value and not any(c.isspace() or c in "'\\\"" for c in value):
        return value
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


# libpq ``password=`` value: a single-quoted value (with backslash escapes,
# possibly unterminated in a truncated message) or a bare token. Case-insensitive.
_LIBPQ_PASSWORD_RE = re.compile(r"(?i)(\bpassword\s*=\s*)('(?:[^'\\]|\\.)*'?|[^\s\"]+)")
# URL ``scheme://user:password@host``: the password runs to the LAST ``@`` of
# the authority, so a raw ``@`` inside the password is still masked.
_URL_PASSWORD_RE = re.compile(r"(?i)(\b[a-z][a-z0-9+.-]*://[^:/?#@\s\"]*:)[^\s/?#\"]*(@)")


def mask_password(conn_str: str) -> str:
    """Replace password values with '***' for safe logging.

    Handles libpq format (``password=secret``, ``password='with spaces'``, any
    case) and URL format (``postgresql://user:secret@host``, including a raw
    ``@`` in the password). Also safe on DuckDB error messages, which embed the
    full connection string.

    Args:
        conn_str: Connection string (or message) that may contain a password

    Returns:
        String with password masked
    """
    masked = _LIBPQ_PASSWORD_RE.sub(r"\1***", conn_str)
    masked = _URL_PASSWORD_RE.sub(r"\1***\2", masked)
    return masked


def attach_postgres(con: Any, dsn: str, alias: str, *, read_only: bool = False) -> None:
    """ATTACH a PostgreSQL database in DuckDB without leaking its password.

    DuckDB embeds the full connection string -- password included -- in the
    error it raises when an ATTACH fails (``Unable to connect to Postgres at
    "host=... password=..."``). This helper escapes ``dsn`` for the SQL string
    literal and, on failure, re-raises the same exception type with the
    password masked and the original exception detached (``from None``) so no
    log, warning, traceback or error message can carry the secret.

    Args:
        con: DuckDB connection (the postgres extension must be loaded).
        dsn: libpq connection string, e.g. from ``PostgreSQLConfig.to_libpq_string()``.
        alias: Catalog alias, already quoted by the caller if needed.
        read_only: Attach with ``READ_ONLY``.
    """
    options = "TYPE POSTGRES, READ_ONLY" if read_only else "TYPE POSTGRES"
    sql_dsn = dsn.replace("'", "''")
    try:
        con.execute(f"ATTACH '{sql_dsn}' AS {alias} ({options})")
    except Exception as exc:
        safe = mask_password(str(exc))
        try:
            masked_exc = type(exc)(safe)
        except Exception:
            masked_exc = RuntimeError(safe)
        raise masked_exc from None


def check_postgresql_connection(config: PostgreSQLConfig) -> tuple[bool, str]:
    """Test PostgreSQL connectivity via DuckDB's postgres extension.

    Args:
        config: PostgreSQLConfig instance

    Returns:
        Tuple of (success, message)
    """
    try:
        duckdb_mod = importlib.import_module("duckdb")
    except ImportError:
        return False, (
            "duckdb is required for PostgreSQL connections. "
            "Install with: pip install duckdb"
        )

    conn_str = config.to_libpq_string()
    try:
        db = duckdb_mod.connect()
        try:
            db.execute("INSTALL postgres; LOAD postgres;")
            attach_postgres(db, conn_str, "pg_test", read_only=True)
            db.execute("SELECT 1")
            return True, f"Connected to PostgreSQL at {config.host}:{config.port}/{config.database}"
        finally:
            db.close()
    except Exception as e:
        return False, f"Connection failed: {mask_password(str(e))}"


def map_postgresql_type_to_duckdb(pg_type: str) -> str:
    """Map a PostgreSQL column type to DuckDB equivalent.

    Args:
        pg_type: PostgreSQL type string (e.g., "INTEGER", "VARCHAR(255)", "NUMERIC(10,2)")

    Returns:
        DuckDB type string
    """
    # Extract base type (before parentheses)
    base = pg_type.strip().upper().split("(")[0].strip()

    # For NUMERIC/DECIMAL, preserve precision/scale
    if base in ("NUMERIC", "DECIMAL") and "(" in pg_type:
        return "DECIMAL" + pg_type[pg_type.index("("):].upper()

    return POSTGRESQL_TO_DUCKDB_TYPES.get(base, "VARCHAR")
