"""Minimal SQL REPL for seeknal using DuckDB.

Uses DuckDB scanner extensions to query postgres, mysql, sqlite databases
and native DuckDB for parquet/csv files.
"""
from __future__ import annotations

import os
import re
import readline
import sys
from pathlib import Path
from typing import Optional

import duckdb
from tabulate import tabulate

from seeknal.utils.duckdb_compat import avoid_stale_file_reads
from seeknal.utils.path_security import is_insecure_path
from seeknal.db_utils import sanitize_error_message
from seeknal.utils.sql_names import quote_identifier


# SQL operation allowlist for security
ALLOWED_SQL_PATTERNS = [
    r'^\s*SELECT\s+',           # SELECT queries
    r'^\s*WITH\s+',             # CTEs (Common Table Expressions)
    r'^\s*EXPLAIN\s+',          # Query explain plans
    r'^\s*DESCRIBE\s+',         # Table descriptions
    r'^\s*SHOW\s+',             # Show commands
    r'^\s*PRAGMA\s+',           # SQLite/DuckDB pragma commands
    r'^\s*DESC\s+',             # Short for DESCRIBE
]

# Dangerous SQL keywords that are NOT allowed in REPL
DANGEROUS_SQL_KEYWORDS = [
    'DROP', 'DELETE', 'UPDATE', 'INSERT', 'CREATE',
    'ALTER', 'TRUNCATE', 'GRANT', 'REVOKE', 'EXECUTE',
    'CALL', 'COPY', 'IMPORT', 'EXPORT'
]


def _warn_not_connected(name: str, error: Exception) -> None:
    """Say that a connection was skipped. The error text can hold the password, so leave it out."""
    import warnings
    from seeknal.utils.project_env import PersonalSecretRefused

    # This one names a variable, never its value
    reason = str(error) if isinstance(error, PersonalSecretRefused) else (
        "Check its host, user and password in profiles.yml."
    )
    warnings.warn(
        f"REPL: PostgreSQL connection '{name}' is not available ({type(error).__name__}). {reason}",
        stacklevel=2,
    )


def validate_sql(sql: str) -> tuple[bool, str]:
    """Validate SQL query against security rules.

    Args:
        sql: The SQL query to validate

    Returns:
        Tuple of (is_valid, error_message)
        - is_valid: True if query passes validation
        - error_message: Empty string if valid, error description if invalid
    """
    # Remove leading/trailing whitespace for checking
    sql_stripped = sql.strip()

    # Check for empty query
    if not sql_stripped:
        return True, ""

    # Check for dangerous keywords (case-insensitive)
    sql_upper = sql_stripped.upper()
    for keyword in DANGEROUS_SQL_KEYWORDS:
        # Use word boundary to avoid false positives (e.g., "column_name" shouldn't match "UPDATE")
        pattern = r'\b' + keyword + r'\b'
        if re.search(pattern, sql_upper):
            return False, (
                f"Dangerous keyword '{keyword}' not allowed in REPL. "
                f"REPL is read-only for data exploration."
            )

    # Check against allowlist - query must start with allowed pattern
    is_allowed = any(re.match(pattern, sql_stripped, re.IGNORECASE) for pattern in ALLOWED_SQL_PATTERNS)
    if not is_allowed:
        return False, (
            "Only SELECT and read-only queries are allowed in REPL. "
            "Allowed: SELECT, WITH, EXPLAIN, DESCRIBE, SHOW, PRAGMA."
        )

    return True, ""


# Scanner extensions to load
EXTENSIONS = ["postgres", "mysql", "sqlite"]


ATLAS_NOT_ATTACHED = (
    "REPL: Atlas tables are not attached, so their values do not reach an AI provider "
    "outside this machine. See ATLAS_ASK_EGRESS_TIER."
)


class REPL:
    """Simple SQL REPL using DuckDB as the single query engine."""

    def __init__(
        self,
        project_path: Optional[Path] = None,
        profile_path: Optional[Path] = None,
        env_name: Optional[str] = None,
        skip_history: bool = False,
        attach_atlas_catalog: Optional[bool] = None,
        atlas_rows: bool = True,
        own_iceberg_only: bool = False,
    ) -> None:
        self.conn = duckdb.connect(":memory:")
        avoid_stale_file_reads(self.conn)
        self.attached: set[str] = set()
        self._starrocks_connections: dict = {}
        self._active_starrocks: Optional[str] = None
        # Set by ``run_repl`` when Atlas mode can be switched to. The REPL itself
        # holds no Atlas login; ``.atlas`` only ends the loop.
        self.atlas_switch = False
        self.project_path = project_path
        self.profile_path = profile_path
        self.env_name = env_name
        # ``seeknal repl`` passes True. Every other REPL (Ask/agent, sandbox, tests)
        # attaches the Atlas catalog only when governance is opted in
        # (ATLAS_GOVERNANCE / ``seeknal auth config set --governance``), so merely
        # configuring Atlas never makes them contact it (see _register_atlas_catalog).
        if attach_atlas_catalog is None:
            from seeknal.integrations.atlas_governance import governance_enabled

            attach_atlas_catalog = governance_enabled()
        self.attach_atlas_catalog = attach_atlas_catalog
        # False for an Ask whose model may not receive values from Atlas tables.
        from seeknal.integrations.atlas_config import atlas_withheld

        self.atlas_rows = atlas_rows and not atlas_withheld()
        #: Names of the catalogs left out because of ``atlas_rows``.
        self.not_attached: set[str] = set()
        # True outside Ask: an Iceberg catalog that `seeknal run` would refuse is not
        # attached either (see ``local_read_refused``).
        self.own_iceberg_only = own_iceberg_only
        self._refused_iceberg: set[str] = set()
        self._registered_parquets: int = 0
        self._registered_pg: int = 0
        self._registered_iceberg: int = 0
        self._registered_atlas: int = 0
        self._node_count: int = 0
        self._last_run: Optional[str] = None
        self._load_extensions()
        if not skip_history:
            self._setup_history()
        if self.project_path:
            self._load_run_state()
            self._auto_register_project()

    def _load_extensions(self) -> None:
        """Install and load DuckDB scanner extensions."""
        for ext in EXTENSIONS:
            try:
                self.conn.execute(f"INSTALL {ext}")
                self.conn.execute(f"LOAD {ext}")
            except Exception:
                pass  # Extension may already be installed or unavailable

    def _setup_history(self) -> None:
        """Configure readline history."""
        history_dir = Path.home() / ".seeknal"
        history_dir.mkdir(parents=True, exist_ok=True)
        self._history_path = history_dir / ".repl_history"

        try:
            if self._history_path.exists():
                readline.read_history_file(str(self._history_path))
            readline.set_history_length(1000)
        except Exception:
            pass

    def _load_run_state(self) -> None:
        """Load run state to get node count and last run timestamp.

        When env_name is set, tries the environment's run_state first,
        falls back to production state.
        """
        if self.env_name:
            env_state = self.project_path / "target" / "environments" / self.env_name / "run_state.json"
            if env_state.exists():
                try:
                    import json
                    with open(env_state) as f:
                        data = json.load(f)
                    self._node_count = len(data.get("nodes", {}))
                    self._last_run = data.get("last_run")
                    return
                except Exception:
                    pass
        state_path = self.project_path / "target" / "run_state.json"
        if not state_path.exists():
            return
        try:
            import json
            with open(state_path) as f:
                data = json.load(f)
            self._node_count = len(data.get("nodes", {}))
            self._last_run = data.get("last_run")
        except Exception:
            pass  # Best-effort

    def _auto_register_project(self) -> None:
        """Auto-register queryable data from the project context.

        Three phases, each best-effort (failures emit warnings):
        1. Register intermediate parquets from target/intermediate/ and target/cache/ as views
        2. Attach PostgreSQL connections read-only via DuckDB ATTACH
        3. Attach Iceberg catalogs via DuckDB Iceberg extension
        """
        import warnings

        # Phase 1: Register intermediate parquets
        try:
            self._register_parquets()
        except Exception as e:
            warnings.warn(f"REPL: Failed to register parquets: {e}")

        # Phase 1b: Register consolidated entity parquets
        try:
            self._register_consolidated_entities()
        except Exception as e:
            warnings.warn(f"REPL: Failed to register consolidated entities: {e}")

        # Phase 2: Attach PostgreSQL connections
        try:
            self._register_postgresql_connections()
        except Exception as e:
            warnings.warn(f"REPL: Failed to attach PostgreSQL connections: {e}")

        # Phase 3: Attach Iceberg catalogs
        try:
            self._register_iceberg_catalogs()
        except Exception as e:
            warnings.warn(f"REPL: Failed to attach Iceberg catalogs: {e}")

        # Phase 3b: Attach the Atlas governed catalog (``seeknal repl`` only,
        # config-gated, best-effort)
        if self.attach_atlas_catalog:
            try:
                self._register_atlas_catalog()
            except Exception as e:
                warnings.warn(f"REPL: Failed to attach Atlas catalog: {e}")

        # Phase 1c: Register ask-ingested parquets
        try:
            self._register_ask_ingest()
        except Exception as e:
            warnings.warn(f"REPL: Failed to register ask-ingested tables: {e}")

        # Phase 4 (final): clean prefix-stripped aliases for queryable nodes. Runs
        # last so it sees every real relation and never shadows one.
        try:
            self._register_clean_aliases()
        except Exception as e:
            warnings.warn(f"REPL: Failed to register clean-name aliases: {e}")

    def _register_parquets(self) -> None:
        """Phase 1: Register intermediate parquets as DuckDB views.

        Scans both target/intermediate/ (primary, written by all executors)
        and target/cache/ (legacy) for parquet files.

        When env_name is set, scans the environment's intermediate/ first
        (changed nodes), then falls back to production intermediate/ and
        cache/ for unchanged nodes. Env outputs take priority.

        Files in target/intermediate/ use naming convention
        {kind}_{name}.parquet (e.g. transform_orders_cleaned.parquet).
        The kind prefix is kept to avoid collisions between nodes of
        different types with the same name (e.g. source_products vs
        transform_products).
        """
        registered_names: set[str] = set()

        # If in an environment, scan env intermediate first (changed nodes)
        if self.env_name:
            env_intermediate = (
                self.project_path / "target" / "environments"
                / self.env_name / "intermediate"
            )
            if env_intermediate.exists():
                self._scan_parquet_dir(env_intermediate, registered_names)

        # Primary: target/intermediate/ (all executor outputs go here)
        intermediate_dir = self.project_path / "target" / "intermediate"
        if intermediate_dir.exists():
            self._scan_parquet_dir(intermediate_dir, registered_names)

        # Legacy: target/cache/ (backward compat — files have no kind prefix)
        cache_dir = self.project_path / "target" / "cache"
        if cache_dir.exists():
            self._scan_parquet_dir(cache_dir, registered_names)

    def _scan_parquet_dir(
        self, directory: Path, registered_names: set
    ) -> None:
        """Register parquet files from a directory as DuckDB views.

        View names use the file stem directly (e.g. transform_orders_cleaned.parquet
        becomes view ``transform_orders_cleaned``). The kind prefix is kept so that
        nodes of different types with the same name don't collide.

        Clean prefix-stripped aliases (so the friendly node name the Ask agent is
        shown is directly queryable) are NOT created here — they are added by
        _register_clean_aliases() as a final, catalog-aware pass so an alias can
        never shadow a real relation registered by another phase.

        Args:
            directory: Directory to scan for .parquet files.
            registered_names: Already-registered view names (skipped, updated in place).
        """
        for parquet_file in directory.rglob("*.parquet"):
            view_name = parquet_file.stem
            if view_name in registered_names:
                continue
            safe_path = str(parquet_file.resolve()).replace("'", "''")
            try:
                self.conn.execute(
                    f"CREATE VIEW {quote_identifier(view_name)} AS "
                    f"SELECT * FROM read_parquet('{safe_path}')"
                )
                self._registered_parquets += 1
                registered_names.add(view_name)
            except Exception:
                pass  # Skip files that can't be read

    def _register_ask_ingest(self) -> None:
        """Phase 1c: Register ask-ingested parquets as DuckDB views.

        Scans target/ask_ingest/ for parquet files and registers each as
        'ingest_{stem}' view. Uses glob() (non-recursive) to deliberately
        exclude the _staging/ subdirectory from auto-registration.
        """
        if not self.project_path:
            return
        ingest_dir = self.project_path / "target" / "ask_ingest"
        if not ingest_dir.exists():
            return
        for parquet_file in ingest_dir.glob("*.parquet"):
            view_name = f"ingest_{parquet_file.stem}"
            safe_path = str(parquet_file.resolve()).replace("'", "''")
            try:
                self.conn.execute(
                    f"CREATE OR REPLACE VIEW {quote_identifier(view_name)} AS "
                    f"SELECT * FROM read_parquet('{safe_path}')"
                )
                self._registered_parquets += 1
            except Exception:
                pass

    def _register_clean_aliases(self) -> None:
        """Final pass: expose clean, prefix-stripped aliases for project nodes.

        Intermediate parquets register as ``{kind}_{name}`` views (e.g.
        ``transform_channel_profitability``), but the Ask manifest / list_tables
        surface the bare node name (``channel_profitability``). Register a bare
        alias for each prefixed node — but ONLY when that bare name is not already
        a real relation in the catalog, so an alias never shadows a source/cache
        view, a consolidated ``entity_`` view, an ``ingest_`` view, or any other
        registered relation. Runs after every other registration phase so the full
        catalog is visible. Collisions between two prefixed nodes sharing a base
        name resolve deterministically (sorted: ``source_`` < ``transform_``).
        """
        kind_prefixes = ("transform_", "source_", "model_")
        try:
            rows = self.conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            ).fetchall()
        except Exception:
            return
        existing = {row[0] for row in rows}
        for view_name in sorted(existing):
            for prefix in kind_prefixes:
                if view_name.startswith(prefix):
                    alias = view_name[len(prefix):]
                    if alias and alias not in existing:
                        try:
                            self.conn.execute(
                                f"CREATE VIEW {quote_identifier(alias)} AS SELECT * FROM {quote_identifier(view_name)}"
                            )
                            existing.add(alias)
                        except Exception:
                            pass  # best-effort; the prefixed name still works
                    break

    def _register_consolidated_entities(self) -> None:
        """Phase 1b: Register consolidated entity parquets as DuckDB views.

        Scans target/feature_store/{entity}/features.parquet and registers
        each as a view named 'entity_{name}' (e.g. 'entity_customer').
        """
        feature_store_dir = self.project_path / "target" / "feature_store"
        if not feature_store_dir or not feature_store_dir.exists():
            return

        for entity_dir in feature_store_dir.iterdir():
            if not entity_dir.is_dir():
                continue
            parquet_path = entity_dir / "features.parquet"
            if not parquet_path.exists():
                continue

            view_name = f"entity_{entity_dir.name}"
            safe_path = str(parquet_path.resolve()).replace("'", "''")
            try:
                self.conn.execute(
                    f"CREATE VIEW {quote_identifier(view_name)} AS "
                    f"SELECT * FROM read_parquet('{safe_path}')"
                )
                self._registered_parquets += 1
            except Exception:
                pass  # Skip files that can't be read

    def _register_postgresql_connections(self) -> None:
        """Phase 2: Attach PostgreSQL connections read-only via DuckDB ATTACH."""
        from seeknal.workflow.materialization.profile_loader import ProfileLoader
        from seeknal.connections.postgresql import (
            attach_postgres,
            build_attach_string,
            parse_postgresql_config,
            parse_postgresql_url,
        )

        profile_path = self.profile_path
        if profile_path is None and self.project_path is not None:
            local_profile = self.project_path / "profiles.yml"
            if local_profile.exists():
                profile_path = local_profile

        loader = ProfileLoader(profile_path=profile_path)
        profile_data = loader._load_profile_data()
        connections = profile_data.get("connections") or {}

        # If the project has an explicit Ask source registry, treat it as the
        # allow-list and namespace authority for connected read-only databases.
        # Credentials may still come from profiles.yml or an env var, but the
        # attached DuckDB catalog name is the registry namespace the agent sees.
        registry = None
        if self.project_path is not None:
            try:
                from seeknal.sources.config import load_source_registry

                registry = load_source_registry(self.project_path)
            except Exception:
                registry = None

        if registry is not None and getattr(registry, "explicit", False):
            for source in registry.sources.values():
                if (
                    source.source_kind != "connected"
                    or source.source_type != "database"
                    or source.connector not in ("postgresql", "postgres")
                    or not source.is_read_only
                ):
                    continue

                try:
                    pg_config = None
                    if source.dsn_env:
                        dsn = os.environ.get(source.dsn_env, "").strip()
                        if dsn:
                            pg_config = parse_postgresql_url(dsn)

                    if pg_config is None:
                        raw_config = (
                            connections.get(source.name)
                            or connections.get(source.namespace)
                        )
                        if not raw_config:
                            continue
                        pg_config = parse_postgresql_config(raw_config)

                    conn_str = build_attach_string(pg_config)
                    attach_postgres(
                        self.conn, conn_str, quote_identifier(source.namespace), read_only=True
                    )
                    self.attached.add(source.namespace)
                    self._registered_pg += 1
                except Exception as e:
                    _warn_not_connected(source.name, e)
            return

        for name, config in connections.items():
            conn_type = (config or {}).get("type", "")
            if conn_type not in ("postgresql", "postgres"):
                continue

            try:
                pg_config = parse_postgresql_config(config)
                pg_config.connect_timeout = min(pg_config.connect_timeout, 5)
                conn_str = build_attach_string(pg_config)
                attach_postgres(self.conn, conn_str, quote_identifier(name), read_only=True)
                self.attached.add(name)
                self._registered_pg += 1
            except Exception as e:
                _warn_not_connected(name, e)

    def _refuses_iceberg(self, uri: str) -> bool:
        """Whether this REPL may not attach the catalog at ``uri``; says so once each."""
        import warnings

        from seeknal.integrations.atlas_config import catalog_address, refusal_wording
        from seeknal.integrations.atlas_governance import local_read_refused

        if not self.own_iceberg_only or not local_read_refused(uri):
            return False
        host, port = catalog_address(uri, scheme_port=False)
        address = f"{host}:{port}" if port else host
        if address not in self._refused_iceberg:
            self._refused_iceberg.add(address)
            reason, way_out = refusal_wording()
            warnings.warn(
                f"REPL: the Iceberg catalog {address} may be an Atlas catalog, so it is not "
                f"attached {reason}. Read Atlas tables with `seeknal repl --atlas`. {way_out}"
            )
        return True

    def _register_iceberg_catalogs(self) -> None:
        """Phase 3: Attach Iceberg catalogs via DuckDB Iceberg extension."""
        import warnings

        from seeknal.utils.lakekeeper import TOKEN_WITHHELD, may_receive_token
        from seeknal.workflow.materialization.profile_loader import ProfileLoader

        # Only auto-attach Iceberg catalogs that the PROJECT explicitly declares.
        # Falling back to ~/.seeknal/profiles.yml would force every REPL session to
        # connect to whatever global infra the user set up previously, even if this
        # project has nothing to do with Iceberg.
        resolved_profile = self.profile_path
        if resolved_profile is None:
            local_profile = self.project_path / "profiles.yml"
            if not local_profile.exists():
                return  # no project-local Iceberg config → skip silently
            resolved_profile = local_profile

        loader = ProfileLoader(profile_path=resolved_profile)
        profile_data = loader._load_profile_data()
        mat_config = profile_data.get("materialization", {})
        catalog_data = mat_config.get("catalog", {})

        if not catalog_data or catalog_data.get("type", "rest") != "rest":
            return

        from seeknal.workflow.materialization.profile_loader import (
            interpolate_env_vars_in_dict,
        )

        resolved = interpolate_env_vars_in_dict(catalog_data)
        uri = resolved.get("uri", "")
        warehouse = resolved.get("warehouse", "")

        if not uri:
            return

        from seeknal.integrations.atlas_config import may_be_atlas_catalog

        if not self.atlas_rows and may_be_atlas_catalog(uri):
            self.not_attached.add("iceberg")
            warnings.warn(ATLAS_NOT_ATTACHED)
            return
        if self._refuses_iceberg(uri):
            return

        from seeknal.workflow.materialization.operations import DuckDBIcebergExtension

        DuckDBIcebergExtension.load_extension(self.conn)
        DuckDBIcebergExtension.configure_s3(self.conn)

        # Get OAuth2 token if configured
        bearer_token = None
        if may_receive_token(uri):
            try:
                bearer_token = DuckDBIcebergExtension.get_oauth2_token()
            except Exception:
                pass  # No OAuth2 configured, try without
        else:
            warnings.warn(TOKEN_WITHHELD)

        DuckDBIcebergExtension.attach_rest_catalog(
            con=self.conn,
            catalog_name="iceberg",
            uri=uri,
            warehouse_path=warehouse,
            bearer_token=bearer_token,
        )
        self.attached.add("iceberg")
        self._registered_iceberg += 1

    def _register_atlas_catalog(self) -> None:
        """Phase 3b: Surface the Atlas governed catalog when Atlas is connected.

        When ``ATLAS_API_URL`` is set, count the governed datasets Atlas exposes and —
        if the Lakekeeper catalog env (``LAKEKEEPER_URI``, alias ``LAKEKEEPER_URL``) is
        configured — ATTACH the warehouse so the datasets are queryable in the REPL as
        ``atlas.<namespace>.<table>`` (mirrors the iceberg-source read path). REPL
        queries do not pass the governance gate: the warehouse decides what the
        configured credentials may read. Best-effort: any failure leaves the rest of
        the REPL catalog intact.
        """
        import os
        import warnings

        from seeknal.integrations.atlas_catalog import create_catalog_client_from_env
        from seeknal.utils.lakekeeper import lakekeeper_uri_from_env

        client = create_catalog_client_from_env()
        if client is None:
            return  # Atlas not configured → nothing to surface

        uri = lakekeeper_uri_from_env()
        warehouse = os.getenv("LAKEKEEPER_WAREHOUSE", "").strip()
        if uri and not self.atlas_rows:
            self.not_attached.add("atlas")
            warnings.warn(ATLAS_NOT_ATTACHED)
        elif uri and "atlas" not in self.attached and not self._refuses_iceberg(uri):
            try:
                from seeknal.workflow.materialization.operations import (
                    DuckDBIcebergExtension,
                )

                DuckDBIcebergExtension.load_extension(self.conn)
                DuckDBIcebergExtension.configure_s3(self.conn)
                bearer_token = None
                try:
                    bearer_token = DuckDBIcebergExtension.get_oauth2_token()
                except Exception:
                    pass  # no OAuth2 configured → try without
                catalog_uri = uri.rstrip("/")
                if "/catalog" not in catalog_uri:
                    catalog_uri = f"{catalog_uri}/catalog"
                DuckDBIcebergExtension.attach_rest_catalog(
                    con=self.conn,
                    catalog_name="atlas",
                    uri=catalog_uri,
                    warehouse_path=warehouse,
                    bearer_token=bearer_token,
                )
                self.attached.add("atlas")
            except Exception as e:
                warnings.warn(f"REPL: Atlas catalog attach skipped: {e}")

        # Record how many governed datasets Atlas exposes (visibility), regardless of
        # whether the warehouse could be attached.
        try:
            self._registered_atlas = len(client.list_datasets(limit=200))
        except Exception as e:
            warnings.warn(f"REPL: Atlas dataset listing failed: {e}")

    def execute_oneshot(
        self, sql: str, limit: Optional[int] = None
    ) -> tuple[list[str], list[tuple]]:
        """Execute a single SQL query and return structured results.

        Used by --exec mode for non-interactive one-shot execution.

        Args:
            sql: SQL query string, or "-" to read from stdin.
            limit: Optional row limit to apply.

        Returns:
            Tuple of (column_names, rows).

        Raises:
            ValueError: On validation failure, empty input, or multi-statement SQL.
        """
        import sys

        # Read from stdin if sql is "-"
        if sql == "-":
            if sys.stdin.isatty():
                print(
                    "Reading SQL from stdin (end with Ctrl+D)...",
                    file=sys.stderr,
                )
            sql = sys.stdin.read().strip()
            if not sql:
                raise ValueError("No SQL provided on stdin")

        # Reject multi-statement queries
        stripped = sql.strip().rstrip(";")
        if ";" in stripped:
            raise ValueError(
                "Only single SQL statements are supported with --exec. "
                "Found multiple statements separated by ';'."
            )

        # Validate SQL (same read-only allowlist as interactive REPL)
        is_valid, error_msg = validate_sql(sql)
        if not is_valid:
            raise ValueError(f"Query rejected: {error_msg}")

        # Apply --limit by wrapping query
        if limit is not None:
            sql = f"SELECT * FROM ({sql}) AS _q LIMIT {int(limit)}"

        result = self.conn.execute(sql)
        if not result.description:
            return [], []

        columns = [desc[0] for desc in result.description]
        rows = result.fetchall()
        return columns, rows

    def _save_history(self) -> None:
        """Save readline history."""
        try:
            readline.write_history_file(str(self._history_path))
        except Exception:
            pass

    def _build_banner_lines(self) -> list[str]:
        """Build the banner content lines (shared by Rich and plain renderers)."""
        lines = [
            "Commands: .connect <url>, .tables, .schema <table>, .quit",
            "Example: .connect postgres://user:pass@host/db",
            "         .connect starrocks://user:pass@host:9030/db",
        ]
        if self.atlas_switch:
            lines.append("Local data. Type .atlas to query Atlas.")
        if self.project_path:
            header = f"Project: {self.project_path.name}"
            if self.env_name:
                header += f" [env: {self.env_name}]"
            meta_parts = []
            if self._node_count:
                meta_parts.append(f"{self._node_count} nodes")
            if self._last_run:
                last_run_display = self._last_run[:16].replace("T", " ")
                meta_parts.append(f"last run: {last_run_display}")
            if meta_parts:
                header += f" ({', '.join(meta_parts)})"
            lines.append("")
            lines.append(header)

            reg_parts = []
            if self._registered_parquets:
                reg_parts.append(f"  Intermediate outputs: {self._registered_parquets} tables registered")
            if self._registered_pg:
                reg_parts.append(f"  PostgreSQL: {self._registered_pg} connection(s) attached (read-only)")
            if self._registered_iceberg:
                reg_parts.append(f"  Iceberg: {self._registered_iceberg} catalog(s) attached")
            if reg_parts:
                lines.extend(reg_parts)
            elif not self._node_count:
                lines.append("  (no data registered)")
        return lines

    def _print_plain_banner(self) -> None:
        """Print the REPL banner using plain print()."""
        print("Seeknal SQL REPL (DuckDB + StarRocks)")
        for line in self._build_banner_lines():
            print(line)
        print()

    def run(self) -> bool:
        """Main REPL loop. True means the user asked for Atlas mode."""
        try:
            from seeknal.ui.console import get_console
            from seeknal.ui.panels import info_panel
            from rich.text import Text

            console = get_console()
            if console.is_terminal:
                banner_lines = self._build_banner_lines()
                content = Text()
                for i, line in enumerate(banner_lines):
                    if i > 0:
                        content.append("\n")
                    content.append(line)
                panel = info_panel(
                    content,
                    title="Seeknal SQL REPL",
                )
                # Override title style to use brand.primary
                panel.title = Text("Seeknal SQL REPL", style="brand.primary")
                console.print(panel)
            else:
                self._print_plain_banner()
        except Exception:
            self._print_plain_banner()

        to_atlas = False
        try:
            while True:
                try:
                    if self._active_starrocks:
                        prompt = f"seeknal[{self._active_starrocks}]> "
                    elif self.env_name:
                        prompt = f"seeknal[{self.env_name}]> "
                    elif self.atlas_switch:
                        prompt = "seeknal[local]> "
                    else:
                        prompt = "seeknal> "
                    line = input(prompt).strip()
                    if not line:
                        continue

                    if line == ".quit" or line == ".exit":
                        break
                    elif line == ".atlas":
                        if self.atlas_switch:
                            to_atlas = True
                            break
                        from seeknal.cli.atlas_repl import atlas_unavailable_reason

                        print(atlas_unavailable_reason())
                    elif line == ".help":
                        self._show_help()
                    elif line == ".sources":
                        self._show_sources()
                    elif line.startswith(".connect "):
                        self._connect(line[9:].strip())
                    elif line == ".tables":
                        self._show_tables()
                    elif line.startswith(".schema "):
                        self._show_schema(line[8:].strip())
                    elif line == ".duckdb":
                        self._active_starrocks = None
                        print("Switched to DuckDB mode.")
                    elif line.startswith("."):
                        print(f"Unknown command: {line.split()[0]}. Type .help")
                    else:
                        self._execute(line)

                except KeyboardInterrupt:
                    print()  # Newline after ^C
                    continue

        except EOFError:
            pass
        finally:
            self._save_history()
            if not to_atlas:
                print("Goodbye!")
        return to_atlas

    def _show_help(self) -> None:
        """Show available commands."""
        print(
            """
Commands:
  .sources          List saved data sources
  .connect <name>   Connect to a saved source by name
  .connect <url>    Connect to a database URL directly
  .tables           List tables in connected databases
  .schema <table>   Show table schema
  .duckdb           Switch back to DuckDB query mode
  .atlas            Query Atlas as yourself (when Atlas is set up)
  .quit             Exit the REPL

Query Security:
  REPL is READ-ONLY for data exploration.
  Allowed: SELECT, WITH, EXPLAIN, DESCRIBE, SHOW, PRAGMA
  Blocked: DROP, DELETE, UPDATE, INSERT, CREATE, ALTER, etc.

Connection examples:
  .connect mydb                                    (saved source)
  .connect postgres://user:pass@localhost/mydb    (direct URL)
  .connect starrocks://user:pass@host:9030/db     (StarRocks)
  .connect $DATABASE_URL                          (env variable)
  .connect /path/to/data.parquet                  (file)

Manage sources:
  seeknal source add <name> --url <connection_url>
  seeknal source list
  seeknal source remove <name>
"""
        )

    def _show_sources(self) -> None:
        """List saved data sources."""
        try:
            from seeknal.request import ReplSourceRequest

            sources = ReplSourceRequest.select_all()

            if not sources:
                print("No saved sources. Add with: seeknal source add <name> --url <url>")
                return

            print(f"{'NAME':<20} {'TYPE':<12} {'URL'}")
            print("-" * 60)
            for s in sources:
                print(f"{s.name:<20} {s.source_type:<12} {s.masked_url}")
        except Exception as e:
            print(f"Error listing sources: {sanitize_error_message(str(e))}")

    def _resolve_source(self, name_or_url: str) -> str:
        """Resolve a source name or URL to a connection URL.

        If name_or_url looks like a saved source name (no :// or file extension),
        look it up and decrypt credentials. Otherwise return as-is.
        """
        # Check if it's a URL or file path
        if "://" in name_or_url or name_or_url.endswith((".parquet", ".csv")):
            return os.path.expandvars(name_or_url)

        # Try to load as saved source
        try:
            from seeknal.request import ReplSourceRequest
            from seeknal.utils.encryption import decrypt_value

            source = ReplSourceRequest.select_by_name(name_or_url)
            if source:
                return self._reconstruct_url(source)
        except Exception:
            pass

        # Not found - maybe it's an env var or typo
        return os.path.expandvars(name_or_url)

    def _reconstruct_url(self, source) -> str:
        """Reconstruct full URL from source record with decrypted password."""
        from seeknal.utils.encryption import decrypt_value

        if source.source_type in ("parquet", "csv"):
            return source.masked_url

        password = ""
        if source.encrypted_credentials:
            password = decrypt_value(source.encrypted_credentials)

        # Rebuild URL
        scheme_map = {"postgres": "postgresql", "mysql": "mysql", "sqlite": "sqlite"}
        scheme = scheme_map.get(source.source_type, source.source_type)

        if source.source_type == "sqlite":
            return f"sqlite:///{source.database}"

        netloc = ""
        if source.username:
            netloc = source.username
            if password:
                netloc += f":{password}"
            netloc += "@"
        if source.host:
            netloc += source.host
            if source.port:
                netloc += f":{source.port}"

        path = f"/{source.database}" if source.database else ""

        return f"{scheme}://{netloc}{path}"

    def _connect(self, name_or_url: str) -> None:
        """Connect to a data source by name or URL."""
        # Resolve saved source name to URL
        url = self._resolve_source(name_or_url)

        # Generate alias - use source name if available, else db0, db1...
        if "://" not in name_or_url and not name_or_url.endswith((".parquet", ".csv")):
            alias = name_or_url  # Use source name as alias
        else:
            alias = f"db{len(self.attached)}"

        try:
            if url.startswith(("postgres://", "postgresql://")):
                self._attach_postgres(alias, url)
            elif url.startswith("mysql://"):
                self._attach_mysql(alias, url)
            elif url.startswith("sqlite://"):
                self._attach_sqlite(alias, url)
            elif url.startswith("starrocks://"):
                self._attach_starrocks(alias, url)
                return  # StarRocks has its own success message
            elif url.endswith(".parquet"):
                self._attach_parquet(alias, url)
            elif url.endswith(".csv"):
                self._attach_csv(alias, url)
            else:
                print(f"Unknown source or URL format: {name_or_url}")
                print("Use a saved source name, URL (postgres://...), or file path")
                return

            self.attached.add(alias)
            print(f"Connected as '{alias}'. Query with: SELECT * FROM {alias}.<table>")

        except Exception as e:
            # Sanitize to avoid credential leakage
            print(f"Connection failed: {sanitize_error_message(str(e))}")

    def _attach_postgres(self, alias: str, url: str) -> None:
        """Attach PostgreSQL database."""
        from urllib.parse import urlparse

        from seeknal.connections.postgresql import attach_postgres, libpq_quote

        parsed = urlparse(url)

        conn_str = (
            f"host={libpq_quote(parsed.hostname or 'localhost')} "
            f"port={parsed.port or 5432} "
            f"dbname={libpq_quote(parsed.path.lstrip('/'))} "
            f"user={libpq_quote(parsed.username or '')} "
            f"password={libpq_quote(parsed.password or '')}"
        )
        attach_postgres(self.conn, conn_str, alias)

    def _attach_mysql(self, alias: str, url: str) -> None:
        """Attach MySQL database."""
        from urllib.parse import urlparse

        parsed = urlparse(url)

        conn_str = (
            f"host={parsed.hostname or 'localhost'} "
            f"port={parsed.port or 3306} "
            f"database={parsed.path.lstrip('/')} "
            f"user={parsed.username or ''} "
            f"password={parsed.password or ''}"
        )
        self.conn.execute(f"ATTACH '{conn_str}' AS {alias} (TYPE mysql)")

    def _attach_sqlite(self, alias: str, url: str) -> None:
        """Attach SQLite database."""
        # sqlite:///path/to/file.db -> /path/to/file.db
        path = url.replace("sqlite://", "")
        if path and not path.startswith(":memory:"):
            # Resolve symlinks FIRST to prevent symlink-based attacks
            resolved_path = Path(path).resolve(strict=True)

            # Check the RESOLVED path for security (not the original path)
            if is_insecure_path(str(resolved_path)):
                raise RuntimeError(f"Insecure path: {resolved_path}")

            # Use resolved path
            path = str(resolved_path)

        self.conn.execute(f"ATTACH '{path}' AS {alias} (TYPE sqlite)")

    def _attach_parquet(self, alias: str, path: str) -> None:
        """Attach parquet file as a view."""
        # Resolve symlinks FIRST to prevent symlink-based attacks
        resolved_path = Path(path).resolve(strict=True)

        # Check the RESOLVED path for security (not the original path)
        if is_insecure_path(str(resolved_path)):
            raise RuntimeError(f"Insecure path: {resolved_path}")

        # Verify it's actually a parquet file
        if resolved_path.suffix.lower() != '.parquet':
            raise RuntimeError(f"Invalid file type: {resolved_path.suffix}. Expected .parquet")

        # Escape single quotes in path
        safe_path = str(resolved_path).replace("'", "''")
        self.conn.execute(f"CREATE SCHEMA IF NOT EXISTS {alias}")
        self.conn.execute(
            f"CREATE VIEW {alias}.data AS SELECT * FROM read_parquet('{safe_path}')"
        )

    def _attach_csv(self, alias: str, path: str) -> None:
        """Attach CSV file as a view."""
        # Resolve symlinks FIRST to prevent symlink-based attacks
        resolved_path = Path(path).resolve(strict=True)

        # Check the RESOLVED path for security (not the original path)
        if is_insecure_path(str(resolved_path)):
            raise RuntimeError(f"Insecure path: {resolved_path}")

        # Verify it's actually a CSV file
        if resolved_path.suffix.lower() != '.csv':
            raise RuntimeError(f"Invalid file type: {resolved_path.suffix}. Expected .csv")

        # Escape single quotes in path
        safe_path = str(resolved_path).replace("'", "''")
        self.conn.execute(f"CREATE SCHEMA IF NOT EXISTS {alias}")
        self.conn.execute(
            f"CREATE VIEW {alias}.data AS SELECT * FROM read_csv_auto('{safe_path}')"
        )

    def _attach_starrocks(self, alias: str, url: str) -> None:
        """Connect to StarRocks via pymysql."""
        try:
            from seeknal.connections.starrocks import create_starrocks_connection_from_url
        except ImportError:
            print("pymysql is required for StarRocks. Install with: pip install pymysql")
            return

        try:
            conn = create_starrocks_connection_from_url(url)
            self._starrocks_connections[alias] = conn
            self._active_starrocks = alias
            self.attached.add(alias)

            # Get version for confirmation
            cursor = conn.cursor()
            cursor.execute("SELECT VERSION()")
            version = cursor.fetchone()[0]
            cursor.close()
            print(f"Connected to StarRocks ({version}) as '{alias}'.")
            print("Queries will route to StarRocks. Use .duckdb to switch back.")
        except Exception as e:
            print(f"StarRocks connection failed: {sanitize_error_message(str(e))}")

    def _show_tables(self) -> None:
        """List tables in all attached databases and auto-registered views."""
        has_content = False

        # Show auto-registered parquet views (in default catalog)
        if getattr(self, "_registered_parquets", 0) > 0:
            try:
                result = self.conn.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_catalog = 'memory' AND table_schema = 'main' "
                    "AND table_type = 'VIEW' ORDER BY table_name"
                ).fetchall()
                if result:
                    has_content = True
                    for (view_name,) in result:
                        print(f"  {view_name}")
            except Exception:
                pass

        if not self.attached and not has_content:
            print("No databases connected. Use .connect <url> first.")
            return

        for alias in sorted(self.attached):
            # StarRocks connections
            if alias in self._starrocks_connections:
                try:
                    sr_conn = self._starrocks_connections[alias]
                    cursor = sr_conn.cursor()
                    cursor.execute("SHOW TABLES")
                    for row in cursor.fetchall():
                        print(f"{alias}.{row[0]}")
                    cursor.close()
                except Exception as e:
                    print(f"Error listing StarRocks tables for {alias}: {sanitize_error_message(str(e))}")
                continue

            # DuckDB-attached databases
            try:
                result = self.conn.execute(
                    f"SELECT table_schema, table_name FROM information_schema.tables "
                    f"WHERE table_catalog = '{alias}'"
                ).fetchall()
                for schema, table in result:
                    print(f"{alias}.{schema}.{table}")
            except Exception:
                # For file-based sources
                try:
                    result = self.conn.execute(f"SHOW TABLES FROM {alias}").fetchall()
                    for row in result:
                        print(f"{alias}.{row[0]}")
                except Exception:
                    pass

    def _show_schema(self, table: str) -> None:
        """Show schema for a table."""
        if not table:
            print("Usage: .schema <table_name>")
            return

        # Check if table belongs to a StarRocks alias
        parts = table.split(".", 1)
        if len(parts) == 2 and parts[0] in self._starrocks_connections:
            alias, tbl = parts
            try:
                sr_conn = self._starrocks_connections[alias]
                cursor = sr_conn.cursor()
                cursor.execute(f"DESCRIBE {tbl}")
                result = cursor.fetchall()
                cursor.close()
                print(
                    tabulate(
                        result, headers=["Field", "Type", "Null", "Key", "Default", "Extra"]
                    )
                )
            except Exception as e:
                print(f"Error: {sanitize_error_message(str(e))}")
            return

        # If active StarRocks and no alias prefix, try StarRocks first
        if self._active_starrocks and self._active_starrocks in self._starrocks_connections:
            try:
                sr_conn = self._starrocks_connections[self._active_starrocks]
                cursor = sr_conn.cursor()
                cursor.execute(f"DESCRIBE {table}")
                result = cursor.fetchall()
                cursor.close()
                print(
                    tabulate(
                        result, headers=["Field", "Type", "Null", "Key", "Default", "Extra"]
                    )
                )
                return
            except Exception:
                pass  # Fall through to DuckDB

        try:
            result = self.conn.execute(f"DESCRIBE {table}").fetchall()
            print(
                tabulate(
                    result, headers=["Column", "Type", "Null", "Key", "Default", "Extra"]
                )
            )
        except Exception as e:
            print(f"Error: {sanitize_error_message(str(e))}")

    def _execute(self, sql: str) -> None:
        """Execute SQL query and display results."""
        # Security validation: prevent SQL injection and dangerous operations
        is_valid, error_msg = validate_sql(sql)
        if not is_valid:
            print(f"Query rejected: {error_msg}")
            return

        # Route to StarRocks if active
        if self._active_starrocks and self._active_starrocks in self._starrocks_connections:
            self._execute_starrocks(sql)
            return

        try:
            result = self.conn.execute(sql)

            if not result.description:
                print("Query executed successfully.")
                return

            columns = [desc[0] for desc in result.description]
            rows = result.fetchall()

            # Limit display
            MAX_ROWS = 100
            display_rows = rows[:MAX_ROWS]

            print(tabulate(display_rows, headers=columns, tablefmt="simple"))

            if len(rows) > MAX_ROWS:
                print(
                    f"\n({MAX_ROWS} of {len(rows)} rows displayed. Use LIMIT for more control.)"
                )
            else:
                print(f"\n({len(rows)} rows)")

        except Exception as e:
            print(f"Error: {sanitize_error_message(str(e))}")

    def _execute_starrocks(self, sql: str) -> None:
        """Execute SQL on the active StarRocks connection."""
        sr_conn = self._starrocks_connections[self._active_starrocks]
        try:
            cursor = sr_conn.cursor()
            cursor.execute(sql)

            if not cursor.description:
                print("Query executed successfully.")
                cursor.close()
                return

            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()
            cursor.close()

            MAX_ROWS = 100
            display_rows = rows[:MAX_ROWS]

            print(tabulate(display_rows, headers=columns, tablefmt="simple"))

            if len(rows) > MAX_ROWS:
                print(
                    f"\n({MAX_ROWS} of {len(rows)} rows displayed. Use LIMIT for more control.)"
                )
            else:
                print(f"\n({len(rows)} rows)")

        except Exception as e:
            print(f"StarRocks error: {sanitize_error_message(str(e))}")


def run_repl(
    project_path: Optional[Path] = None,
    profile_path: Optional[Path] = None,
    env_name: Optional[str] = None,
    mode: str = "auto",
) -> None:
    """Entry point for the interactive REPL.

    ``mode`` is ``"atlas"``, ``"local"`` or ``"auto"``. Auto opens Atlas mode when
    the user has set up Atlas, is at a terminal and did not ask for local data
    with ``--env`` or ``--profile``.
    """
    from seeknal.cli.atlas_repl import (
        AtlasShell,
        atlas_unavailable_reason,
        project_only_notice,
    )
    from seeknal.integrations.atlas_query import (
        ADDRESS_WITH_LOGIN,
        AtlasQueryClient,
        atlas_query_url,
        unencrypted_warning,
    )

    reason = atlas_unavailable_reason()
    available = not reason
    if mode == "atlas" and not available:
        raise ValueError(reason)
    if mode == "auto":
        wants_local = bool(env_name or profile_path) or not sys.stdin.isatty()
        mode = "atlas" if available and not wants_local else "local"
        if reason == ADDRESS_WITH_LOGIN and not wants_local:
            print(reason, file=sys.stderr)

    notice = project_only_notice()
    if notice:
        print(notice, file=sys.stderr)

    local: Optional[REPL] = None
    warning = unencrypted_warning(atlas_query_url())
    while True:
        if mode == "atlas":
            if warning:
                print(warning, file=sys.stderr)
                warning = ""
            if not AtlasShell(AtlasQueryClient(atlas_query_url())).run():
                print("Goodbye!")
                return
            mode = "local"
        else:
            if local is None:
                local = REPL(
                    project_path=project_path,
                    profile_path=profile_path,
                    env_name=env_name,
                    attach_atlas_catalog=False,
                    own_iceberg_only=True,
                )
                local.atlas_switch = available
            else:
                local._setup_history()
            if local.run() is not True:
                return
            readline.clear_history()
            mode = "atlas"
