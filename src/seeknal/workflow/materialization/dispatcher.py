"""Multi-target materialization dispatcher.

Routes materialization targets to the correct backend (Iceberg or PostgreSQL)
based on the ``type:`` field in each target config. Supports best-effort
execution where individual target failures do not block other targets.

Usage::

    dispatcher = MaterializationDispatcher()
    result = dispatcher.dispatch(
        con=duckdb_con,
        view_name="my_view",
        targets=[
            {"type": "postgresql", "connection": "pg1", "table": "public.orders", "mode": "full"},
            {"type": "iceberg", "table": "warehouse.ns.orders", "mode": "append"},
        ],
        node_id="transform.orders",
    )
    assert result.all_succeeded
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import asdict, dataclass, field, replace
from typing import Any, Dict, List, Optional

from seeknal.utils.lakekeeper import lakekeeper_uri_from_env
from seeknal.workflow.materialization.config import (
    CatalogConfig,
    ConfigurationError,
    CredentialError,
)
from seeknal.workflow.materialization.operations import WriteResult  # ty: ignore[unresolved-import]

logger = logging.getLogger(__name__)

_URI_CREDENTIALS_RE = re.compile(
    r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s'\"]+)@"
)
_KV_CREDENTIALS_RE = re.compile(
    r"(?i)\b(\w*(?:password|passwd|pwd|secret|token|api_key|apikey|"
    r"access_key|secret_key))(\s*[=:]\s*)"
    r"('(?:[^']|'')*'|\"[^\"]*\"|[^\s&'\",;)]+)"
)
_SQL_QUOTED_SECRET_RE = re.compile(
    r"(?i)\b(TOKEN|SECRET)(\s+)('[^']*'|\"[^\"]*\")"
)
_BEARER_TOKEN_RE = re.compile(
    r"(?i)\b(Bearer\s+)([A-Za-z0-9._~+/=-]+)"
)


def scrub_secrets(text: Any) -> str:
    """Scrub DSN userinfo, password=... key-values, and URI/token credentials from text."""
    s = text if isinstance(text, str) else str(text)
    s = _URI_CREDENTIALS_RE.sub(r"\1***@", s)
    s = _KV_CREDENTIALS_RE.sub(r"\1\2***", s)
    s = _SQL_QUOTED_SECRET_RE.sub(r"\1\2'***'", s)
    s = _BEARER_TOKEN_RE.sub(r"\1***", s)
    return s


def target_is_required(target: Dict[str, Any]) -> bool:
    """Return True if a failure on *target* must mark the node FAILED."""
    if target.get("enabled") is False:
        return False
    target_type = target.get("type", "iceberg")
    if target_type == "postgresql":
        return target.get("required", True) is not False
    return target_type == "iceberg"


_ADDRESS_VARIABLES = "LAKEKEEPER_URI or LAKEKEEPER_URL"
_CATALOG_ADDRESS = (
    f"the catalog address ({_ADDRESS_VARIABLES}, 'catalog_uri' of the target, or "
    "materialization.catalog.uri or source_defaults.iceberg.catalog_uri in profiles.yml)"
)
_WAREHOUSE = (
    "the warehouse (LAKEKEEPER_WAREHOUSE, 'warehouse' of the target, or "
    "materialization.catalog.warehouse or source_defaults.iceberg.warehouse in profiles.yml)"
)
_SIGN_IN_VARIABLES = ("KEYCLOAK_TOKEN_URL", "KEYCLOAK_CLIENT_ID", "KEYCLOAK_CLIENT_SECRET")
_REFERENCE_RE = re.compile(r"\$\{(\w+)\}|\$([A-Za-z_]\w*)")


def _missing_iceberg_settings(uri: Any, warehouse: Any, bearer_token: Any) -> List[str]:
    """Describe the empty settings. No sign-in setting at all means no sign-in."""
    missing: List[str] = []
    if not str(uri or "").strip():
        missing.append(_CATALOG_ADDRESS)
    if not str(warehouse or "").strip():
        missing.append(_WAREHOUSE)
    if not bearer_token and any(os.environ.get(name) for name in _SIGN_IN_VARIABLES):
        missing.extend(
            name for name in _SIGN_IN_VARIABLES if not os.environ.get(name, "").strip()
        )
    return missing


def _settings_error(missing: List[str]) -> ConfigurationError:
    return ConfigurationError(f"Iceberg materialization needs these settings: {'; '.join(missing)}")


def _profile_error(loader: Any, target: Dict[str, Any], cause: Exception) -> ConfigurationError:
    """Turn a profile that refers to unset variables into an error naming all of them."""

    def section(*keys: str) -> Dict[str, Any]:
        data = loader._profile_data
        for key in keys:
            data = data.get(key) if isinstance(data, dict) else None
        return data if isinstance(data, dict) else {}

    catalog = section("materialization", "catalog")
    defaults = section("source_defaults", "iceberg")
    no_address = isinstance(cause, CredentialError)
    profile_uri, token = catalog.get("uri"), catalog.get("bearer_token")
    # A token may contain a "$", so it is a reference only as a whole.
    reference = token if _REFERENCE_RE.fullmatch(str(token)) else None
    if "${" in str(profile_uri or ""):
        # This address is read from the two variables, with its token.
        profile_uri = _ADDRESS_VARIABLES
        token, reference = os.environ.get("LAKEKEEPER_TOKEN"), None
    uri = target.get("catalog_uri") or profile_uri
    warehouse = target.get("warehouse") or catalog.get("warehouse")
    read = [target.get("catalog_uri"), profile_uri, warehouse, catalog.get("warehouse"), reference]
    if not uri or not warehouse:
        read.extend(defaults.values())
    names = [a or b for text in read for a, b in _REFERENCE_RE.findall(str(text or ""))]
    unset = [name for name in dict.fromkeys(names) if not os.environ.get(name)]
    if not unset and not no_address:
        return ConfigurationError(f"Iceberg settings cannot be read: {cause}")
    uri = uri or defaults.get("catalog_uri") or lakekeeper_uri_from_env()
    warehouse = (
        warehouse or defaults.get("warehouse") or os.environ.get("LAKEKEEPER_WAREHOUSE")
    )
    missing = _missing_iceberg_settings(uri, warehouse, token)
    if no_address:
        missing.insert(0, _ADDRESS_VARIABLES)
    return _settings_error(list(dict.fromkeys([*missing, *unset])))


def load_iceberg_profile(loader: Any, target: Dict[str, Any]) -> Any:
    """Load the materialization profile; an error names the settings to add."""
    try:
        return loader.load_profile(check_catalog=False)
    except Exception as exc:
        raise _profile_error(loader, target, exc) from exc


def resolve_iceberg_catalog(
    loader: Any, profile_config: Any, target: Dict[str, Any], *, required: bool = True
) -> tuple[CatalogConfig, str, str]:
    """Return the profile's catalog and the address and warehouse to use for *target*.

    Address and warehouse are looked up in this order:
    1. the target itself (per-materialization YAML)
    2. materialization.catalog in profiles.yml
    3. source_defaults.iceberg in profiles.yml
    4. environment variables (LAKEKEEPER_URI or LAKEKEEPER_URL, LAKEKEEPER_WAREHOUSE)

    The first three may refer to an environment variable.

    Raises:
        ConfigurationError: naming each missing address, warehouse or sign-in setting,
            unless *required* is False. With ``enabled: true`` in the profile, also when
            a resolved setting is invalid.
    """
    try:
        catalog = profile_config.catalog.interpolate_env_vars()
        own = CatalogConfig(
            uri=target.get("catalog_uri") or "", warehouse=target.get("warehouse") or ""
        ).interpolate_env_vars()
        uri = own.uri or catalog.uri
        warehouse = own.warehouse or catalog.warehouse
        if not uri or not warehouse:
            defaults = loader.load_source_defaults("iceberg")
            uri = uri or defaults.get("catalog_uri", "")
            warehouse = warehouse or defaults.get("warehouse", "")
    except Exception as exc:
        if not required:
            return profile_config.catalog, "", ""
        raise _profile_error(loader, target, exc) from exc

    uri = str(uri or lakekeeper_uri_from_env())
    warehouse = str(warehouse or os.environ.get("LAKEKEEPER_WAREHOUSE", ""))
    # What is still a reference here is not an address or a name.
    usable = ["" if "${" in value else value for value in (uri, warehouse)]
    missing = _missing_iceberg_settings(*usable, catalog.bearer_token)
    if missing and required:
        raise _settings_error(missing)
    if required and profile_config.enabled:
        replace(catalog, uri=uri, warehouse=warehouse).validate()
    return catalog, uri, warehouse


def iceberg_commit_requires_reconciliation(metadata: Dict[str, Any]) -> bool:
    """A conflicting or uncertain publication must not enter generic retries."""
    pending: List[Any] = [metadata]
    while pending:
        item = pending.pop()
        if isinstance(item, dict):
            if item.get("failure_category") in {"conflict", "commit_unknown"}:
                return True
            pending.extend(
                item[key] for key in ("materialization", "results", "write_result")
                if key in item
            )
        elif isinstance(item, list):
            pending.extend(item)
    return False


def why_not_retry(metadata: Dict[str, Any]) -> Optional[str]:
    """Say why running a failed step again could write rows twice, or return None."""
    if iceberg_commit_requires_reconciliation(metadata):
        return "Iceberg commit requires reconciliation; automatic retries suppressed"
    materialization = metadata.get("materialization")
    results = materialization.get("results") if isinstance(materialization, dict) else None
    if any(isinstance(item, dict) and item.get("appended") for item in results or []):
        return (
            "Another target of this step already has its rows appended; "
            "automatic retries suppressed"
        )
    return None


@dataclass
class DispatchResult:
    """Result of dispatching materialization to all targets.

    Attributes:
        total: Number of targets attempted.
        succeeded: Number of targets that succeeded.
        failed: Number of targets that failed.
        results: Per-target result dicts with keys ``target``, ``type``,
            ``success``, and either ``write_result`` or ``error``.
    """

    total: int = 0
    succeeded: int = 0
    failed: int = 0
    results: List[Dict[str, Any]] = field(default_factory=list)
    required_failed: bool = False

    @property
    def all_succeeded(self) -> bool:
        """Return True when every target succeeded (and at least one was attempted)."""
        return self.failed == 0 and self.total > 0

    @property
    def serializable_results(self) -> List[Dict[str, Any]]:
        """Keep typed write results internally and JSON values at runner boundaries."""
        return [
            {**item, "write_result": asdict(item["write_result"])}
            if "write_result" in item else dict(item)
            for item in self.results
        ]


class MaterializationDispatcher:
    """Route materialization targets to the correct backend.

    Args:
        profile_loader: Optional ``ProfileLoader`` instance used to resolve
            connection profiles and Iceberg catalog config.  When *None*, a
            default ``ProfileLoader`` is created lazily on first use.
    """

    def __init__(self, profile_loader: Any = None) -> None:
        self._profile_loader = profile_loader

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def dispatch(
        self,
        con: Any,
        view_name: str,
        targets: List[Dict[str, Any]],
        node_id: str = "",
        env_name: Optional[str] = None,
    ) -> DispatchResult:
        """Materialize to all *targets*. Best-effort: continues on failure.

        Args:
            con: DuckDB connection.
            view_name: Name of the DuckDB view/table containing data.
            targets: List of materialization target configs.  Each dict must
                contain at least a ``type`` key (``"iceberg"`` or
                ``"postgresql"``).  If omitted, defaults to ``"iceberg"``.
            node_id: Node identifier used in log messages.
            env_name: Optional environment name for namespace prefixing.
                When set, PostgreSQL schemas and Iceberg namespaces are
                prefixed with ``{env_name}_`` to isolate environments.

        Returns:
            ``DispatchResult`` with per-target outcomes.
        """
        result = DispatchResult(total=len(targets))

        for i, target in enumerate(targets):
            target = dict(target)
            if target.get("enabled") is False:
                result.total -= 1
                continue
            # Apply env-based namespace prefix if running in an environment
            if env_name:
                target = self._prefix_target(target, env_name)

            target_type = target.get("type", "iceberg")
            target_label = (
                f"{node_id}[{i}]:{target_type}" if node_id else f"[{i}]:{target_type}"
            )

            try:
                logger.info("Materializing %s", target_label)

                if target_type == "postgresql":
                    if "required" in target and not isinstance(target["required"], bool):
                        from seeknal.workflow.materialization.pg_config import PostgresConfigError

                        raise PostgresConfigError(
                            f"'required' must be a boolean, got {type(target['required']).__name__}"
                        )
                    write_result = self._materialize_postgresql(con, view_name, target)
                elif target_type == "iceberg":
                    write_result = self._materialize_iceberg(con, view_name, target)
                else:
                    raise ValueError(f"Unknown materialization type: {target_type}")

                if not write_result.success:
                    raise ValueError(write_result.error_message or "Materialization failed")
                result.succeeded += 1
                result.results.append({
                    "target": target_label,
                    "type": target_type,
                    "success": True,
                    "appended": target.get("mode") == "append",
                    "write_result": write_result,
                })
                logger.info(
                    "Materialized %s: %d rows; skipped_by_condition=%d skipped_not_matched=%d",
                    target_label, write_result.row_count,
                    getattr(write_result, "skipped_by_condition", 0),
                    getattr(write_result, "skipped_not_matched", 0)
                )

            except Exception as exc:
                from seeknal.runtime.catalog_io import GovernedConfigError
                if isinstance(exc, GovernedConfigError):
                    raise
                result.failed += 1
                is_required = target_is_required(target)
                result.required_failed |= is_required
                safe_error = scrub_secrets(str(exc))
                failure_category = getattr(exc, "failure_category", None)
                if not failure_category:
                    if target_type == "iceberg":
                        failure_category = "preflight_failed"
                    elif target_type == "postgresql":
                        failure_category = "write_failed"
                result.results.append({
                    "target": target_label,
                    "type": target_type,
                    "success": False,
                    "required": is_required,
                    "error": safe_error,
                    "failure_category": failure_category,
                })
                logger.error("Failed to materialize %s: %s", target_label, safe_error)

        return result

    # ------------------------------------------------------------------
    # Environment namespace prefixing
    # ------------------------------------------------------------------

    @staticmethod
    def _prefix_target(
        target: Dict[str, Any], env_name: str
    ) -> Dict[str, Any]:
        """Return a copy of *target* with env-prefixed schema/namespace.

        For PostgreSQL targets: ``schema.table`` -> ``{env}_schema.table``
        For Iceberg targets: ``catalog.ns.table`` -> ``catalog.{env}_ns.table``

        Args:
            target: Original materialization target config.
            env_name: Environment name to use as prefix.

        Returns:
            New dict with prefixed table name.
        """
        prefixed = dict(target)
        table = prefixed.get("table", "")
        target_type = prefixed.get("type", "iceberg")

        if target_type == "postgresql" and "." in table:
            # PostgreSQL: schema.table -> {env}_schema.table
            schema, table_name = table.split(".", 1)
            prefixed["table"] = f"{env_name}_{schema}.{table_name}"
        elif target_type == "iceberg" and table.count(".") >= 2:
            # Iceberg: catalog.namespace.table -> catalog.{env}_namespace.table
            parts = table.split(".", 2)
            catalog_part, ns_part, table_part = parts[0], parts[1], parts[2]
            prefixed["table"] = f"{catalog_part}.{env_name}_{ns_part}.{table_part}"

        return prefixed

    @staticmethod
    def _ensure_pg_schema(con: Any, pg_config: Any, schema_name: str) -> None:
        """Create a PostgreSQL schema if it doesn't exist.

        Uses DuckDB's postgres extension to execute DDL on the remote database.

        Args:
            con: DuckDB connection (with postgres extension loaded).
            pg_config: PostgreSQL config with ``to_libpq_string()`` method.
            schema_name: Schema name to create.
        """
        if schema_name == "public":
            return  # public always exists

        import re
        if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", schema_name):
            logger.warning("Skipping schema creation for unsafe name: %s", schema_name)
            return

        try:
            libpq = pg_config.to_libpq_string()
            alias = "_schema_check"
            con.execute("INSTALL postgres; LOAD postgres;")
            from seeknal.connections.postgresql import attach_postgres  # ty: ignore[unresolved-import]

            attach_postgres(con, libpq, alias)
            try:
                con.execute(
                    f"CALL postgres_execute('{alias}', "
                    f"'CREATE SCHEMA IF NOT EXISTS {schema_name}')"
                )
            finally:
                try:
                    con.execute(f"DETACH {alias}")
                except Exception:
                    pass
        except Exception as exc:
            logger.warning(
                "Could not ensure schema '%s' exists: %s",
                schema_name,
                scrub_secrets(str(exc)),
            )

    # ------------------------------------------------------------------
    # Backend-specific routing
    # ------------------------------------------------------------------

    def _materialize_postgresql(
        self, con: Any, view_name: str, target_config: Dict[str, Any]
    ) -> WriteResult:
        """Route to PostgreSQL materialization helper."""
        # Lazy imports to avoid circular dependencies
        from seeknal.connections.postgresql import parse_postgresql_config  # ty: ignore[unresolved-import]
        from seeknal.workflow.materialization.pg_config import PostgresMaterializationConfig  # ty: ignore[unresolved-import]
        from seeknal.workflow.materialization.postgresql import PostgresMaterializationHelper  # ty: ignore[unresolved-import]

        # Parse and validate materialization config
        mat_config = PostgresMaterializationConfig.from_dict(target_config)
        mat_config.validate()

        # Load connection profile
        connection_name = mat_config.connection
        from seeknal.runtime.catalog_io import GovernedConfigError, get_catalog_io

        catalog_io = get_catalog_io()
        if catalog_io is not None:
            forbidden = ("host", "port", "database", "user", "password", "sslmode")
            params = target_config.get("params", {}) if isinstance(target_config.get("params"), dict) else {}
            for key in forbidden:
                if key in target_config or key in params:
                    raise GovernedConfigError(f"governed mode: inline '{key}' is not allowed")
            conn_dict = catalog_io.connection(connection_name, "write")
        elif self._profile_loader is not None:
            conn_dict = self._profile_loader.load_connection_profile(connection_name)
        else:
            from seeknal.workflow.materialization.profile_loader import ProfileLoader  # ty: ignore[unresolved-import]

            conn_dict = ProfileLoader().load_connection_profile(connection_name)

        pg_config = parse_postgresql_config(conn_dict)

        # Ensure schema exists (needed for env-prefixed schemas)
        table_str = mat_config.table
        if "." in table_str:
            schema_name = table_str.split(".", 1)[0]
            self._ensure_pg_schema(con, pg_config, schema_name)

        # Create helper and materialize
        helper = PostgresMaterializationHelper(pg_config, mat_config)
        return helper.materialize(con, view_name)

    def _materialize_iceberg(
        self, con: Any, view_name: str, target_config: Dict[str, Any]
    ) -> WriteResult:
        """Route to Iceberg materialization via operations module."""
        from seeknal.workflow.materialization.operations import (  # ty: ignore[unresolved-import]
            DuckDBIcebergExtension,
            iceberg_catalog_alias,
            write_to_iceberg,
        )
        from seeknal.workflow.materialization.profile_loader import ProfileLoader  # ty: ignore[unresolved-import]
        from seeknal.workflow.materialization.config import (
            ADVANCED_MODES,
            validate_iceberg_write_options,
        )

        # Load Iceberg profile config
        loader = self._profile_loader if self._profile_loader is not None else ProfileLoader()
        profile_config = load_iceberg_profile(loader, target_config)

        mode = target_config.get("mode", profile_config.default_mode.value)
        target_config["mode"] = mode
        advanced = mode in ADVANCED_MODES

        from seeknal.runtime.catalog_io import get_catalog_io
        from seeknal.workflow.materialization.operations import MaterializationOperationError

        catalog_io = get_catalog_io()
        if catalog_io is not None:
            catalog_io.check_write(target_config.get("table", ""))
            if advanced:
                raise MaterializationOperationError(
                    "PyIceberg advanced mutation modes are not supported in governed mode (v1)"
                )
        options = {}
        if advanced:
            options = {
                "unique_keys": target_config.get("unique_keys", profile_config.unique_keys),
                "partition_by": target_config.get("partition_by", profile_config.partition_by),
                "create_table": target_config.get("create_table", profile_config.create_table),
                "max_batch_bytes": target_config.get("max_batch_bytes", profile_config.max_batch_bytes),
            }
        conditional_options = {
            key: target_config.get(key, getattr(profile_config, key))
            for key in ("when_matched_update_if", "compare_columns", "when_not_matched")
        }
        validate_iceberg_write_options(mode, **options, **conditional_options)
        if advanced:
            options.update(conditional_options)

        # A governed catalog brings its own address and sign-in.
        catalog, uri, warehouse_path = resolve_iceberg_catalog(
            loader, profile_config, target_config, required=catalog_io is None
        )

        # Get OAuth2 token from Keycloak
        token = catalog.bearer_token
        if not token:
            token = DuckDBIcebergExtension.get_oauth2_token()

        table_label = target_config.get("table", "")
        if advanced:
            logger.info(
                f"Iceberg target: warehouse={warehouse_path} table={table_label} "
                f"(pyiceberg {mode})"
            )
            # PyIceberg path: isolation comes from the explicit uri/warehouse;
            # keep the historical catalog name so ~/.pyiceberg.yaml and
            # PYICEBERG_CATALOG__ICEBERG_CATALOG__* settings still apply.
            return write_to_iceberg(
                con=con,
                catalog_name="iceberg_catalog",
                table_name=target_config.get("table", ""),
                view_name=view_name,
                mode=mode,
                catalog_config=replace(
                    catalog, uri=uri, warehouse=warehouse_path, bearer_token=token
                ),
                **options,
            )

        # One alias per (endpoint, warehouse): a shared alias bound every
        # later node in the run to the first node's warehouse (FIX-11 b).
        catalog_name = iceberg_catalog_alias(uri, warehouse_path)
        logger.info(
            f"Iceberg target: warehouse={warehouse_path} table={table_label} "
            f"alias={catalog_name}"
        )

        DuckDBIcebergExtension.load_extension(con)
        DuckDBIcebergExtension.configure_s3(con)

        # Attach REST catalog using DuckDB ATTACH syntax
        DuckDBIcebergExtension.attach_rest_catalog(
            con=con,
            catalog_name=catalog_name,
            uri=uri,
            warehouse_path=warehouse_path,
            bearer_token=token,
        )

        table_name = target_config.get("table", "")

        return write_to_iceberg(
            con=con,
            catalog_name=catalog_name,
            table_name=table_name,
            view_name=view_name,
            mode=mode,
        )
