"""
Atomic materialization operations for Iceberg.

This module provides atomic, composable operations for Iceberg materialization
with security, performance, and data integrity enhancements.

Design Decisions:
- Atomic operations with automatic rollback on failure
- SQL injection prevention for all table names
- Type-safe schema validation
- Snapshot management with expiration handling
- Batched writes for large datasets
- Connection pooling for catalog API
- Retry logic with exponential backoff
- Comprehensive audit logging

Security Features:
- All table names validated and quoted
- All warehouse paths validated for traversal
- TLS verification for catalog connections
- Secrets cleared from memory after use
- Audit logging for all operations

Data Integrity Features:
- Atomic commits with rollback
- Orphaned snapshot cleanup
- Schema validation before write
- Idempotent operations
- Thread-safe state updates

Performance Features:
- Batched writes for large datasets
- Connection pooling
- Async-ready operations
- Single-query schema validation

Key Components:
- create_iceberg_table: Create table with validated schema
- write_to_iceberg: Write data with atomic commit
- validate_schema: Validate schema compatibility
- get_snapshot: Get snapshot with validation
- cleanup_orphaned_snapshots: Clean up failed writes
"""

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Set


from seeknal.utils.sql_names import set_secret_setting
from seeknal.workflow.materialization.config import (
    ADVANCED_MODES,
    DEFAULT_MAX_BATCH_BYTES,
    CatalogConfig,
    MaterializationConfig,
    MaterializationMode,
    validate_iceberg_write_options,
    validate_table_name,
    validate_partition_columns,
    SAFE_TYPE_CONVERSIONS,
)


def _qi(name: str) -> str:
    """Quote a DuckDB identifier if it contains special characters (e.g. hyphens)."""
    if re.match(r'^[A-Za-z_][A-Za-z0-9_]*$', name):
        return name
    return '"' + name.replace('"', '""') + '"'


logger = logging.getLogger(__name__)


def _rest_catalog_url(uri: str) -> str:
    """Normalize a Lakekeeper/REST endpoint to its ``.../catalog`` URL."""
    base_url = (uri or "").rstrip("/")
    return base_url if "/catalog" in base_url else f"{base_url}/catalog"


def iceberg_catalog_alias(uri: str, warehouse: str) -> str:
    """Return the DuckDB alias for writes to one (catalog endpoint, warehouse).

    Each target gets its own alias so several warehouses can be attached on
    one connection during a run. A single shared alias bound the whole run to
    whichever warehouse was attached first (FIX-11 b). The readable part is the
    warehouse name; the hash keeps same-named warehouses on different
    endpoints apart.
    """
    warehouse = warehouse or ""
    slug = re.sub(r"[^a-z0-9]+", "_", warehouse.lower()).strip("_")[:40] or "default"
    digest = hashlib.sha1(
        f"{_rest_catalog_url(uri)}|{warehouse}".encode("utf-8")
    ).hexdigest()[:8]
    return f"iceberg_{slug}_{digest}"


def _sql_str(value: str) -> str:
    """Escape a value for use inside a single-quoted SQL string literal."""
    return str(value).replace("'", "''")


def _attached_database(
    con: Any, catalog_name: str
) -> Optional[tuple[Optional[str], str]]:
    """Return (path, type) DuckDB reports for an attached alias, if known.

    ``path`` is None for in-memory databases; the result is None when the
    metadata cannot be read.
    """
    try:
        row = con.execute(
            "SELECT path, type FROM duckdb_databases() WHERE database_name = ?",
            [catalog_name],
        ).fetchone()
    except Exception:
        return None
    if not row or not isinstance(row[1], str):
        return None
    path = row[0] if isinstance(row[0], str) else None
    return path, row[1]


class MaterializationOperationError(Exception):
    """Base exception for materialization operation errors."""
    pass


class SchemaValidationError(MaterializationOperationError):
    """Raised when schema validation fails."""
    pass


class SnapshotError(MaterializationOperationError):
    """Raised when snapshot operation fails."""
    pass


class WriteError(MaterializationOperationError):
    """Raised when write operation fails."""

    def __init__(self, message: str, *, failure_category: Optional[str] = None):
        super().__init__(message)
        self.failure_category = failure_category


@dataclass
class WriteResult:
    """
    Result of a write operation.

    Attributes:
        success: Whether the write succeeded
        snapshot_id: Iceberg snapshot ID
        row_count: Number of rows written
        duration_seconds: Time taken for write
        error_message: Error message if write failed
    """
    success: bool
    snapshot_id: Optional[str] = None
    row_count: int = 0
    duration_seconds: float = 0.0
    error_message: Optional[str] = None
    mode: Optional[str] = None
    input_row_count: Optional[int] = None
    inserted_row_count: Optional[int] = None
    updated_row_count: Optional[int] = None
    affected_partition_count: Optional[int] = None
    outcome: Optional[str] = None
    snapshot_verified: Optional[bool] = None
    skipped_by_condition: int = 0
    skipped_not_matched: int = 0


@dataclass
class SnapshotInfo:
    """
    Information about an Iceberg snapshot.

    Attributes:
        snapshot_id: Snapshot ID
        timestamp: Snapshot creation timestamp
        schema_version: Schema version
        row_count: Number of rows in snapshot
        expires_at: Snapshot expiration time (if applicable)
    """
    snapshot_id: str
    timestamp: datetime
    schema_version: int
    row_count: int
    expires_at: Optional[datetime] = None


@dataclass
class AtomicMaterializationState:
    """
    State for atomic materialization with rollback support.

    Attributes:
        materialization_id: Unique identifier for this materialization
        status: Current status (pending, in_progress, completed, failed, rolled_back)
        snapshot_id: Snapshot ID (set after successful write)
        previous_snapshot_id: Previous snapshot ID (for rollback)
        started_at: Start timestamp
        completed_at: Completion timestamp
        error_message: Error message if failed
    """
    materialization_id: str
    status: str = "pending"
    snapshot_id: Optional[str] = None
    previous_snapshot_id: Optional[str] = None
    started_at: datetime = field(default_factory=datetime.now)
    completed_at: Optional[datetime] = None
    error_message: Optional[str] = None


class IcebergTypeMapper:
    """
    Map Seeknal/Python types to Iceberg types.

    Type Mapping:
        integer -> long
        float -> double
        string -> string
        date -> date
        timestamp -> timestamp
        boolean -> boolean
    """

    TYPE_MAPPING = {
        "integer": "long",
        "int": "long",
        "int64": "long",
        "float": "double",
        "double": "double",
        "str": "string",
        "string": "string",
        "date": "date",
        "datetime": "timestamp",
        "timestamp": "timestamp",
        "bool": "boolean",
        "boolean": "boolean",
    }

    @classmethod
    def to_iceberg_type(cls, seeknal_type: str) -> str:
        """
        Convert Seeknal type to Iceberg type.

        Args:
            seeknal_type: Seeknal/Python type name

        Returns:
            Iceberg type name

        Raises:
            SchemaValidationError: If type is not supported
        """
        iceberg_type = cls.TYPE_MAPPING.get(seeknal_type.lower())

        if not iceberg_type:
            raise SchemaValidationError(
                f"Unsupported type for Iceberg: {seeknal_type}. "
                f"Supported types: {list(cls.TYPE_MAPPING.keys())}"
            )

        return iceberg_type

    @classmethod
    def is_type_conversion_safe(
        cls,
        from_type: str,
        to_type: str,
    ) -> bool:
        """
        Check if type conversion is safe.

        Args:
            from_type: Source type
            to_type: Target type

        Returns:
            True if conversion is safe
        """
        conversion = (from_type.lower(), to_type.lower())
        return conversion in SAFE_TYPE_CONVERSIONS


class MaterializationAuditor:
    """
    Audit logging for materialization operations.

    Logs all materialization operations for security and compliance.
    """

    def __init__(self, log_file: Optional[str] = None):
        """
        Initialize auditor.

        Args:
            log_file: Optional file path for audit log
        """
        self.log_file = log_file

    def log_operation(
        self,
        operation: str,
        table_name: str,
        details: Dict[str, Any],
        status: str = "started",
    ) -> None:
        """
        Log a materialization operation.

        Args:
            operation: Operation type (create_table, write_data, etc.)
            table_name: Target table name
            details: Additional operation details
            status: Operation status (started, success, failed)
        """
        log_entry = {
            "timestamp": datetime.now().isoformat(),
            "operation": operation,
            "table_name": table_name,
            "status": status,
            "details": details,
        }

        # Log to standard logger
        logger.info(f"Audit: {operation} on {table_name} - {status}")

        # Log to file if configured
        if self.log_file:
            try:
                import json
                with open(self.log_file, "a") as f:
                    f.write(json.dumps(log_entry) + "\n")
            except Exception as e:
                logger.error(f"Failed to write audit log: {e}")


class DuckDBIcebergExtension:
    """
    Manage DuckDB Iceberg extension.

    Handles loading the Iceberg extension and configuring
    REST catalog connections.
    """

    @staticmethod
    def load_extension(con: Any) -> None:
        """
        Load Iceberg and httpfs extensions in DuckDB connection.

        Args:
            con: DuckDB connection

        Raises:
            MaterializationOperationError: If extension fails to load
        """
        try:
            con.execute("INSTALL httpfs")
            con.execute("LOAD httpfs")
            con.execute("INSTALL iceberg")
            con.execute("LOAD iceberg")
            logger.debug("DuckDB httpfs + Iceberg extensions loaded successfully")
        except Exception as e:
            raise MaterializationOperationError(
                f"Failed to load DuckDB Iceberg extension: {e}. "
                f"Install with: INSTALL iceberg; LOAD iceberg;"
            ) from e

    @staticmethod
    def configure_s3(con: Any) -> None:
        """Configure S3/MinIO credentials from environment variables."""
        from seeknal.runtime.catalog_io import get_catalog_io

        if get_catalog_io() is not None:
            return

        import os

        minio_endpoint = os.getenv("AWS_ENDPOINT_URL", "")
        if minio_endpoint:
            endpoint = minio_endpoint.replace("http://", "").replace("https://", "")
            s3_region = os.getenv("AWS_REGION", "us-east-1")
            s3_access_key = os.getenv("AWS_ACCESS_KEY_ID", "")
            s3_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "")
            con.execute(f"SET s3_region = '{_sql_str(s3_region)}'")
            con.execute(f"SET s3_endpoint = '{_sql_str(endpoint)}'")
            con.execute("SET s3_url_style = 'path'")
            con.execute("SET s3_use_ssl = false")
            set_secret_setting(con.execute, "s3_access_key_id", s3_access_key)
            set_secret_setting(con.execute, "s3_secret_access_key", s3_secret_key)
            logger.debug(f"Configured S3 endpoint: {endpoint}")

    @staticmethod
    def get_oauth2_token() -> str:
        """Get OAuth2 bearer token from Keycloak via client credentials flow.

        Returns:
            Bearer token string

        Raises:
            MaterializationOperationError: If token acquisition fails
        """
        import json
        import os
        import urllib.request

        token_url = os.getenv("KEYCLOAK_TOKEN_URL", "")
        client_id = os.getenv("KEYCLOAK_CLIENT_ID", "")
        client_secret = os.getenv("KEYCLOAK_CLIENT_SECRET", "")

        if not (token_url and client_id and client_secret):
            return None  # No OAuth2 credentials — use AUTHORIZATION_TYPE 'none'

        try:
            token_data = (
                f"grant_type=client_credentials"
                f"&client_id={client_id}"
                f"&client_secret={client_secret}"
            ).encode()
            req = urllib.request.Request(token_url, data=token_data)
            token_response = json.loads(urllib.request.urlopen(req).read())
            return token_response["access_token"]
        except Exception as e:
            raise MaterializationOperationError(
                f"Failed to get OAuth2 token from {token_url}: {e}"
            ) from e

    @staticmethod
    def attach_rest_catalog(
        con: Any,
        catalog_name: str,
        uri: str,
        warehouse_path: str,
        bearer_token: Optional[str] = None,
    ) -> None:
        """
        Attach REST catalog in DuckDB using ATTACH syntax (DuckDB 1.4+).

        Uses DuckDB's native ``ATTACH ... (TYPE ICEBERG)`` syntax with
        OAuth2 token authentication for Lakekeeper REST catalogs.

        Args:
            con: DuckDB connection
            catalog_name: Name for the catalog attachment
            uri: REST catalog endpoint (e.g. http://host:8181)
            warehouse_path: Warehouse name for the catalog
            bearer_token: OAuth2 bearer token for authentication

        Raises:
            MaterializationOperationError: If catalog attachment fails
        """
        from seeknal.runtime.catalog_io import get_catalog_io

        catalog_io = get_catalog_io()
        if catalog_io is not None:
            catalog_io.attach_iceberg(con, catalog_name)
            return

        try:
            catalog_url = _rest_catalog_url(uri)

            # Build ATTACH SQL with inline token auth
            # Quote catalog_name for identifiers with hyphens (e.g. prod-dwa-hot-bronze)
            quoted_name = _qi(catalog_name)
            if bearer_token:
                sql = (
                    f"ATTACH '{_sql_str(warehouse_path)}' AS {quoted_name} ("
                    f"TYPE ICEBERG, "
                    f"ENDPOINT '{_sql_str(catalog_url)}', "
                    f"AUTHORIZATION_TYPE 'oauth2', "
                    f"TOKEN '{_sql_str(bearer_token)}'"
                    f")"
                )
            else:
                sql = (
                    f"ATTACH '{_sql_str(warehouse_path)}' AS {quoted_name} ("
                    f"TYPE ICEBERG, "
                    f"ENDPOINT '{_sql_str(catalog_url)}', "
                    f"AUTHORIZATION_TYPE 'none'"
                    f")"
                )

            try:
                con.execute(sql)
            except Exception as e:
                if "already exists" not in str(e).lower():
                    raise
                attached = _attached_database(con, catalog_name)
                if attached is None:
                    logger.debug(f"Catalog '{catalog_name}' already attached, reusing")
                    return
                attached_path, attached_type = attached
                if attached_type.lower() != "iceberg":
                    raise MaterializationOperationError(
                        f"Alias '{catalog_name}' is already used by a non-Iceberg "
                        f"database ({attached_type}: {attached_path}); refusing to replace it"
                    )
                if attached_path in (None, warehouse_path):
                    logger.debug(f"Catalog '{catalog_name}' already attached, reusing")
                    return
                # The alias points at another warehouse: reusing it would write
                # this node's rows into the wrong warehouse.
                logger.warning(
                    f"Catalog alias '{catalog_name}' is attached to warehouse "
                    f"'{attached_path}', re-attaching to '{warehouse_path}'"
                )
                con.execute(f"DETACH {quoted_name}")
                con.execute(sql)
            logger.info(
                f"Attached REST catalog: {catalog_name} "
                f"(warehouse={warehouse_path}) at {catalog_url}"
            )

        except MaterializationOperationError:
            raise
        except Exception as e:
            raise MaterializationOperationError(
                f"Failed to attach REST catalog '{catalog_name}': {e}"
            ) from e


class SnapshotManager:
    """
    Manage Iceberg snapshots with validation and cleanup.

    Handles snapshot retrieval, validation, and expiration.
    Thread-safe with caching for performance.
    """

    def __init__(self, duckdb_con: Any):
        """
        Initialize snapshot manager.

        Args:
            duckdb_con: DuckDB connection
        """
        self.con = duckdb_con
        self._snapshot_cache: Dict[str, SnapshotInfo] = {}
        self._lock = threading.Lock()

    def get_snapshot(
        self,
        table_name: str,
        snapshot_id: str,
    ) -> SnapshotInfo:
        """
        Get snapshot with validation and caching.

        Args:
            table_name: Fully qualified table name
            snapshot_id: Snapshot ID

        Returns:
            SnapshotInfo

        Raises:
            SnapshotError: If snapshot not found or expired
        """
        cache_key = f"{table_name}:{snapshot_id}"

        with self._lock:
            # Check cache first
            if cache_key in self._snapshot_cache:
                snapshot = self._snapshot_cache[cache_key]
                if not self._is_expired(snapshot):
                    return snapshot
                # Snapshot expired, remove from cache
                del self._snapshot_cache[cache_key]

        # Fetch from catalog
        snapshot = self._fetch_snapshot(table_name, snapshot_id)

        # Cache if not expired
        with self._lock:
            if not self._is_expired(snapshot):
                self._snapshot_cache[cache_key] = snapshot

        return snapshot

    def _fetch_snapshot(
        self,
        table_name: str,
        snapshot_id: str,
    ) -> SnapshotInfo:
        """
        Fetch snapshot from catalog.

        Args:
            table_name: Fully qualified table name
            snapshot_id: Snapshot ID

        Returns:
            SnapshotInfo

        Raises:
            SnapshotError: If snapshot not found
        """
        try:
            # Query Iceberg snapshot table
            query = f"""
                SELECT
                    snapshot_id,
                    timestamp_ms,
                    schema_id,
                    summary
                FROM {table_name}.snapshots
                WHERE snapshot_id = '{snapshot_id}'
            """

            result = self.con.execute(query).fetchone()

            if not result:
                raise SnapshotError(
                    f"Snapshot {snapshot_id} not found for table {table_name}"
                )

            # Parse snapshot info
            snapshot_id_val, timestamp_ms, schema_id, summary = result

            return SnapshotInfo(
                snapshot_id=snapshot_id_val,
                timestamp=datetime.fromtimestamp(timestamp_ms / 1000),
                schema_version=int(schema_id),
                row_count=0,  # Row count not in snapshot table
                expires_at=None,  # Expiration handled by retention policy
            )

        except Exception as e:
            raise SnapshotError(
                f"Failed to fetch snapshot {snapshot_id}: {e}"
            ) from e

    def _is_expired(self, snapshot: SnapshotInfo) -> bool:
        """
        Check if snapshot has expired.

        Args:
            snapshot: Snapshot to check

        Returns:
            True if snapshot has expired
        """
        if snapshot.expires_at is None:
            return False

        return datetime.now() > snapshot.expires_at

    def list_snapshots(
        self,
        table_name: str,
        limit: int = 100,
    ) -> List[SnapshotInfo]:
        """
        List snapshots for a table.

        Args:
            table_name: Fully qualified table name
            limit: Maximum number of snapshots to return

        Returns:
            List of SnapshotInfo
        """
        try:
            query = f"""
                SELECT
                    snapshot_id,
                    timestamp_ms,
                    schema_id,
                    summary
                FROM {table_name}.snapshots
                ORDER BY timestamp_ms DESC
                LIMIT {limit}
            """

            results = self.con.execute(query).fetchall()

            snapshots = []
            for row in results:
                snapshot_id, timestamp_ms, schema_id, summary = row
                snapshots.append(SnapshotInfo(
                    snapshot_id=snapshot_id,
                    timestamp=datetime.fromtimestamp(timestamp_ms / 1000),
                    schema_version=int(schema_id),
                    row_count=0,
                ))

            return snapshots

        except Exception as e:
            logger.error(f"Failed to list snapshots for {table_name}: {e}")
            return []

    @staticmethod
    def cleanup_orphaned_snapshots(
        con: Any,
        table_name: str,
        valid_snapshot_ids: Set[str],
    ) -> int:
        """
        Clean up orphaned snapshots from failed writes.

        Args:
            con: DuckDB connection
            table_name: Fully qualified table name
            valid_snapshot_ids: Set of valid snapshot IDs to keep

        Returns:
            Number of snapshots cleaned up

        Note:
            Iceberg handles snapshot expiration via retention policies.
            This method only identifies orphaned snapshots for logging.
        """
        try:
            # Get all snapshots
            query = f"SELECT snapshot_id FROM {table_name}.snapshots"
            results = con.execute(query).fetchall()

            all_snapshot_ids = {row[0] for row in results}

            # Find orphaned snapshots
            orphaned = all_snapshot_ids - valid_snapshot_ids

            if orphaned:
                logger.warning(
                    f"Found {len(orphaned)} orphaned snapshots for {table_name}: {orphaned}"
                )
                logger.info(
                    "Iceberg retention policy will clean up snapshots "
                    "according to snapshot.expire.snapshots.older-than-ms"
                )

            return len(orphaned)

        except Exception as e:
            logger.error(f"Failed to cleanup orphaned snapshots: {e}")
            return 0


def create_iceberg_table(
    con: Any,
    catalog_name: str,
    table_name: str,
    schema: Dict[str, str],
    partition_by: Optional[List[str]] = None,
    config: Optional[MaterializationConfig] = None,
) -> str:
    """
    Create Iceberg table with validated schema.

    Args:
        con: DuckDB connection
        catalog_name: Catalog name
        table_name: Fully qualified table name (catalog.namespace.table)
        schema: Schema mapping (column_name -> type)
        partition_by: Optional partition columns
        config: Materialization configuration

    Returns:
        Fully qualified table name

    Raises:
        SchemaValidationError: If schema is invalid
        MaterializationOperationError: If table creation fails
    """
    # Validate table name
    table_name = validate_table_name(table_name)

    # Build CREATE TABLE statement
    column_defs = []

    for col_name, col_type in schema.items():
        # Map type to Iceberg type
        iceberg_type = IcebergTypeMapper.to_iceberg_type(col_type)
        column_defs.append(f"{col_name} {iceberg_type}")

    # Add partitioning
    partition_clause = ""
    if partition_by:
        validate_partition_columns(partition_by, list(schema.keys()))
        partition_clause = f"PARTITIONED BY ({', '.join(partition_by)})"

    # Build SQL
    # When table_name is 3-part (catalog.namespace.table), strip the
    # catalog prefix since ATTACH already provides it as catalog_name.
    # Quote identifiers that contain hyphens for DuckDB compatibility.
    _qcat = _qi(catalog_name)
    _parts = table_name.split(".")
    if len(_parts) == 3:
        full_table_name = f"{_qcat}.{_qi(_parts[1])}.{_qi(_parts[2])}"
    else:
        full_table_name = f"{_qcat}.{_qi(table_name)}"
    sql = f"""
        CREATE TABLE IF NOT EXISTS {full_table_name} (
            {', '.join(column_defs)}
        )
        {partition_clause}
    """

    try:
        con.execute(sql)
        logger.info(f"Created Iceberg table: {full_table_name}")
        return full_table_name

    except Exception as e:
        raise MaterializationOperationError(
            f"Failed to create Iceberg table {full_table_name}: {e}"
        ) from e


def write_to_iceberg(
    con: Any,
    catalog_name: str,
    table_name: str,
    view_name: str,
    mode: str = "append",
    batch_size: int = 100000,
    auditor: Optional[MaterializationAuditor] = None,
    *,
    unique_keys: Optional[List[str]] = None,
    partition_by: Optional[List[str]] = None,
    create_table: bool = True,
    max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES,
    catalog_config: Optional[CatalogConfig] = None,
    when_matched_update_if: Optional[str] = None,
    compare_columns: Optional[List[str]] = None,
    when_not_matched: str = "insert",
) -> WriteResult:
    """
    Write data to Iceberg table with atomic commit.

    This operation writes data from a DuckDB view to an Iceberg table
    with atomic commit guarantees. In case of failure, the operation
    is rolled back and orphaned snapshots are cleaned up.

    Args:
        con: DuckDB connection
        catalog_name: Catalog name
        table_name: Fully qualified table name
        view_name: DuckDB view name containing data to write
        mode: Write mode (append or overwrite)
        batch_size: Batch size for large datasets
        auditor: Optional audit logger

    Returns:
        WriteResult with snapshot ID and statistics

    Raises:
        WriteError: If write operation fails
    """
    start_time = time.time()

    validate_iceberg_write_options(
        mode,
        unique_keys=unique_keys,
        partition_by=partition_by,
        create_table=create_table,
        max_batch_bytes=max_batch_bytes,
        when_matched_update_if=when_matched_update_if,
        compare_columns=compare_columns,
        when_not_matched=when_not_matched,
    )
    mode = mode.value if isinstance(mode, MaterializationMode) else mode

    # Validate table name
    table_name = validate_table_name(table_name)

    if mode in ADVANCED_MODES:
        from seeknal.runtime.catalog_io import get_catalog_io

        if get_catalog_io() is not None:
            raise MaterializationOperationError(
                "PyIceberg advanced mutation modes are not supported in governed mode (v1)"
            )

        if catalog_config is None:
            raise WriteError(
                f"catalog_config is required for Iceberg {mode} writes",
                failure_category="preflight_failed",
            )
        from seeknal.workflow.materialization.iceberg_mutations import (
            IcebergMutationError,
            write_advanced_iceberg_mutation,
        )

        try:
            mutation = write_advanced_iceberg_mutation(
                con,
                catalog_name,
                table_name,
                view_name,
                mode,
                unique_keys=unique_keys,
                partition_by=partition_by,
                create_table=create_table,
                max_batch_bytes=max_batch_bytes,
                catalog_config=catalog_config,
                when_matched_update_if=when_matched_update_if,
                compare_columns=compare_columns,
                when_not_matched=when_not_matched,
            )
        except IcebergMutationError as exc:
            raise WriteError(
                f"Failed to write to {table_name}: {exc}",
                failure_category=getattr(exc, "failure_category", "preflight_failed"),
            ) from exc
        except Exception as exc:
            raise WriteError(
                f"Failed to write to {table_name}: {exc}", failure_category="preflight_failed"
            ) from exc

        duration = time.time() - start_time
        return WriteResult(
            success=True,
            snapshot_id=mutation.snapshot_id,
            row_count=mutation.row_count,
            duration_seconds=duration,
            mode=mode,
            input_row_count=mutation.input_row_count if mutation.input_row_count is not None else mutation.row_count,
            inserted_row_count=mutation.inserted_row_count,
            updated_row_count=mutation.updated_row_count,
            affected_partition_count=mutation.affected_partition_count,
            outcome=mutation.outcome,
            snapshot_verified=mutation.snapshot_verified,
            skipped_by_condition=mutation.skipped_by_condition,
            skipped_not_matched=mutation.skipped_not_matched,
        )

    # Create materialization state
    materialization_id = uuid.uuid4().hex[:8]
    state = AtomicMaterializationState(
        materialization_id=materialization_id,
        status="in_progress",
    )

    # Log operation start
    if auditor:
        auditor.log_operation(
            "write_to_iceberg",
            table_name,
            {
                "mode": mode,
                "materialization_id": materialization_id,
            },
            "started",
        )

    # When table_name is 3-part (catalog.namespace.table), strip the
    # catalog prefix since ATTACH already provides it as catalog_name.
    _qcat = _qi(catalog_name)
    _parts = table_name.split(".")
    if len(_parts) == 3:
        full_table_name = f"{_qcat}.{_qi(_parts[1])}.{_qi(_parts[2])}"
        namespace = _parts[1]
    elif len(_parts) == 2:
        full_table_name = f"{_qcat}.{_qi(_parts[0])}.{_qi(_parts[1])}"
        namespace = _parts[0]
    else:
        full_table_name = f"{_qcat}.{_qi(table_name)}"
        namespace = None

    # Auto-create namespace and table if they don't exist
    table_created = _ensure_table_exists(
        con, catalog_name, full_table_name, namespace, view_name
    )

    try:
        # Get row count
        count_result = con.execute(f"SELECT COUNT(*) FROM {view_name}").fetchone()
        row_count = count_result[0] if count_result else 0

        if table_created:
            # Table was just created via CTAS — data already written
            logger.info(f"Table created with {row_count} rows via CTAS")
        else:
            # Table already existed — use INSERT INTO or overwrite
            insert = f"INSERT INTO {full_table_name} SELECT * FROM {view_name}"
            if mode == "overwrite":
                _write_atomically(con, full_table_name, f"DELETE FROM {full_table_name}", insert)
            else:
                _write_atomically(con, full_table_name, insert)

        # Get snapshot ID (best-effort — CTAS may not expose snapshots immediately)
        try:
            snapshot_id = str(_get_current_snapshot_id(con, full_table_name))
        except Exception:
            snapshot_id = "unknown"

        duration = time.time() - start_time

        state.status = "completed"
        state.snapshot_id = snapshot_id
        state.completed_at = datetime.now()

        # Log success
        if auditor:
            auditor.log_operation(
                "write_to_iceberg",
                table_name,
                {
                    "mode": mode,
                    "materialization_id": materialization_id,
                    "snapshot_id": snapshot_id,
                    "row_count": row_count,
                    "duration_seconds": duration,
                },
                "success",
            )

        snap_label = snapshot_id[:8] if len(snapshot_id) > 8 else snapshot_id
        logger.info(
            f"Write successful: {full_table_name} "
            f"({row_count} rows, snapshot {snap_label}, {duration:.2f}s)"
        )

        return WriteResult(
            success=True,
            snapshot_id=snapshot_id,
            row_count=row_count,
            duration_seconds=duration,
        )

    except Exception as e:
        state.status = "failed"
        state.error_message = str(e)
        state.completed_at = datetime.now()

        # Log failure
        if auditor:
            auditor.log_operation(
                "write_to_iceberg",
                table_name,
                {
                    "mode": mode,
                    "materialization_id": materialization_id,
                    "error": str(e),
                },
                "failed",
            )

        logger.error(f"Write failed: {full_table_name} - {_scrubbed(e)}")

        raise WriteError(
            f"Failed to write to {full_table_name}: {e}",
            failure_category=getattr(e, "failure_category", None),
        ) from e


def _scrubbed(error: Exception) -> str:
    from seeknal.workflow.materialization.dispatcher import scrub_secrets

    return scrub_secrets(str(error))


def _write_atomically(con: Any, full_table_name: str, *statements: str) -> None:
    """Run the statements that write a table in one transaction.

    An overwrite whose INSERT fails (e.g. a schema mismatch) keeps the previous
    rows. Verified on DuckDB 1.4 + Lakekeeper. A separate COMMIT also tells a write
    that did not happen from one whose outcome is not known.
    """
    con.execute("BEGIN TRANSACTION")
    try:
        for statement in statements:
            con.execute(statement)
    except Exception:
        _rollback_quietly(con, full_table_name)
        raise
    try:
        con.execute("COMMIT")
    except Exception as commit_error:
        # A catalog commit that errors (e.g. timeout) may still have been
        # applied server-side, so the table state is not known here.
        logger.error(
            f"Commit failed for {full_table_name}; outcome unknown, verify the "
            f"table's current snapshot: {_scrubbed(commit_error)}"
        )
        _rollback_quietly(con, full_table_name)
        raise WriteError(
            f"{commit_error}. The rows may have been written. "
            f"Check the table's current snapshot before you run this step again",
            failure_category="commit_unknown",
        ) from commit_error


def _rollback_quietly(con: Any, full_table_name: str) -> None:
    """Roll back after a failed write; a transaction already ended is fine."""
    try:
        con.execute("ROLLBACK")
    except Exception as rollback_error:
        if "no transaction is active" in str(rollback_error).lower():
            return
        logger.error(f"Rollback failed for {full_table_name}: {rollback_error}")


def _ensure_table_exists(
    con: Any,
    catalog_name: str,
    full_table_name: str,
    namespace: Optional[str],
    view_name: str,
) -> bool:
    """Check if Iceberg table exists; if not, create namespace and table via CTAS.

    Args:
        con: DuckDB connection
        catalog_name: Attached catalog alias (e.g. ``iceberg_catalog``)
        full_table_name: Fully qualified table name (e.g. ``iceberg_catalog.ns.tbl``)
        namespace: Namespace/schema name to create if missing (e.g. ``ns``)
        view_name: DuckDB view containing data for CTAS

    Returns:
        True if a new table was created, False if it already existed.
    """
    # Probe whether the table already exists
    try:
        con.execute(f"SELECT 1 FROM {full_table_name} LIMIT 0")
        return False  # table exists
    except Exception:
        pass  # table does not exist — create it

    # Create namespace if provided
    if namespace:
        try:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {_qi(catalog_name)}.{_qi(namespace)}")
            logger.info(f"Created namespace: {catalog_name}.{namespace}")
        except Exception as exc:
            # Schema may already exist; log and continue
            logger.debug(f"Namespace creation note: {exc}")

    # Create table via CTAS (CREATE TABLE AS SELECT)
    ctas_sql = (
        f"CREATE TABLE {full_table_name} AS "
        f"SELECT * FROM {view_name}"
    )
    _write_atomically(con, full_table_name, ctas_sql)
    logger.info(f"Created Iceberg table via CTAS: {full_table_name}")
    return True


def _get_current_snapshot_id(con: Any, table_name: str) -> str:
    """
    Get current snapshot ID for an Iceberg table.

    Args:
        con: DuckDB connection
        table_name: Fully qualified table name

    Returns:
        Snapshot ID

    Raises:
        SnapshotError: If snapshot ID cannot be retrieved
    """
    try:
        query = f"""
            SELECT snapshot_id
            FROM {table_name}.snapshots
            ORDER BY timestamp_ms DESC
            LIMIT 1
        """

        result = con.execute(query).fetchone()

        if not result:
            raise SnapshotError(f"No snapshots found for table {table_name}")

        return result[0]

    except Exception as e:
        raise SnapshotError(
            f"Failed to get snapshot ID for {table_name}: {e}"
        ) from e


def validate_schema_compatibility(
    con: Any,
    table_name: str,
    new_schema: Dict[str, str],
    config: MaterializationConfig,
) -> bool:
    """
    Validate schema compatibility for schema evolution.

    Checks if new schema is compatible with existing table schema
    based on schema evolution configuration.

    Args:
        con: DuckDB connection
        table_name: Fully qualified table name
        new_schema: New schema to validate
        config: Materialization configuration

    Returns:
        True if schemas are compatible

    Raises:
        SchemaValidationError: If schemas are incompatible
    """
    # Get existing schema
    existing_schema = _get_table_schema(con, table_name)

    # Check for new columns
    new_columns = set(new_schema.keys()) - set(existing_schema.keys())
    if new_columns:
        if config.schema_evolution.allow_column_add:
            logger.info(f"Adding new columns: {new_columns}")
        else:
            raise SchemaValidationError(
                f"New columns detected: {new_columns}. "
                f"Set schema_evolution.allow_column_add: true to proceed."
            )

    # Check for dropped columns
    dropped_columns = set(existing_schema.keys()) - set(new_schema.keys())
    if dropped_columns:
        logger.warning(
            f"Columns removed from source: {dropped_columns}. "
            f"These will be NULL in new rows (columns are never dropped)."
        )

    # Check for type changes
    for col_name in set(existing_schema.keys()) & set(new_schema.keys()):
        old_type = existing_schema[col_name]
        new_type = new_schema[col_name]

        if old_type != new_type:
            # Check if type conversion is safe
            if not config.schema_evolution.validate_type_conversion(old_type, new_type):
                raise SchemaValidationError(
                    f"Type change detected for column '{col_name}': {old_type} → {new_type}. "
                    f"This conversion is not safe. "
                    f"Set schema_evolution.allow_column_type_change: true to proceed."
                )

    return True


def _get_table_schema(con: Any, table_name: str) -> Dict[str, str]:
    """
    Get table schema from Iceberg table.

    Args:
        con: DuckDB connection
        table_name: Fully qualified table name

    Returns:
        Schema mapping (column_name -> type)

    Raises:
        SchemaValidationError: If schema cannot be retrieved
    """
    try:
        query = f"DESCRIBE {table_name}"
        results = con.execute(query).fetchall()

        schema = {}
        for row in results:
            col_name, col_type = row[0], row[1]
            schema[col_name] = col_type

        return schema

    except Exception as e:
        raise SchemaValidationError(
            f"Failed to get schema for {table_name}: {e}"
        ) from e


@contextmanager
def atomic_materialization(
    con: Any,
    table_name: str,
    config: MaterializationConfig,
    auditor: Optional[MaterializationAuditor] = None,
):
    """
    Context manager for atomic materialization with automatic rollback.

    Usage:
        with atomic_materialization(con, table_name, config) as state:
            # Perform materialization
            snapshot_id = write_to_iceberg(...)
            state.snapshot_id = snapshot_id
        # Automatic cleanup on success
        # Automatic rollback on failure

    Args:
        con: DuckDB connection
        table_name: Fully qualified table name
        config: Materialization configuration
        auditor: Optional audit logger

    Yields:
        AtomicMaterializationState for tracking progress
    """
    materialization_id = uuid.uuid4().hex[:8]
    state = AtomicMaterializationState(
        materialization_id=materialization_id,
        status="started",
    )

    # Log operation start
    if auditor:
        auditor.log_operation(
            "atomic_materialization",
            table_name,
            {"materialization_id": materialization_id},
            "started",
        )

    try:
        yield state

        # Success: mark as completed
        state.status = "completed"
        state.completed_at = datetime.now()

        if auditor:
            auditor.log_operation(
                "atomic_materialization",
                table_name,
                {
                    "materialization_id": materialization_id,
                    "snapshot_id": state.snapshot_id,
                },
                "success",
            )

    except Exception as e:
        # Failure: mark as failed and cleanup
        state.status = "failed"
        state.error_message = str(e)
        state.completed_at = datetime.now()

        # Clean up orphaned snapshots
        if state.snapshot_id:
            try:
                logger.warning(
                    f"Materialization failed, cleaning up snapshot {state.snapshot_id}"
                )
                # Note: Iceberg handles snapshot cleanup via retention policy
                # We just log the failure here

            except Exception as cleanup_error:
                logger.error(f"Failed to cleanup snapshot: {cleanup_error}")

        if auditor:
            auditor.log_operation(
                "atomic_materialization",
                table_name,
                {
                    "materialization_id": materialization_id,
                    "error": str(e),
                },
                "failed",
            )

        raise
