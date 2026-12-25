"""
Base executor interface for Seeknal workflow node execution.

This module defines the abstract interface that all node executors must implement.
It provides the execution result contract, error handling patterns, and the
executor registry for routing node types to their executors.

Design Decisions:
- Executors are CLASSES (not functions) to enable stateful execution contexts
- Each executor handles one node type (source, transform, feature_group, etc.)
- Executors return a standardized ExecutorResult with timing, row counts, status
- Registry pattern enables dynamic executor discovery and registration
- Dry-run mode is handled at the base class level for consistency
- Execution contexts (DuckDB, Spark, external APIs) are passed via ExecutionContext

Key Components:
- BaseExecutor: Abstract base class defining the execution interface
- ExecutorResult: Standardized result dataclass with execution metadata
- ExecutorRegistry: Central registry for routing node types to executors
- ExecutionContext: Encapsulates execution environment (databases, configs, etc.)
- ExecutorError: Base exception for all executor-related errors
"""

from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional, Type, Union

import typer

from seeknal.dag.manifest import Node, NodeType

logger = logging.getLogger(__name__)


class ExecutionStatus(Enum):
    """Status of node execution.

    Maps to workflow.runner.ExecutionStatus for consistency,
    but defined here to keep executors independent.
    """
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CACHED = "cached"
    SKIPPED = "skipped"


@dataclass(slots=True)
class ExecutorResult:
    """
    Standardized result of node execution.

    All executors must return this result type to ensure
    consistent reporting and state management across the system.

    Attributes:
        node_id: ID of the executed node
        status: Execution status from ExecutionStatus enum
        duration_seconds: Time taken to execute (in seconds)
        row_count: Number of rows processed/output (0 if not applicable)
        output_path: Optional path to output data (if materialized)
        error_message: Error message if status is FAILED
        metadata: Additional executor-specific metadata (metrics, warnings, etc.)
        is_dry_run: Whether this was a dry-run execution
        created_at: ISO timestamp of execution completion
        output_log: Optional untruncated subprocess output for log files (not persisted to state)

    Example:
        >>> result = ExecutorResult(
        ...     node_id="transform.clean_users",
        ...     status=ExecutionStatus.SUCCESS,
        ...     duration_seconds=1.5,
        ...     row_count=1000,
        ...     metadata={"engine": "duckdb"}
        ... )
        >>> result.is_success()
        True
    """
    node_id: str
    status: ExecutionStatus
    duration_seconds: float = 0.0
    row_count: int = 0
    output_path: Optional[Path] = None
    error_message: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    is_dry_run: bool = False
    created_at: str = field(
        default_factory=lambda: time.time()
    )
    output_log: Optional[str] = None

    def is_success(self) -> bool:
        """Check if execution was successful."""
        return self.status == ExecutionStatus.SUCCESS

    def is_failed(self) -> bool:
        """Check if execution failed."""
        return self.status == ExecutionStatus.FAILED

    def is_cached(self) -> bool:
        """Check if result was from cache."""
        return self.status == ExecutionStatus.CACHED

    def is_skipped(self) -> bool:
        """Check if execution was skipped."""
        return self.status == ExecutionStatus.SKIPPED

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization.

        Used by runner.py for state persistence and reporting.
        """
        return {
            "node_id": self.node_id,
            "status": self.status.value,
            "duration_seconds": self.duration_seconds,
            "row_count": self.row_count,
            "output_path": str(self.output_path) if self.output_path else None,
            "error_message": self.error_message,
            "metadata": self.metadata,
            "is_dry_run": self.is_dry_run,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ExecutorResult":
        """Create from dictionary for JSON deserialization."""
        output_path = data.get("output_path")
        return cls(
            node_id=data["node_id"],
            status=ExecutionStatus(data["status"]),
            duration_seconds=data.get("duration_seconds", 0.0),
            row_count=data.get("row_count", 0),
            output_path=Path(output_path) if output_path else None,
            error_message=data.get("error_message"),
            metadata=data.get("metadata", {}),
            is_dry_run=data.get("is_dry_run", False),
            created_at=data.get("created_at", time.time()),
        )


@dataclass(slots=True)
class ExecutionContext:
    """
    Encapsulates the execution environment for node execution.

    This context is passed to all executors and provides access to:
    - Database connections (DuckDB, Spark)
    - File system paths
    - Configuration and parameters
    - State and caching interfaces

    Attributes:
        project_name: Name of the current project
        workspace_path: Path to the workspace directory
        target_path: Path to the target/build directory
        state_dir: Path to the state storage directory
        duckdb_connection: Optional DuckDB connection (if using DuckDB)
        spark_session: Optional Spark session (if using Spark)
        config: Additional configuration dictionary
        dry_run: Whether running in dry-run mode
        verbose: Whether to enable verbose output
        params: Resolved parameters from YAML (with {{ }} expressions)

    Example:
        >>> context = ExecutionContext(
        ...     project_name="my_project",
        ...     workspace_path=Path("~/seeknal"),
        ...     target_path=Path("target"),
        ...     dry_run=False
        ... )
    """
    project_name: str
    workspace_path: Path
    target_path: Path
    state_dir: Path = field(default_factory=lambda: Path("target/state"))
    duckdb_connection: Optional[Any] = None  # duckdb.DuckDBPyConnection
    spark_session: Optional[Any] = None  # pyspark.sql.SparkSession
    config: Dict[str, Any] = field(default_factory=dict)
    dry_run: bool = False
    verbose: bool = False
    materialize_enabled: Optional[bool] = None  # None=use node config
    params: Dict[str, Any] = field(default_factory=dict)  # Resolved parameters
    common_config: Optional[Dict[str, str]] = None  # Flat common config dict
    profile_path: Optional[Path] = None  # Path to profiles.yml for source_defaults
    env_name: Optional[str] = None  # Environment name for namespace prefixing

    def get_duckdb_connection(self):
        """Get or create DuckDB connection."""
        if self.duckdb_connection is None:
            import duckdb

            from seeknal.utils.duckdb_compat import avoid_stale_file_reads

            self.duckdb_connection = duckdb.connect(":memory:")
            avoid_stale_file_reads(self.duckdb_connection)
        return self.duckdb_connection

    def get_spark_session(self):
        """Get or create Spark session."""
        if self.spark_session is None:
            from pyspark.sql import SparkSession
            self.spark_session = SparkSession.builder.getOrCreate()
        return self.spark_session

    def get_output_path(self, node: Node) -> Path:
        """Get output path for a node's results."""
        return self.target_path / node.node_type.value / node.name

    def get_cache_path(self, node: Node) -> Path:
        """Get cache path for a node's results.

        Uses target/cache/{kind}/{node_name}.parquet structure.
        """
        cache_dir = self.target_path / "cache" / node.node_type.value
        cache_dir.mkdir(parents=True, exist_ok=True)
        return cache_dir / f"{node.name}.parquet"


class ExecutorError(Exception):
    """Base exception for all executor-related errors.

    Subclasses provide more specific error types:
    - ExecutorNotFoundError: No executor registered for a node type
    - ExecutorExecutionError: Error during node execution
    - ExecutorValidationError: Node configuration validation failed
    """
    pass


class ExecutorNotFoundError(ExecutorError):
    """Raised when no executor is registered for a node type."""

    def __init__(self, node_type: NodeType):
        self.node_type = node_type
        super().__init__(f"No executor registered for node type: {node_type.value}")


class ExecutorExecutionError(ExecutorError):
    """Raised when node execution fails."""

    def __init__(self, node_id: str, message: str, cause: Optional[Exception] = None):
        self.node_id = node_id
        self.cause = cause
        super().__init__(f"Execution failed for {node_id}: {message}")


class ExecutorValidationError(ExecutorError):
    """Raised when node configuration validation fails."""

    def __init__(self, node_id: str, message: str):
        self.node_id = node_id
        super().__init__(f"Validation failed for {node_id}: {message}")


def stored_result_candidates(target_path: Path, kind: str, name: str) -> List[Path]:
    """Return where the step ``kind.name`` stores its result, in order of preference."""
    if kind == "aggregation":  # the only place where aggregations store their result
        return [target_path / kind / name / "result.parquet"]
    return [
        target_path / "intermediate" / f"{kind}_{name}.parquet",
        target_path / "cache" / kind / f"{name}.parquet",
    ]


def has_stored_result(target_path: Path, kind: str, name: str) -> bool:
    """Return whether the step ``kind.name`` has a stored result from an earlier run."""
    if kind == "model":  # a trained model is saved as models/<name>_<algorithm>_<time>.pkl
        import re

        from seeknal.workflow.executors.model_executor import ALGORITHM_REGISTRY

        algorithms = "|".join(re.escape(a) for a in ALGORITHM_REGISTRY)
        saved = re.compile(rf"{re.escape(name)}_(?:{algorithms})_\d+\.pkl")
        folder = target_path / "models"
        return folder.is_dir() and any(saved.fullmatch(p.name) for p in folder.iterdir())
    return any(p.exists() for p in stored_result_candidates(target_path, kind, name))


class BaseExecutor(ABC):
    """
    Abstract base class for all node executors.

    Each node type (source, transform, feature_group, etc.) has its own
    executor subclass that implements the execute() method.

    Design Rationale:
    - Class-based (not function) to enable stateful execution contexts
    - Supports dependency injection via ExecutionContext
    - Provides hooks for validation, pre/post execution
    - Handles dry-run mode consistently at base class level

    Lifecycle:
        1. validate() - Validate node configuration
        2. pre_execute() - Setup (connections, paths, etc.)
        3. execute() - Main execution logic (implemented by subclasses)
        4. post_execute() - Cleanup and result finalization

    Attributes:
        node_type: The NodeType this executor handles
        node: The node being executed
        context: The execution context (databases, paths, config, etc.)

    Example:
        >>> class MyExecutor(BaseExecutor):
        ...     @property
        ...     def node_type(self) -> NodeType:
        ...         return NodeType.TRANSFORM
        ...
        ...     def execute(self) -> ExecutorResult:
        ...         # Implementation here
        ...         return ExecutorResult(...)
    """

    def __init__(self, node: Node, context: ExecutionContext):
        """Initialize the executor.

        Args:
            node: The node to execute
            context: The execution context
        """
        self.node = node
        self.context = context

    @property
    @abstractmethod
    def node_type(self) -> NodeType:
        """
        Return the NodeType this executor handles.

        Used by the registry to route nodes to executors.

        Returns:
            NodeType enum value

        Example:
            >>> @property
            >>> def node_type(self) -> NodeType:
            ...     return NodeType.TRANSFORM
        """
        pass

    def validate(self) -> None:
        """
        Validate the node configuration before execution.

        Implementations should check that required fields are present
        and valid. Raise ExecutorValidationError if validation fails.

        This method is called before execute() and can be overridden
        to provide custom validation logic.

        Raises:
            ExecutorValidationError: If node configuration is invalid

        Example:
            >>> def validate(self) -> None:
            ...     if "transform" not in self.node.config:
            ...         raise ExecutorValidationError(
            ...             self.node.id,
            ...             "Missing required 'transform' field"
            ...         )
        """
        pass

    def pre_execute(self) -> None:
        """
        Perform setup before node execution.

        Implementations can use this to:
        - Create database connections
        - Prepare output directories
        - Load dependencies

        This method is called after validate() and before execute().

        Example:
            >>> def pre_execute(self) -> None:
            ...     output_path = self.context.get_output_path(self.node)
            ...     output_path.mkdir(parents=True, exist_ok=True)
        """
        pass

    def _load_views_from_inputs(self, conn) -> None:
        """Load the stored results of inputs that did not run now as DuckDB views."""
        inputs = self.node.config.get("inputs", [])
        if not inputs:
            return
        if isinstance(inputs, dict):
            inputs = inputs.values()

        for inp in inputs:
            if isinstance(inp, dict):
                ref = inp.get("ref", "")
            elif isinstance(inp, str):
                ref = inp
            else:
                continue

            if not ref:
                continue
            ref = ref.removeprefix("ref:")

            # Check if view exists in DuckDB
            try:
                conn.execute(f"SELECT 1 FROM {ref} LIMIT 0")
            except Exception:
                # View doesn't exist - try to load from cache
                parts = ref.split(".")
                if len(parts) == 2:
                    kind, name = parts
                    cache_path = self._stored_result_path(kind, name)
                    if cache_path is not None:
                        escaped_path = str(cache_path).replace("'", "''")
                        try:
                            # Register schema-qualified ("source"."name") so a
                            # transform's `FROM source.name` resolves. A quoted
                            # literal view "source.name" would NOT — DuckDB
                            # parses the unquoted reference as schema.table.
                            # This also matches the existence check above
                            # (`SELECT 1 FROM {ref}`), which is schema-qualified.
                            conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{kind}"')
                            conn.execute(
                                f'CREATE OR REPLACE VIEW "{kind}"."{name}" AS '
                                f"SELECT * FROM read_parquet('{escaped_path}')"
                            )
                            logger.info(f"Loaded cached view: {ref} from {cache_path}")
                        except Exception as e:
                            logger.warning(f"Failed to load cache for {ref}: {e}")

    @abstractmethod
    def execute(self) -> ExecutorResult:
        """
        Execute the node and return the result.

        This is the main execution method that must be implemented
        by all executor subclasses. It should:
        1. Perform the node's core logic (data processing, validation, etc.)
        2. Measure execution time
        3. Return an ExecutorResult with status, timing, and metadata

        The method should respect context.dry_run - if True, it should
        validate and plan execution but not make changes.

        Returns:
            ExecutorResult with execution outcome

        Raises:
            ExecutorExecutionError: If execution fails

        Example:
            >>> def execute(self) -> ExecutorResult:
            ...     start = time.time()
            ...
            ...     try:
            ...         if self.context.dry_run:
            ...             return ExecutorResult(
            ...                 node_id=self.node.id,
            ...                 status=ExecutionStatus.SUCCESS,
            ...                 duration_seconds=0.0,
            ...                 is_dry_run=True
            ...             )
            ...
            ...         # Actual execution logic
            ...         row_count = self._process_data()
            ...
            ...         return ExecutorResult(
            ...             node_id=self.node.id,
            ...             status=ExecutionStatus.SUCCESS,
            ...             duration_seconds=time.time() - start,
            ...             row_count=row_count
            ...         )
            ...     except Exception as e:
            ...         raise ExecutorExecutionError(self.node.id, str(e), e)
        """
        pass

    def post_execute(self, result: ExecutorResult) -> ExecutorResult:
        """
        Perform cleanup after node execution.

        The step's ``audits:`` are checked before this, by ``run()``.

        Args:
            result: The result from execute()

        Returns:
            Possibly modified ExecutorResult
        """
        return result

    def _stored_result_candidates(self, kind: str, name: str) -> List[Path]:
        """Return where the step ``kind.name`` stores its result, in order of preference."""
        return stored_result_candidates(self.context.target_path, kind, name)

    def _stored_result_path(self, kind: str, name: str) -> Optional[Path]:
        """Return the stored result file of the step ``kind.name``, if there is one."""
        return next((p for p in self._stored_result_candidates(kind, name) if p.exists()), None)

    def _stored_result_files(self) -> Dict[Path, tuple]:
        """Return this step's stored result files with what identifies each version."""
        files = {}
        for path in self._stored_result_candidates(self.node.node_type.value, self.node.name):
            try:
                st = path.stat()
            except OSError:
                continue
            files[path] = (st.st_mtime_ns, st.st_size, st.st_ino)
        return files

    def _run_audits(self, result: ExecutorResult, before: Dict[Path, tuple]) -> ExecutorResult:
        """Check the step's ``audits:`` against the result of this run.

        A failing ``severity: error`` audit, or an audit that cannot run,
        fails the step. A failing ``severity: warn`` audit prints a warning.
        """
        if not self.node.config.get("audits") or not result.is_success() or result.is_dry_run:
            return result
        from seeknal.utils.sql_names import quote_identifier, quote_literal
        from seeknal.workflow.audits import AuditRunner, parse_audits

        # A cursor keeps the audit view apart from other steps on the same database.
        cursor = None
        try:
            audits = parse_audits(self.node.config)
            kind, name = self.node.node_type.value, self.node.name
            cursor = self.context.get_duckdb_connection().cursor()
            # Prefer the file this run wrote (one that is new or changed since
            # before the step): a source's view may read live data, and a file
            # from an earlier run is not this result.
            written = [p for p, key in self._stored_result_files().items() if before.get(p) != key]
            if written:
                relation = f"read_parquet({quote_literal(written[0])})"
            else:
                relation = f"{quote_identifier(kind)}.{quote_identifier(name)}"
                try:
                    cursor.execute(f"SELECT 1 FROM {relation} LIMIT 0")
                except Exception:
                    raise ValueError("the step has no result to audit") from None
            cursor.execute(f"CREATE OR REPLACE TEMP VIEW __audit_target AS SELECT * FROM {relation}")
            audit_results = AuditRunner(cursor).run_audits(audits, "__audit_target")
        except Exception as e:
            result.status = ExecutionStatus.FAILED
            result.error_message = f"Audits could not run: {e}"
            return result
        finally:
            if cursor is not None:
                cursor.close()

        result.metadata["audits"] = [r.to_dict() for r in audit_results]
        for ar in audit_results:
            if ar.passed:
                continue
            if ar.errored or ar.severity == "error":
                result.status = ExecutionStatus.FAILED
                result.error_message = f"Audit failed: {ar.audit_type} - {ar.message}"
                break
            message = f"Audit warning: {self.node.id}: {ar.audit_type} - {ar.message}"
            result.metadata.setdefault("warnings", []).append(message)
            typer.secho(f"  {message}", fg=typer.colors.YELLOW)
        return result

    def run(self) -> ExecutorResult:
        """
        Execute the node with full lifecycle (validate -> pre -> execute -> post).

        This is the main entry point called by the runner. It orchestrates
        the complete execution lifecycle and handles errors consistently.

        Returns:
            ExecutorResult with execution outcome

        Raises:
            ExecutorValidationError: If validation fails
            ExecutorExecutionError: If execution fails

        Example:
            >>> executor = MyExecutor(node, context)
            >>> result = executor.run()
            >>> if result.is_success():
            ...     print(f"Success: {result.row_count} rows")
        """
        # Validate
        try:
            self.validate()
        except ExecutorValidationError:
            raise
        except Exception as e:
            raise ExecutorValidationError(
                self.node.id,
                f"Validation error: {str(e)}"
            ) from e

        # Governed node start check
        from seeknal.runtime.catalog_io import get_catalog_io
        from seeknal.runtime.controller_client import NodeNotAuthorized, RunRevoked

        catalog_io = get_catalog_io()
        node_name = getattr(self.node, "qualified_name", None) or getattr(self.node, "id", str(self.node))
        if catalog_io is not None:
            try:
                catalog_io.node_start(node_name)
            except (RunRevoked, NodeNotAuthorized) as exc:
                return ExecutorResult(
                    node_id=self.node.id,
                    status=ExecutionStatus.FAILED,
                    error_message=str(exc),
                    metadata={"error": str(exc), "governed_stop": True},
                )
            try:
                catalog_io.emit_node_event("START", node_name)
            except Exception:
                pass

        # Pre-execution setup
        try:
            self.pre_execute()
        except Exception as e:
            if catalog_io is not None:
                try:
                    catalog_io.emit_node_event("FAIL", node_name, error=e)
                except Exception:
                    pass
            raise ExecutorExecutionError(
                self.node.id,
                f"Pre-execution setup failed: {str(e)}",
                e
            ) from e

        # Main execution
        audit_files_before = self._stored_result_files() if self.node.config.get("audits") else {}
        start_time = time.time()
        try:
            result = self.execute()

            # Ensure duration is set
            if result.duration_seconds == 0.0:
                result.duration_seconds = time.time() - start_time

            # Set dry_run flag if not already set
            if not result.is_dry_run:
                result.is_dry_run = self.context.dry_run

        except ExecutorExecutionError as e:
            if catalog_io is not None:
                try:
                    catalog_io.emit_node_event("FAIL", node_name, error=e)
                except Exception:
                    pass
            raise
        except Exception as e:
            if catalog_io is not None:
                try:
                    catalog_io.emit_node_event("FAIL", node_name, error=e)
                except Exception:
                    pass
            raise ExecutorExecutionError(
                self.node.id,
                f"Execution failed: {str(e)}",
                e
            ) from e

        # Audits come before post_execute, which writes to external targets
        # such as PostgreSQL or Iceberg only when the step succeeded.
        result = self._run_audits(result, audit_files_before)

        # Post-execution cleanup
        try:
            result = self.post_execute(result)
        except Exception as e:
            # Log warning but don't fail execution
            if self.context.verbose:
                import warnings
                warnings.warn(f"Post-execution cleanup failed: {str(e)}")

        self._apply_materialization_status(result)

        if catalog_io is not None:
            if result.status == ExecutionStatus.FAILED or result.is_failed():
                try:
                    catalog_io.emit_node_event(
                        "FAIL",
                        node_name,
                        error=result.error_message or "Node execution failed",
                    )
                except Exception:
                    pass
            else:
                schema = self._extract_lineage_schema(result)
                snapshot_ids = self._extract_lineage_snapshot_ids(result, catalog_io, node_name)
                sql = self._extract_lineage_sql()
                input_refs = getattr(self.node, "config", {}).get("inputs") if hasattr(self.node, "config") else None
                try:
                    catalog_io.emit_node_event(
                        "COMPLETE",
                        node_name,
                        schema=schema,
                        snapshot_ids=snapshot_ids,
                        sql=sql,
                        input_refs=input_refs,
                    )
                except Exception:
                    pass

        return result

    @staticmethod
    def _apply_materialization_status(result: ExecutorResult) -> ExecutorResult:
        """Flip *result* to FAILED when a required materialization target failed."""
        from seeknal.workflow.materialization.dispatcher import scrub_secrets

        materialization = result.metadata.get("materialization")
        if (
            isinstance(materialization, dict) and materialization.get("required_failed")
        ) or result.metadata.get("required_materialization_failed"):
            result.status = ExecutionStatus.FAILED
            results_list = (
                materialization.get("results", [])
                if isinstance(materialization, dict)
                else []
            )
            failed_required = [
                item
                for item in results_list
                if isinstance(item, dict)
                and not item.get("success", True)
                and item.get("required", True)
            ]
            if not failed_required and isinstance(results_list, list):
                failed_required = [
                    item
                    for item in results_list
                    if isinstance(item, dict) and not item.get("success", True)
                ]

            if failed_required:
                types_in_order: list[str] = []
                details: list[str] = []
                for item in failed_required:
                    t_type = str(item.get("type") or "iceberg")
                    if t_type not in types_in_order:
                        types_in_order.append(t_type)
                    t_label = str(item.get("target") or t_type)
                    f_cat = item.get("failure_category") or (
                        "preflight_failed" if t_type == "iceberg" else "write_failed"
                    )
                    err_text = scrub_secrets(str(item.get("error") or "Materialization failed"))
                    details.append(f"{t_label} (failure_category={f_cat}): {err_text}")

                if len(types_in_order) == 1:
                    only_type = types_in_order[0]
                    type_display = "Iceberg" if only_type == "iceberg" else only_type
                    result.error_message = (
                        f"Required {type_display} materialization failed: "
                        + "; ".join(details)
                    )
                else:
                    types_str = ", ".join(types_in_order)
                    result.error_message = (
                        f"Required materialization failed ({types_str}): "
                        + "; ".join(details)
                    )
            else:
                f_cat = (
                    materialization.get("failure_category")
                    if isinstance(materialization, dict)
                    else None
                ) or result.metadata.get("failure_category")
                raw_err = (
                    materialization.get("error")
                    if isinstance(materialization, dict)
                    else None
                )
                cat_suffix = f" (failure_category={f_cat})" if f_cat else ""
                err_suffix = f": {scrub_secrets(str(raw_err))}" if raw_err else ""
                result.error_message = (
                    f"Required Iceberg materialization failed{cat_suffix}{err_suffix}; "
                    "inspect materialization results"
                )
        return result

    def _extract_lineage_schema(self, result: ExecutorResult) -> Any:
        """Extract output schema from executor result or node."""
        raw_cols = None
        if isinstance(result.metadata, dict):
            raw_cols = result.metadata.get("columns") or result.metadata.get("schema")
        if raw_cols is None and hasattr(result, "columns"):
            raw_cols = getattr(result, "columns")
        if raw_cols is None and getattr(self.node, "columns", None):
            raw_cols = self.node.columns
        if raw_cols is None:
            return None
        if isinstance(raw_cols, dict):
            return raw_cols
        if isinstance(raw_cols, (list, tuple)):
            normalized = []
            for item in raw_cols:
                if isinstance(item, str):
                    entry = {"name": item}
                    if getattr(self.node, "columns", None) and item in self.node.columns:
                        entry["type"] = self.node.columns[item]
                    normalized.append(entry)
                else:
                    normalized.append(item)
            return normalized
        return raw_cols

    def _extract_lineage_snapshot_ids(
        self,
        result: ExecutorResult,
        catalog_io: Any,
        node_name: str,
    ) -> dict[str, Any] | None:
        """Extract Iceberg snapshot IDs from executor result and materializations."""
        from seeknal.workflow.materialization.dispatcher import iceberg_commit_requires_reconciliation

        meta = result.metadata or {}
        snapshot_ids: dict[str, Any] = {}

        # 1. Direct snapshot_ids in metadata
        if isinstance(meta.get("snapshot_ids"), dict):
            snapshot_ids.update(meta["snapshot_ids"])

        # 2. Source node iceberg_snapshot_id
        if meta.get("iceberg_snapshot_id") and meta["iceberg_snapshot_id"] != "unknown":
            snap_val = meta["iceberg_snapshot_id"]
            tbl = meta.get("iceberg_table_ref") or (
                getattr(self.node, "config", {}).get("table") if hasattr(self.node, "config") else None
            )
            if not tbl and hasattr(catalog_io, "ctx") and getattr(catalog_io.ctx, "plan", None):
                for pn in catalog_io.ctx.plan.nodes:
                    if pn.id == node_name:
                        tbl = pn.reads[0] if pn.reads else (pn.writes[0] if pn.writes else None)
                        break
            if tbl:
                snapshot_ids[tbl] = snap_val

        # 3. Materialization result
        if not iceberg_commit_requires_reconciliation(meta):
            mat = meta.get("materialization")
            if mat:
                res_list = getattr(mat, "results", None) or (mat.get("results") if isinstance(mat, dict) else None)
                if isinstance(res_list, list):
                    for idx, item in enumerate(res_list):
                        if isinstance(item, dict) and item.get("success"):
                            wr = item.get("write_result")
                            snap = getattr(wr, "snapshot_id", None) or (
                                wr.get("snapshot_id") if isinstance(wr, dict) else None
                            ) or item.get("snapshot_id")
                            if snap and snap != "unknown":
                                tbl = item.get("table") or (
                                    wr.get("table") if isinstance(wr, dict) else getattr(wr, "table", None)
                                )
                                if not tbl:
                                    mat_targets = getattr(self.node, "config", {}).get("materializations", [])
                                    if idx < len(mat_targets):
                                        tbl = mat_targets[idx].get("table")
                                if not tbl:
                                    tbl = getattr(self.node, "config", {}).get("materialization", {}).get("table")
                                if not tbl and hasattr(catalog_io, "ctx") and getattr(catalog_io.ctx, "plan", None):
                                    for pn in catalog_io.ctx.plan.nodes:
                                        if pn.id == node_name and pn.writes and idx < len(pn.writes):
                                            tbl = pn.writes[idx]
                                            break
                                if tbl:
                                    snapshot_ids[tbl] = snap
                elif isinstance(mat, dict) and mat.get("success"):
                    tbl = mat.get("table") or mat.get("iceberg_table")
                    wr = mat.get("write_result")
                    snap = mat.get("snapshot_id") or (
                        wr.get("snapshot_id") if isinstance(wr, dict) else getattr(wr, "snapshot_id", None)
                    )
                    if tbl and snap and snap != "unknown":
                        snapshot_ids[tbl] = snap

        return snapshot_ids if snapshot_ids else None

    def _extract_lineage_sql(self) -> str | None:
        """Extract transform SQL for column lineage if available."""
        is_transform = (
            getattr(self.node, "node_type", None) == NodeType.TRANSFORM
            or getattr(getattr(self.node, "node_type", None), "value", None) == "transform"
            or str(getattr(self.node, "id", "")).startswith("transform.")
        )
        if is_transform and hasattr(self.node, "config") and isinstance(self.node.config, dict):
            sql = self.node.config.get("sql") or self.node.config.get("transform")
            if isinstance(sql, str) and sql.strip():
                return sql
        return None


class ExecutorRegistry:
    """
    Central registry for node type executors.

    The registry maps NodeTypes to executor classes, enabling the runner
    to dynamically route nodes to their appropriate executors.

    Design Pattern:
    - Singleton-like registry (global instance)
    - Decorator-based registration (@register_executor)
    - Automatic discovery via __init_subclass__ hook

    Example:
        >>> # Register an executor
        >>> registry = ExecutorRegistry.get_instance()
        >>> registry.register(MyExecutor)
        >>>
        >>> # Get executor for a node
        >>> executor_cls = registry.get_executor(NodeType.TRANSFORM)
        >>> executor = executor_cls(node, context)
        >>> result = executor.run()
    """

    _instance: Optional[ExecutorRegistry] = None
    _executors: Dict[NodeType, Type[BaseExecutor]] = {}

    def __new__(cls) -> "ExecutorRegistry":
        """Singleton pattern to ensure only one registry exists."""
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    @classmethod
    def get_instance(cls) -> "ExecutorRegistry":
        """Get the global registry instance."""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def register(self, executor_cls: Type[BaseExecutor]) -> None:
        """
        Register an executor class for its node type.

        Args:
            executor_cls: Executor class to register

        Raises:
            ValueError: If executor already registered for this node type

        Example:
            >>> registry = ExecutorRegistry.get_instance()
            >>> registry.register(TransformExecutor)
        """
        # Create a temporary instance to get node_type
        # We need a temporary node and context for this
        # This is a bit awkward - alternative is to make node_type a class attribute
        # See register_executor() decorator for cleaner approach

        # For now, use class-level attribute if defined
        if hasattr(executor_cls, '_node_type'):
            node_type = executor_cls._node_type
        else:
            raise ValueError(
                f"Executor class {executor_cls.__name__} must define "
                "'_node_type' class attribute or override node_type property"
            )

        if node_type in self._executors:
            raise ValueError(
                f"Executor already registered for {node_type.value}: "
                f"{self._executors[node_type].__name__}"
            )

        self._executors[node_type] = executor_cls

    def get_executor(self, node_type: NodeType) -> Type[BaseExecutor]:
        """
        Get executor class for a node type.

        Args:
            node_type: NodeType to get executor for

        Returns:
            Executor class

        Raises:
            ExecutorNotFoundError: If no executor registered for this type

        Example:
            >>> registry = ExecutorRegistry.get_instance()
            >>> executor_cls = registry.get_executor(NodeType.TRANSFORM)
        """
        if node_type not in self._executors:
            raise ExecutorNotFoundError(node_type)

        return self._executors[node_type]

    def create_executor(
        self,
        node: Node,
        context: ExecutionContext
    ) -> BaseExecutor:
        """
        Create executor instance for a node.

        Args:
            node: Node to create executor for
            context: Execution context

        Returns:
            Executor instance

        Raises:
            ExecutorNotFoundError: If no executor registered for this type

        Example:
            >>> registry = ExecutorRegistry.get_instance()
            >>> executor = registry.create_executor(node, context)
            >>> result = executor.run()
        """
        executor_cls = self.get_executor(node.node_type)
        return executor_cls(node, context)

    def list_registered(self) -> List[NodeType]:
        """
        List all registered node types.

        Returns:
            List of registered NodeTypes

        Example:
            >>> registry = ExecutorRegistry.get_instance()
            >>> for node_type in registry.list_registered():
            ...     print(node_type.value)
        """
        return list(self._executors.keys())

    def clear(self) -> None:
        """Clear all registered executors (mainly for testing)."""
        self._executors.clear()


def register_executor(node_type: NodeType):
    """
    Decorator to register an executor class.

    This decorator sets the _node_type class attribute and registers
    the executor with the global registry.

    Example:
        >>> @register_executor(NodeType.TRANSFORM)
        >>> class TransformExecutor(BaseExecutor):
        ...     def execute(self) -> ExecutorResult:
        ...         # Implementation
        ...         pass
    """
    def decorator(executor_cls: Type[BaseExecutor]) -> Type[BaseExecutor]:
        # Set class attribute
        executor_cls._node_type = node_type

        # Register with global registry
        registry = ExecutorRegistry.get_instance()
        registry.register(executor_cls)

        return executor_cls

    return decorator


# Convenience function for getting executor instance
def get_executor(node: Node, context: ExecutionContext) -> BaseExecutor:
    """
    Get executor instance for a node.

    This is a convenience function that wraps the registry.

    Args:
        node: Node to get executor for
        context: Execution context

    Returns:
        Executor instance

    Raises:
        ExecutorNotFoundError: If no executor registered for this type

    Example:
        >>> executor = get_executor(node, context)
        >>> result = executor.run()
    """
    registry = ExecutorRegistry.get_instance()
    return registry.create_executor(node, context)
