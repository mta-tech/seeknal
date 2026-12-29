"""
Main orchestrator for DAG execution.

This module provides the core workflow runner that:
- Initializes DAG, state, and executors
- Determines nodes to run (changed + downstream or --full)
- Executes in topological order
- Handles errors (--continue-on-error, --retry)
- Reports progress and collects results
"""

import logging
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

logger = logging.getLogger(__name__)

from seeknal.ui.output import echo_success as _echo_success, echo_error as _echo_error, echo_info as _echo_info, echo_warning as _echo_warning
from seeknal.dag.manifest import Manifest, Node, NodeType  # ty: ignore[unresolved-import]
from seeknal.dag.diff import ManifestDiff  # ty: ignore[unresolved-import]
from seeknal.workflow.state import (  # ty: ignore[unresolved-import]
    RunState, NodeStatus, NodeFingerprint,
    load_state, save_state, update_node_state,
    compute_node_fingerprint, compute_dag_fingerprints,
    calculate_node_hash, find_downstream_nodes, include_missing_upstream,
)

# TYPE_CHECKING import to avoid circular deps at runtime
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from seeknal.workflow.executors.base import ExecutionContext  # ty: ignore[unresolved-import]


class ExecutionStatus(Enum):
    """Status of a node execution."""
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CACHED = "cached"
    SKIPPED = "skipped"


@dataclass(slots=True)
class NodeResult:
    """Result of executing a single node."""
    node_id: str
    status: ExecutionStatus
    duration: float = 0.0
    row_count: int = 0
    error_message: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "node_id": self.node_id,
            "status": self.status.value,
            "duration": self.duration,
            "row_count": self.row_count,
            "error_message": self.error_message,
            "metadata": self.metadata,
        }


@dataclass
class ExecutionSummary:
    """Summary of DAG execution."""
    total_nodes: int = 0
    changed_nodes: int = 0
    cached_nodes: int = 0
    successful_nodes: int = 0
    failed_nodes: int = 0
    skipped_nodes: int = 0
    total_duration: float = 0.0
    results: List[NodeResult] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "total_nodes": self.total_nodes,
            "changed_nodes": self.changed_nodes,
            "cached_nodes": self.cached_nodes,
            "successful_nodes": self.successful_nodes,
            "failed_nodes": self.failed_nodes,
            "skipped_nodes": self.skipped_nodes,
            "total_duration": self.total_duration,
            "results": [r.to_dict() for r in self.results],
        }



def is_governed_stop(result: Any) -> bool:
    """True when a governed run refused to start a step (revoked or not authorized)."""
    metadata = getattr(result, "metadata", None)
    return isinstance(metadata, dict) and metadata.get("governed_stop") is True


def flush_governed_lineage() -> None:
    """Flush buffered lineage events and log statistics at end of governed run."""
    from seeknal.runtime.catalog_io import get_catalog_io

    catalog_io = get_catalog_io()
    if catalog_io is not None:
        try:
            catalog_io.lineage_emitter.flush()
            stats = catalog_io.lineage_emitter.stats()
            logger.info("Lineage delivery stats: %s", stats)
            buffered = stats.get("buffered", 0) if isinstance(stats, dict) else 0
            if buffered > 0:
                logger.warning("Lineage events remain buffered after flush: %d", buffered)
                _echo_warning(f"Lineage events remain buffered after flush: {buffered}")
        except Exception as exc:
            logger.warning("Failed to flush lineage emitter: %s", exc)


def refused_reads(manifest: Any) -> Dict[str, str]:
    """Why a local run may not run some nodes: node ID -> message.

    These are the Iceberg sources that ``seeknal run`` refuses and every node that reads
    one, directly or later. Their stored results do not count as readable copies.
    """
    from seeknal.integrations.atlas_config import iceberg_source_catalog, refusal_wording
    from seeknal.integrations.atlas_governance import local_read_refused

    refused: Dict[str, str] = {}
    for source_id, source in manifest.nodes.items():
        if source.node_type != NodeType.SOURCE:
            continue
        catalog = iceberg_source_catalog(source.config or {})
        if catalog is None or not local_read_refused(catalog):
            continue
        reason, way_out = refusal_wording()
        may_be = f"{source_id} may be an Atlas table, which a local run cannot read {reason}"
        refused[source_id] = f"{may_be}. {way_out}"
        todo = [source_id]
        while todo:
            for node_id in manifest.get_downstream_nodes(todo.pop()):
                if node_id not in refused:
                    refused[node_id] = (
                        f"{may_be}, so {node_id} does not use its stored copy. {way_out}"
                    )
                    todo.append(node_id)
    return refused


def nodes_to_consolidate(manifest: Any) -> Dict[str, Any]:
    """The nodes whose stored results may go into the entity views: all but ``refused_reads``."""
    refused = refused_reads(manifest)
    for node_id, message in refused.items():
        if node_id.startswith("feature_group."):
            logger.warning(message)
    return {node_id: node for node_id, node in manifest.nodes.items() if node_id not in refused}


class DAGRunner:
    """
    Main orchestrator for DAG execution.

    Features:
    - Topological order execution
    - Change detection via manifest diff
    - State management for caching
    - Error handling with continue/retry
    - Progress reporting
    """

    def __init__(
        self,
        manifest: Manifest,
        old_manifest: Optional[Manifest] = None,
        target_path: Optional[Path] = None,
        exec_context: Optional["ExecutionContext"] = None,
    ):
        """Initialize the runner.

        Args:
            manifest: The current manifest to execute
            old_manifest: Previous manifest for change detection
            target_path: Path to target directory (default: target/)
            exec_context: Optional execution context for the new executor system.
                When provided, _execute_by_type uses get_executor() instead of
                the legacy execute_* functions.
        """
        self.manifest = manifest
        self.old_manifest = old_manifest
        self.target_path = target_path or Path("target")
        self.target_path.mkdir(parents=True, exist_ok=True)
        self.state_path = self.target_path / "run_state.json"
        self.exec_context = exec_context

        # Load or initialize unified state
        self.run_state: RunState = load_state(self.state_path) or RunState()

        # Determine what changed
        if old_manifest:
            self.diff = ManifestDiff.compare(old_manifest, manifest)
        else:
            self.diff = None

        # Governed runtime initialization
        from seeknal.runtime.catalog_io import get_catalog_io

        catalog_io = get_catalog_io(
            project_path=getattr(self.exec_context, "workspace_path", None) or Path.cwd()
        )
        if catalog_io is not None and not getattr(catalog_io, "project", None):
            # SEEKNAL_PROJECT_NAME / ATLAS_PROJECT from the environment comes first
            if hasattr(self, "manifest") and self.manifest and getattr(self.manifest, "project", None):
                catalog_io.project = self.manifest.project

    def _get_topological_order(self) -> List[str]:
        """
        Get nodes in topological order using Kahn's algorithm.

        Returns:
            List of node IDs in topological order

        Raises:
            ValueError: If the DAG contains cycles
        """
        has_cycle, cycle_path = self.manifest.detect_cycles()
        if has_cycle:
            cycle_str = " -> ".join(cycle_path)
            raise ValueError(f"DAG contains cycle: {cycle_str}")

        # Kahn's algorithm
        in_degree: Dict[str, int] = {node_id: 0 for node_id in self.manifest.nodes}
        for edge in self.manifest.edges:
            if edge.to_node in in_degree and edge.from_node in in_degree:
                in_degree[edge.to_node] += 1

        # Start with nodes that have no dependencies
        queue = deque([node_id for node_id, degree in in_degree.items() if degree == 0])
        result = []

        while queue:
            node_id = queue.popleft()
            result.append(node_id)

            # Reduce in-degree for downstream nodes
            for downstream in self.manifest.get_downstream_nodes(node_id):
                in_degree[downstream] -= 1
                if in_degree[downstream] == 0:
                    queue.append(downstream)

        if len(result) != len(self.manifest.nodes):
            raise ValueError("DAG contains cycles")

        return result

    def _get_topological_layers(self) -> List[List[str]]:
        """Get nodes grouped into topological layers for parallel execution.

        Each layer contains nodes whose dependencies are all in previous layers.
        Nodes within a layer can safely execute in parallel.

        Returns:
            List of layers, each layer is a list of node IDs

        Raises:
            ValueError: If the DAG contains cycles
        """
        # Build adjacency directly from edges to avoid stale cache issues
        in_degree: Dict[str, int] = {node_id: 0 for node_id in self.manifest.nodes}
        downstream_adj: Dict[str, Set[str]] = {node_id: set() for node_id in self.manifest.nodes}
        for edge in self.manifest.edges:
            if edge.to_node in in_degree and edge.from_node in in_degree:
                in_degree[edge.to_node] += 1
            if edge.from_node in downstream_adj and edge.to_node in downstream_adj:
                downstream_adj[edge.from_node].add(edge.to_node)

        layers: List[List[str]] = []
        remaining = set(self.manifest.nodes.keys())

        while remaining:
            # Current layer = nodes with in_degree 0 among remaining
            layer = [nid for nid in remaining if in_degree[nid] == 0]
            if not layer:
                raise ValueError("DAG contains cycles")
            layers.append(sorted(layer))  # Sort for deterministic ordering
            remaining -= set(layer)
            # Reduce in_degree for downstream
            for nid in layer:
                for ds in downstream_adj.get(nid, set()):
                    if ds in in_degree:
                        in_degree[ds] -= 1

        return layers

    def _get_nodes_to_run(
        self,
        full: bool = False,
        node_types: Optional[List[str]] = None,
        nodes: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        exclude_tags: Optional[List[str]] = None,
        with_downstream: bool = False,
    ) -> tuple[Set[str], Dict[str, str]]:
        """
        Determine which nodes need to run.

        Args:
            full: Run all nodes regardless of state
            node_types: Filter by node types
            nodes: Run specific nodes only, plus upstream nodes with no stored result yet
            tags: Run only nodes with these tags (plus upstream deps)
            exclude_tags: Skip nodes with these tags
            with_downstream: With ``nodes``, also run everything downstream of them

        Returns:
            Tuple of (set of node IDs to execute, dict of node_id -> skip reason)
        """
        to_run: Set[str] = set()
        skip_reasons: Dict[str, str] = {}

        if full:
            # Run all nodes. DAGRunner API: full overrides tags; the `seeknal run`
            # CLI refuses the combination instead.
            to_run.update(self.manifest.nodes.keys())
            for nid in to_run:
                skip_reasons[nid] = "full refresh"
            # Compute fingerprints even on full refresh so incremental runs can compare
            upstream_map: Dict[str, Set[str]] = {}
            for nid in self.manifest.nodes:
                upstream_map[nid] = self.manifest.get_upstream_nodes(nid)
            manifest_nodes = {}
            for nid, node in self.manifest.nodes.items():
                manifest_nodes[nid] = {
                    "kind": node.node_type.value,
                    "config": node.config,
                    "file_path": node.file_path or "unknown.yml",
                    "columns": node.columns,
                }
            self._current_fingerprints = compute_dag_fingerprints(manifest_nodes, upstream_map)
        elif tags and nodes:
            # Union: tag-matched (+ upstream) AND explicit nodes (+ downstream)
            tag_set = set(tags)
            tag_matched = {
                node_id for node_id, node in self.manifest.nodes.items()
                if any(t in tag_set for t in node.tags)
            }
            with_upstream = set(tag_matched)
            for node_id in tag_matched:
                upstream = self._get_all_upstream(node_id)
                with_upstream |= upstream
            for nid in tag_matched:
                skip_reasons[nid] = f"tag match ({', '.join(tags)})"
            for nid in with_upstream - tag_matched:
                skip_reasons[nid] = "upstream of tag-matched node"
            # Also add the explicitly named nodes
            to_run = with_upstream | self._select_named(nodes, with_downstream, skip_reasons)
        elif tags:
            # Run tag-matched nodes + all transitive upstream deps
            tag_set = set(tags)
            tag_matched = {
                node_id for node_id, node in self.manifest.nodes.items()
                if any(t in tag_set for t in node.tags)
            }
            to_run = set(tag_matched)
            for node_id in tag_matched:
                upstream = self._get_all_upstream(node_id)
                to_run |= upstream
            for nid in tag_matched:
                skip_reasons[nid] = f"tag match ({', '.join(tags)})"
            for nid in to_run - tag_matched:
                skip_reasons[nid] = "upstream of tag-matched node"
        elif nodes:
            to_run = self._select_named(nodes, with_downstream, skip_reasons)
        elif self.diff:
            # Run changed nodes and downstream
            rebuild_map = self.diff.get_nodes_to_rebuild(self.manifest)
            to_run.update(rebuild_map.keys())
        else:
            # Fingerprint-based change detection
            to_run, skip_reasons = self._fingerprint_based_detection()

        # Always include RULE nodes — data quality checks should run every time
        # (unless filtering by tags, where only tagged rules should run, or by
        # nodes, where the rules on the nodes of the run are added above)
        if not tags and not nodes:
            for node_id, node in self.manifest.nodes.items():
                if node.node_type == NodeType.RULE and node_id not in to_run:
                    to_run.add(node_id)
                    skip_reasons[node_id] = "always run (data quality)"

        # Apply type filter
        if node_types:
            to_run = {
                node_id for node_id in to_run
                if self.manifest.nodes[node_id].node_type.value in node_types
            }

        # Apply tag exclusions
        if exclude_tags:
            to_run = {
                node_id for node_id in to_run
                if not any(
                    tag in exclude_tags
                    for tag in self.manifest.nodes[node_id].tags
                )
            }

        return to_run, skip_reasons

    def _select_named(
        self, nodes: List[str], with_downstream: bool, skip_reasons: Dict[str, str]
    ) -> Set[str]:
        """The named nodes, their downstream if asked, and the upstream nodes
        that have no stored result yet."""
        from seeknal.workflow.executors.base import has_stored_result

        def built(nid: str) -> bool:
            node = self.manifest.nodes.get(nid)
            return node is None or has_stored_result(
                self.target_path, node.node_type.value, node.name
            )

        selected: Set[str] = set()
        for node_name in nodes:
            for node_id, node in self.manifest.nodes.items():
                if node.name == node_name or node_id == node_name:
                    selected.add(node_id)
                    skip_reasons[node_id] = "explicitly selected"
                    if with_downstream:
                        for d in self._get_all_downstream(node_id):
                            selected.add(d)
                            skip_reasons[d] = f"downstream of {node_name}"
                    break
        upstream_map = {nid: self.manifest.get_upstream_nodes(nid) for nid in self.manifest.nodes}
        with_missing = include_missing_upstream(selected, upstream_map, built)
        for nid in with_missing - selected:
            skip_reasons.setdefault(nid, "upstream with no stored result yet")
        # The data-quality rules that check a node of this run, when all their inputs are there
        for nid, node in self.manifest.nodes.items():
            inputs = upstream_map.get(nid, set())
            if (
                node.node_type == NodeType.RULE
                and inputs & with_missing
                and all(i in with_missing or built(i) for i in inputs)
            ):
                with_missing.add(nid)
                skip_reasons.setdefault(nid, "checks a node of this run")
        return with_missing

    def _fingerprint_based_detection(self) -> tuple[Set[str], Dict[str, str]]:
        """Use fingerprint comparison to detect changed nodes."""
        # Build upstream map from manifest
        upstream_map: Dict[str, Set[str]] = {}
        for nid in self.manifest.nodes:
            upstream_map[nid] = self.manifest.get_upstream_nodes(nid)

        # Build node data for fingerprint computation
        manifest_nodes = {}
        for nid, node in self.manifest.nodes.items():
            manifest_nodes[nid] = {
                "kind": node.node_type.value,
                "config": node.config,
                "file_path": node.file_path or "unknown.yml",
                "columns": node.columns,
            }

        current_fps = compute_dag_fingerprints(manifest_nodes, upstream_map)

        # Compare with stored fingerprints
        changed: Set[str] = set()
        skip_reasons: Dict[str, str] = {}
        for nid, fp in current_fps.items():
            stored_node = self.run_state.nodes.get(nid)
            if stored_node is None or stored_node.fingerprint is None:
                changed.add(nid)
                skip_reasons[nid] = "new node" if stored_node is None else "no stored fingerprint"
            elif stored_node.fingerprint.combined != fp.combined:
                changed.add(nid)
                skip_reasons[nid] = "content changed"
            # Also check if cache file exists for nodes that should be cached
            else:
                node = self.manifest.nodes[nid]
                cache_path = self.target_path / "cache" / node.node_type.value / f"{node.name}.parquet"
                if not cache_path.exists() and stored_node.status == NodeStatus.SUCCESS.value:
                    changed.add(nid)
                    skip_reasons[nid] = "cache missing"

        # Iceberg-specific data change detection
        # For Iceberg source nodes, compare current snapshot ID with stored
        # to detect data changes that don't affect the YAML hash
        for nid, node in self.manifest.nodes.items():
            if nid in changed:
                continue  # already marked changed
            if node.node_type != NodeType.SOURCE:
                continue
            if node.config.get("source") != "iceberg":
                continue

            table_ref = node.config.get("table")
            if not table_ref:
                continue

            from seeknal.workflow.iceberg_metadata import get_current_snapshot_id

            current_snap, _ = get_current_snapshot_id(
                table_ref=table_ref,
                params=node.config.get("params", {}),
            )

            stored_node = self.run_state.nodes.get(nid)
            stored_snap = stored_node.iceberg_snapshot_id if stored_node else None

            if current_snap is None:
                # Can't reach catalog — force re-execution to be safe
                changed.add(nid)
                skip_reasons[nid] = "iceberg catalog unreachable"
            elif current_snap != stored_snap:
                changed.add(nid)
                skip_reasons[nid] = "iceberg data changed"
            # else: same snapshot → stays cached (no action)

        # PostgreSQL-specific data change detection
        # For PostgreSQL source nodes with freshness.time_column, compare MAX(time_column)
        # with stored watermark to detect data changes that don't affect the YAML hash
        for nid, node in self.manifest.nodes.items():
            if nid in changed:
                continue  # already marked changed
            if node.node_type != NodeType.SOURCE:
                continue
            # Check for postgresql source (normalize "postgres" to "postgresql")
            source_type = node.config.get("source", "").lower()
            if source_type not in ("postgresql", "postgres"):
                continue

            # Check for freshness.time_column config
            freshness = node.config.get("freshness", {})
            time_column = freshness.get("time_column") if freshness else None
            if not time_column:
                continue  # No incremental detection without time_column

            # Skip if custom query is set (can't safely inject WHERE)
            params = node.config.get("params", {})
            if params.get("query"):
                logger.debug(f"PostgreSQL source {nid} has custom query, skipping incremental detection")
                continue

            table = node.config.get("table")
            if not table:
                continue

            from seeknal.workflow.postgresql_metadata import get_max_watermark

            # Resolve connection params
            connection_params = self._resolve_postgresql_params(params)

            # Parse schema and table name
            if "." in table:
                schema, table_name = table.split(".", 1)
            else:
                schema = connection_params.get("schema", "public")
                table_name = table

            current_wm = get_max_watermark(
                connection_params=connection_params,
                schema=schema,
                table=table_name,
                time_column=time_column,
            )

            stored_node = self.run_state.nodes.get(nid)
            stored_wm = stored_node.pg_last_watermark if stored_node else None

            if current_wm is None:
                # Can't reach database or table empty — force re-execution to be safe
                changed.add(nid)
                skip_reasons[nid] = "postgresql watermark query failed or table empty"
            elif stored_wm is None:
                # First run with freshness config — needs to run
                changed.add(nid)
                skip_reasons[nid] = "postgresql first incremental run"
            elif current_wm != stored_wm:
                # Check for watermark regression
                if current_wm < stored_wm:
                    logger.warning(
                        f"PostgreSQL watermark regression detected for {nid}: "
                        f"{current_wm} < {stored_wm}, forcing full scan"
                    )
                changed.add(nid)
                skip_reasons[nid] = "postgresql data changed"
            # else: same watermark → stays cached (no action)

        # Store current fingerprints for later saving
        self._current_fingerprints = current_fps

        if not changed:
            return set(), skip_reasons

        # Build downstream adjacency for propagation
        downstream_adj: Dict[str, Set[str]] = {}
        for nid in self.manifest.nodes:
            downstream_adj[nid] = self.manifest.get_downstream_nodes(nid)

        to_run = find_downstream_nodes(downstream_adj, changed)
        for nid in to_run:
            if nid not in skip_reasons:
                skip_reasons[nid] = "downstream of changed node"

        return to_run, skip_reasons

    def _resolve_postgresql_params(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """
        Resolve PostgreSQL connection parameters from params and profile.

        Supports two modes:
        1. Profile-based: params.connection references a profiles.yml connection
        2. Inline: params contains host, port, database, user, password directly

        Args:
            params: Node params dict, may contain 'connection' key or inline credentials

        Returns:
            Resolved connection parameters dict
        """
        from seeknal.workflow.postgresql_metadata import resolve_postgresql_connection

        # Get profile loader if available (from exec_context)
        profile_loader = getattr(self, '_profile_loader', None)
        if not profile_loader and self.exec_context:
            profile_path = getattr(self.exec_context, 'profile_path', None)
            if profile_path:
                from seeknal.workflow.materialization.profile_loader import ProfileLoader
                profile_loader = ProfileLoader(profile_path=profile_path)
                self._profile_loader = profile_loader

        return resolve_postgresql_connection(params, profile_loader)

    def _get_all_downstream(self, node_id: str) -> Set[str]:
        """Get all downstream nodes recursively."""
        downstream: Set[str] = set()
        queue = deque([node_id])

        while queue:
            current = queue.popleft()
            for child in self.manifest.get_downstream_nodes(current):
                if child not in downstream:
                    downstream.add(child)
                    queue.append(child)

        return downstream

    def _get_all_upstream(self, node_id: str) -> Set[str]:
        """Get all upstream nodes recursively (transitive closure)."""
        upstream: Set[str] = set()
        queue = deque([node_id])

        while queue:
            current = queue.popleft()
            for parent in self.manifest.get_upstream_nodes(current):
                if parent not in upstream:
                    upstream.add(parent)
                    queue.append(parent)

        return upstream

    def _should_skip_node(self, node_id: str, to_run: Set[str]) -> bool:
        """Check if a node should be skipped."""
        return node_id not in to_run

    def _is_cached(self, node_id: str) -> bool:
        """Check if a node has a valid cached result."""
        if node_id not in self.run_state.nodes:
            return False
        return self.run_state.nodes[node_id].status == NodeStatus.SUCCESS.value

    def _execute_node(
        self,
        node_id: str,
        dry_run: bool = False,
    ) -> NodeResult:
        """
        Execute a single node.

        Args:
            node_id: Node to execute
            dry_run: If True, don't actually execute

        Returns:
            NodeResult with execution outcome
        """
        node = self.manifest.get_node(node_id)
        if not node:
            return NodeResult(
                node_id=node_id,
                status=ExecutionStatus.FAILED,
                error_message=f"Node not found: {node_id}",
            )

        start_time = time.time()

        if dry_run:
            # Dry run - just show what would happen
            return NodeResult(
                node_id=node_id,
                status=ExecutionStatus.SUCCESS,
                duration=0.0,
                metadata={"dry_run": True},
            )

        if getattr(self, "_refused_reads", None) is None:
            self._refused_reads = refused_reads(self.manifest)
        if node_id in self._refused_reads:
            return NodeResult(
                node_id=node_id,
                status=ExecutionStatus.FAILED,
                error_message=self._refused_reads[node_id],
            )

        try:
            # Inject Iceberg watermark for incremental reads
            # Skip watermark on --full refresh so executor does a full scan
            if self.exec_context is not None:
                if (
                    node.node_type == NodeType.SOURCE
                    and node.config.get("source") == "iceberg"
                    and not getattr(self, "_full_refresh", False)
                ):
                    stored = self.run_state.nodes.get(node_id)
                    if stored and stored.last_watermark:
                        self.exec_context.config["_iceberg_last_watermark"] = stored.last_watermark
                    else:
                        self.exec_context.config.pop("_iceberg_last_watermark", None)
                else:
                    self.exec_context.config.pop("_iceberg_last_watermark", None)

                # Inject PostgreSQL watermark for incremental reads
                # Skip watermark on --full refresh so executor does a full scan
                if (
                    node.node_type == NodeType.SOURCE
                    and node.config.get("source") in ("postgresql", "postgres")
                    and not getattr(self, "_full_refresh", False)
                ):
                    stored = self.run_state.nodes.get(node_id)
                    if stored and stored.pg_last_watermark:
                        self.exec_context.config["_pg_last_watermark"] = stored.pg_last_watermark
                    else:
                        self.exec_context.config.pop("_pg_last_watermark", None)
                else:
                    self.exec_context.config.pop("_pg_last_watermark", None)

            # Route to appropriate executor based on node type
            result = self._execute_by_type(node)

            duration = time.time() - start_time
            if result.get("status") == ExecutionStatus.FAILED.value:
                return NodeResult(
                    node_id=node_id,
                    status=ExecutionStatus.FAILED,
                    duration=duration,
                    error_message=result.get("error_message") or "Executor failed",
                    metadata=result,
                )
            return NodeResult(
                node_id=node_id,
                status=ExecutionStatus.SUCCESS,
                duration=duration,
                row_count=result.get("row_count", 0),
                metadata=result,
            )

        except Exception as e:
            duration = time.time() - start_time
            return NodeResult(
                node_id=node_id,
                status=ExecutionStatus.FAILED,
                duration=duration,
                error_message=str(e),
            )

    def _execute_by_type(self, node: Node) -> Dict[str, Any]:
        """
        Execute a node based on its type.

        When exec_context is provided, delegates to get_executor() from the
        new executor system. Otherwise, falls back to the legacy execute_*
        functions for backward compatibility.

        Args:
            node: Node to execute

        Returns:
            Result dictionary with execution info

        Raises:
            NotImplementedError: If node type is not supported
        """
        # New executor path: use get_executor when ExecutionContext is available
        if self.exec_context is not None:
            from seeknal.workflow.executors import get_executor  # ty: ignore[unresolved-import]

            executor = get_executor(node, self.exec_context)
            result = executor.run()

            return {
                "row_count": result.row_count,
                "status": result.status.value,
                "error_message": result.error_message,
                **(result.metadata or {}),
            }

        # Legacy path: use execute_* functions from executor.py
        from seeknal.workflow.executor import (  # ty: ignore[unresolved-import]
            execute_source,
            execute_transform,
            execute_feature_group,
            execute_model,
            execute_aggregation,
            execute_rule,
            execute_exposure,
        )

        yaml_data = {
            "kind": node.node_type.value,
            "name": node.name,
            **node.config,
        }

        match node.node_type:
            case NodeType.SOURCE:
                return execute_source(yaml_data, limit=0, timeout=30)
            case NodeType.TRANSFORM:
                return execute_transform(yaml_data, limit=0, timeout=30)
            case NodeType.FEATURE_GROUP:
                return execute_feature_group(yaml_data, limit=0, timeout=30)
            case NodeType.MODEL:
                return execute_model(yaml_data, limit=0, timeout=30)
            case NodeType.AGGREGATION:
                return execute_aggregation(yaml_data, limit=0, timeout=30)
            case NodeType.RULE:
                return execute_rule(yaml_data, limit=0, timeout=30)
            case NodeType.EXPOSURE:
                return execute_exposure(yaml_data, limit=0, timeout=30)
            case _:
                raise NotImplementedError(f"Unsupported node type: {node.node_type}")

    def run(
        self,
        full: bool = False,
        dry_run: bool = False,
        node_types: Optional[List[str]] = None,
        nodes: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        exclude_tags: Optional[List[str]] = None,
        continue_on_error: bool = False,
        retry: int = 0,
        with_downstream: bool = False,
    ) -> ExecutionSummary:
        """
        Execute the DAG.

        Args:
            full: Run all nodes regardless of state
            dry_run: Show plan without executing
            node_types: Filter by node types
            nodes: Run specific nodes only, plus upstream nodes with no stored result yet
            tags: Run only nodes with these tags (plus upstream deps)
            exclude_tags: Skip nodes with these tags
            continue_on_error: Continue execution after failures
            retry: Number of retries for failed nodes
            with_downstream: With ``nodes``, also run everything downstream of them

        Returns:
            ExecutionSummary with results
        """
        try:
            return self._run_internal(
                full=full,
                dry_run=dry_run,
                node_types=node_types,
                nodes=nodes,
                tags=tags,
                exclude_tags=exclude_tags,
                continue_on_error=continue_on_error,
                retry=retry,
                with_downstream=with_downstream,
            )
        finally:
            self._flush_lineage()

    def _flush_lineage(self) -> None:
        """Flush buffered lineage events and log statistics at end of governed run."""
        flush_governed_lineage()

    def _record_node_success(self, node_id: str, result: NodeResult) -> None:
        """Persist successful node state, fingerprint, and source watermarks."""
        meta = result.metadata if isinstance(result.metadata, dict) else None
        update_node_state(
            self.run_state,
            node_id,
            status=NodeStatus.SUCCESS.value,
            duration_ms=int(result.duration * 1000),
            row_count=result.row_count,
            metadata=meta,
        )
        node_state = self.run_state.nodes.get(node_id)
        if node_state is not None and meta is not None:
            # Replace metadata so stale error fields from an earlier retry do not persist
            node_state.metadata = dict(meta)

        # Store fingerprint if computed
        if hasattr(self, '_current_fingerprints') and node_id in self._current_fingerprints:
            self.run_state.nodes[node_id].fingerprint = self._current_fingerprints[node_id]

        # Store Iceberg metadata for source nodes
        node = self.manifest.get_node(node_id)
        if (
            node
            and node.node_type == NodeType.SOURCE
            and node.config.get("source") == "iceberg"
        ):
            iceberg_meta = meta or {}
            if node_state:
                if iceberg_meta.get("iceberg_snapshot_id"):
                    node_state.iceberg_snapshot_id = iceberg_meta["iceberg_snapshot_id"]
                if iceberg_meta.get("iceberg_snapshot_timestamp"):
                    node_state.iceberg_snapshot_timestamp = iceberg_meta["iceberg_snapshot_timestamp"]
                if iceberg_meta.get("iceberg_table_ref"):
                    node_state.iceberg_table_ref = iceberg_meta["iceberg_table_ref"]
                if iceberg_meta.get("last_watermark"):
                    node_state.last_watermark = iceberg_meta["last_watermark"]

        # Persist PostgreSQL watermark metadata to node state
        pg_meta = meta or {}
        if any(k.startswith("pg_") for k in pg_meta):
            if node_state:
                if pg_meta.get("pg_last_watermark"):
                    node_state.pg_last_watermark = pg_meta["pg_last_watermark"]
                if pg_meta.get("pg_time_column"):
                    node_state.pg_time_column = pg_meta["pg_time_column"]

    def _run_internal(
        self,
        full: bool = False,
        dry_run: bool = False,
        node_types: Optional[List[str]] = None,
        nodes: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        exclude_tags: Optional[List[str]] = None,
        continue_on_error: bool = False,
        retry: int = 0,
        with_downstream: bool = False,
    ) -> ExecutionSummary:
        start_time = time.time()
        self._full_refresh = full

        # Determine nodes to run
        to_run, skip_reasons = self._get_nodes_to_run(
            full=full,
            node_types=node_types,
            nodes=nodes,
            tags=tags,
            exclude_tags=exclude_tags,
            with_downstream=with_downstream,
        )

        if not to_run and not full:
            _echo_info("No changes detected. Nothing to run.")
            return ExecutionSummary(
                total_nodes=len(self.manifest.nodes),
                changed_nodes=0,
            )

        # Get topological order
        execution_order = self._get_topological_order()

        # Track results
        summary = ExecutionSummary(
            total_nodes=len(self.manifest.nodes),
            changed_nodes=len(to_run),
        )

        # Execute nodes in order
        for idx, node_id in enumerate(execution_order, 1):
            node = self.manifest.get_node(node_id)
            if not node:
                continue

            # Check if we should skip this node
            if self._should_skip_node(node_id, to_run):
                if self._is_cached(node_id):
                    _echo_info(f"{idx}/{len(execution_order)}: Skipping {node.name} (cached)")
                    summary.cached_nodes += 1
                    result = NodeResult(
                        node_id=node_id,
                        status=ExecutionStatus.CACHED,
                    )
                else:
                    _echo_info(f"{idx}/{len(execution_order)}: Skipping {node.name} (no changes)")
                    summary.skipped_nodes += 1
                    result = NodeResult(
                        node_id=node_id,
                        status=ExecutionStatus.SKIPPED,
                    )
                summary.results.append(result)
                continue

            # Execute the node
            reason = skip_reasons.get(node_id, "")
            reason_str = f" ({reason})" if reason else ""
            _echo_info(f"{idx}/{len(execution_order)}: Executing {node.name}{reason_str}")
            result = self._execute_node(node_id, dry_run=dry_run)

            # Update summary
            if result.status == ExecutionStatus.SUCCESS:
                _echo_success(f"{node.name} completed in {result.duration:.2f}s")
                summary.successful_nodes += 1

                if not dry_run:
                    self._record_node_success(node_id, result)

            elif result.status == ExecutionStatus.FAILED:
                _echo_error(f"{node.name} failed: {result.error_message}")
                summary.failed_nodes += 1
                if not dry_run:
                    update_node_state(
                        self.run_state, node_id, status=NodeStatus.FAILED.value,
                        duration_ms=int(result.duration * 1000),
                        metadata={**result.metadata, "error": result.error_message},
                    )

                if is_governed_stop(result):
                    _echo_error("Stopping execution due to revoked or unauthorized node start")
                    summary.results.append(result)
                    break

                # Retry logic
                from seeknal.workflow.materialization.dispatcher import iceberg_commit_requires_reconciliation

                if retry > 0:
                    for attempt in range(1, retry + 1):
                        if iceberg_commit_requires_reconciliation(result.metadata):
                            _echo_warning("Iceberg commit requires reconciliation; automatic retries suppressed")
                            break
                        _echo_warning(f"Retry {attempt}/{retry} for {node.name}")
                        result = self._execute_node(node_id, dry_run=dry_run)
                        if result.status == ExecutionStatus.SUCCESS:
                            if not dry_run:
                                self._record_node_success(node_id, result)
                            _echo_success(f"{node.name} succeeded on retry {attempt}")
                            summary.failed_nodes -= 1
                            summary.successful_nodes += 1
                            break
                        if not dry_run:
                            update_node_state(
                                self.run_state, node_id, status=result.status.value,
                                duration_ms=int(result.duration * 1000),
                                row_count=result.row_count,
                                metadata={**result.metadata, "error": result.error_message},
                            )
                        if is_governed_stop(result):
                            break
                    else:
                        _echo_error(f"{node.name} failed after {retry} retries")

                if is_governed_stop(result):
                    _echo_error("Stopping execution due to revoked or unauthorized node start")
                    summary.results.append(result)
                    break

                if result.status == ExecutionStatus.FAILED and not continue_on_error:
                    _echo_error("Stopping execution due to failure")
                    summary.results.append(result)
                    break

            summary.results.append(result)

        # Save state if not dry run
        if not dry_run:
            save_state(self.run_state, self.state_path)
            self._append_dq_history(summary)
            self._consolidate_entities(summary, dry_run=False)

        summary.total_duration = time.time() - start_time
        return summary


    def _consolidate_entities(self, summary: ExecutionSummary, dry_run: bool = False) -> None:
        """Consolidate per-FG parquets into per-entity views (best-effort).

        Runs after all nodes execute and state is saved. Groups FG nodes by
        entity, performs LEFT JOINs with struct_pack(), writes consolidated
        parquets. Failures are logged as warnings — never fails the pipeline.
        """
        import logging
        clogger = logging.getLogger(__name__)

        if dry_run:
            return

        try:
            # Check if any FG nodes exist in the manifest
            # Use .value comparison for compatibility with stub nodes in tests
            fg_nodes = {
                nid: node for nid, node in self.manifest.nodes.items()
                if getattr(node.node_type, 'value', str(node.node_type)) == "feature_group"
            }
            if not fg_nodes:
                return

            # Determine which FGs succeeded in this run
            changed_fgs = set()
            for result in summary.results:
                if (
                    result.status == ExecutionStatus.SUCCESS
                    and result.node_id.startswith("feature_group.")
                ):
                    fg_name = result.node_id.split(".", 1)[1]
                    changed_fgs.add(fg_name)

            if not changed_fgs:
                clogger.debug("No FG nodes succeeded in this run, skipping consolidation")
                return

            from seeknal.workflow.consolidation.consolidator import EntityConsolidator  # ty: ignore[unresolved-import]

            consolidator = EntityConsolidator(self.target_path)
            results = consolidator.consolidate_all(
                nodes_to_consolidate(self.manifest),
                changed_fgs=changed_fgs,
            )

            for result in results:
                if result.success:
                    _echo_success(
                        f"Consolidated entity '{result.entity_name}': "
                        f"{result.fg_count} FGs, {result.row_count} rows "
                        f"in {result.duration_seconds:.2f}s"
                    )
                else:
                    _echo_warning(
                        f"Entity consolidation failed for '{result.entity_name}': "
                        f"{result.error}"
                    )

        except Exception as exc:
            clogger.warning("Entity consolidation failed: %s", exc)

    def _append_dq_history(self, summary: ExecutionSummary) -> None:
        """Append DQ results to history parquet after run (best-effort)."""
        import logging
        logger = logging.getLogger(__name__)

        try:
            from datetime import datetime
            import duckdb  # ty: ignore[unresolved-import]

            rows = []
            run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
            timestamp = datetime.now().isoformat()

            for result in summary.results:
                node_id = result.node_id
                meta = result.metadata or {}

                if node_id.startswith("rule."):
                    passed = meta.get("passed", result.status == ExecutionStatus.SUCCESS)
                    status_val = "pass" if passed else "fail"
                    if meta.get("warned", 0) > 0:
                        status_val = "warn"
                    rows.append({
                        "run_id": run_id, "timestamp": timestamp,
                        "node_id": node_id, "node_type": "rule",
                        "column_name": "_table_", "metric": "passed",
                        "value": 1.0 if passed else 0.0,
                        "status": status_val, "detail": None,
                    })
                elif node_id.startswith("profile."):
                    profile_name = node_id.split(".", 1)[1]
                    profile_path = (
                        self.target_path / "intermediate"
                        / f"profile_{profile_name}.parquet"
                    )
                    if profile_path.exists():
                        con = duckdb.connect()
                        try:
                            df_rows = con.execute(
                                f"SELECT column_name, metric, value "
                                f"FROM \'{profile_path}\' "
                                f"WHERE metric IN "
                                f"(\'row_count\', \'null_percent\', \'avg\')"
                            ).fetchall()
                        finally:
                            con.close()

                        for col_name, metric, value in df_rows:
                            try:
                                val = float(value) if value else None
                            except (ValueError, TypeError):
                                val = None
                            if val is not None:
                                rows.append({
                                    "run_id": run_id, "timestamp": timestamp,
                                    "node_id": node_id, "node_type": "profile",
                                    "column_name": col_name, "metric": metric,
                                    "value": val, "status": None, "detail": None,
                                })

            if not rows:
                return

            history_path = self.target_path / "dq_history.parquet"
            con = duckdb.connect()
            try:
                # Create table from rows list
                con.execute("""
                    CREATE TABLE new_rows (
                        run_id VARCHAR, timestamp VARCHAR,
                        node_id VARCHAR, node_type VARCHAR,
                        column_name VARCHAR, metric VARCHAR,
                        value DOUBLE, status VARCHAR, detail VARCHAR
                    )
                """)
                for row in rows:
                    con.execute(
                        "INSERT INTO new_rows VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        [row["run_id"], row["timestamp"], row["node_id"],
                         row["node_type"], row["column_name"], row["metric"],
                         row["value"], row["status"], row["detail"]],
                    )

                if history_path.exists():
                    con.execute(f"""
                        COPY (
                            SELECT * FROM \'{history_path}\'
                            UNION ALL
                            SELECT * FROM new_rows
                        ) TO \'{history_path}\' (FORMAT PARQUET)
                    """)
                else:
                    con.execute(
                        f"COPY new_rows TO \'{history_path}\' (FORMAT PARQUET)"
                    )
            finally:
                con.close()
        except Exception as exc:
            logger.warning("Failed to append DQ history: %s", exc)

    def print_plan(
        self,
        full: bool = False,
        node_types: Optional[List[str]] = None,
        nodes: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        exclude_tags: Optional[List[str]] = None,
        with_downstream: bool = False,
    ) -> None:
        """Print execution plan without running.

        Args:
            full: Show all nodes
            node_types: Filter by node types
            nodes: Show specific nodes only, plus upstream nodes with no stored result yet
            tags: Run only nodes with these tags (plus upstream deps)
            exclude_tags: Exclude nodes with these tags
            with_downstream: With ``nodes``, also show everything downstream of them
        """
        to_run, skip_reasons = self._get_nodes_to_run(
            full=full,
            node_types=node_types,
            nodes=nodes,
            tags=tags,
            exclude_tags=exclude_tags,
            with_downstream=with_downstream,
        )

        execution_order = self._get_topological_order()

        # When filtering by tags, only show nodes in the filtered set
        if tags:
            execution_order = [n for n in execution_order if n in to_run]

        _echo_info("Execution Plan:")
        _echo_info("=" * 60)

        for idx, node_id in enumerate(execution_order, 1):
            node = self.manifest.get_node(node_id)
            if not node:
                continue

            reason = skip_reasons.get(node_id, "")
            reason_str = f" ({reason})" if reason else ""

            if node_id in to_run:
                status = "RUN"
                status_msg = typer.style(status, fg=typer.colors.GREEN)
            elif self._is_cached(node_id):
                status = "CACHED"
                status_msg = typer.style(status, fg=typer.colors.BLUE)
            else:
                status = "SKIP"
                status_msg = typer.style(status, fg=typer.colors.YELLOW)

            tags_str = f" [{', '.join(node.tags)}]" if node.tags else ""
            print(f"  {idx:2d}. {status_msg} {node.name}{tags_str}{reason_str}")

        _echo_info("=" * 60)
        total_nodes = len(self.manifest.nodes)
        if tags:
            _echo_info(
                f"Showing {len(execution_order)} of {total_nodes} nodes "
                f"(filtered by tags: {', '.join(tags)}), {len(to_run)} to run"
            )
        else:
            _echo_info(f"Total: {total_nodes} nodes, {len(to_run)} to run")


def print_summary(summary: ExecutionSummary) -> None:
    """Print execution summary.

    Args:
        summary: Execution summary to print
    """
    _echo_info("")
    _echo_info("=" * 60)
    _echo_info("Execution Summary")
    _echo_info("=" * 60)

    print(f"  Total nodes:     {summary.total_nodes}")
    print(f"  Changed nodes:   {summary.changed_nodes}")

    if summary.cached_nodes > 0:
        print(f"  Cached nodes:    {summary.cached_nodes}")

    if summary.successful_nodes > 0:
        success_msg = typer.style(
            f"{summary.successful_nodes}",
            fg=typer.colors.GREEN,
            bold=True,
        )
        print(f"  Successful:      {success_msg}")

    if summary.failed_nodes > 0:
        failed_msg = typer.style(
            f"{summary.failed_nodes}",
            fg=typer.colors.RED,
            bold=True,
        )
        print(f"  Failed:          {failed_msg}")

    if summary.skipped_nodes > 0:
        print(f"  Skipped:         {summary.skipped_nodes}")

    print(f"  Duration:        {summary.total_duration:.2f}s")

    # Collect rule/data quality results
    # Two sources: (1) successful rules with metadata, (2) failed rule nodes (severity=error)
    rule_results_with_meta = []
    failed_rule_nodes = []
    for result in summary.results:
        is_rule_node = result.node_id.startswith("rule.")
        meta = result.metadata
        if meta and ("rule_type" in meta or "checks" in meta):
            rule_results_with_meta.append(result)
        elif is_rule_node and result.status == ExecutionStatus.FAILED:
            failed_rule_nodes.append(result)

    total_rules = len(rule_results_with_meta) + len(failed_rule_nodes)

    if total_rules > 0:
        warnings_count = 0
        errors_count = len(failed_rule_nodes)
        passed_count = 0
        for r in rule_results_with_meta:
            m = r.metadata
            is_passed = m.get("passed", True)
            has_warns = m.get("warned", 0) > 0
            sev = m.get("severity", "error")
            if has_warns and is_passed:
                # profile_check: checks passed but some had warnings
                warnings_count += 1
            elif is_passed:
                passed_count += 1
            elif sev == "warn":
                warnings_count += 1
            else:
                errors_count += 1

        print("")
        print(f"  Data Quality:    {total_rules} rule(s)")
        if passed_count > 0:
            passed_msg = typer.style(f"{passed_count} passed", fg=typer.colors.GREEN)
            print(f"                   {passed_msg}")
        if warnings_count > 0:
            warn_msg = typer.style(
                f"{warnings_count} warning(s)",
                fg=typer.colors.YELLOW,
                bold=True,
            )
            print(f"                   {warn_msg}")
        if errors_count > 0:
            err_msg = typer.style(
                f"{errors_count} error(s)",
                fg=typer.colors.RED,
                bold=True,
            )
            print(f"                   {err_msg}")

    _echo_info("=" * 60)

    # Show failed nodes
    if summary.failed_nodes > 0:
        _echo_error("")
        _echo_error("Failed nodes:")
        for result in summary.results:
            if result.status == ExecutionStatus.FAILED:
                _echo_error(f"  - {result.node_id}: {result.error_message}")

    # Show rule warnings detail
    if rule_results_with_meta:
        warn_rules = []
        for r in rule_results_with_meta:
            m = r.metadata
            has_warns = m.get("warned", 0) > 0
            is_failed_warn = not m.get("passed", True) and m.get("severity") == "warn"
            if has_warns or is_failed_warn:
                warn_rules.append(r)
        if warn_rules:
            _echo_warning("")
            _echo_warning("Data quality warnings:")
            for r in warn_rules:
                m = r.metadata
                if "results" in m:
                    warn_checks = [
                        c for c in m["results"]
                        if c.get("status") == "warn" or not c.get("passed", True)
                    ]
                    for c in warn_checks:
                        _echo_warning(f"  - {r.node_id}: {c['message']}")
                else:
                    _echo_warning(f"  - {r.node_id}: {m.get('message', '')}")

    # Rich summary panel (dual output during migration)
    try:
        from seeknal.ui.progress import render_summary
        from seeknal.ui.console import get_console
        console = get_console()
        if console.is_terminal:
            panel = render_summary({
                'total': summary.total_nodes,
                'executed': summary.changed_nodes,
                'cached': summary.cached_nodes,
                'failed': summary.failed_nodes,
                'duration': summary.total_duration,
            })
            console.print(panel)
    except Exception:
        pass  # Fall back to existing text output


# Import typer for styling
import typer  # ty: ignore[unresolved-import]
