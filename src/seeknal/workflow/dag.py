"""
DAG building functionality for Seeknal workflow.

This module provides comprehensive DAG (Directed Acyclic Graph) building capabilities:
- Node discovery from YAML files in the seeknal/ directory
- Dependency extraction from YAML inputs
- Topological sorting for execution order
- Cycle detection with clear error reporting

The DAG builder scans for all *.yml files, parses them to extract nodes and edges,
and builds a complete dependency graph that can be used for validation and execution.
"""

from __future__ import annotations

import yaml  # ty: ignore[unresolved-import]
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from seeknal.dag.manifest import NodeType  # ty: ignore[unresolved-import]
from seeknal.utils.path_security import warn_if_insecure_path  # ty: ignore[unresolved-import]


@dataclass(slots=True)
class DAGNode:
    """A node in the DAG.

    Attributes:
        qualified_name: Fully qualified name (e.g., "source.raw_customers")
        kind: Node type from the NodeType enum
        name: Simple name (e.g., "raw_customers")
        file_path: Absolute path to the YAML file
        yaml_data: Raw parsed YAML data
        description: Optional description from YAML
        owner: Optional owner from YAML
        tags: Optional tags from YAML
    """

    qualified_name: str
    kind: NodeType
    name: str
    file_path: str
    yaml_data: dict[str, Any]
    description: Optional[str] = None
    owner: Optional[str] = None
    tags: list[str] = field(default_factory=list)

    def __hash__(self) -> int:
        """Make node hashable for use in sets and dicts."""
        return hash(self.qualified_name)

    def __eq__(self, other: object) -> bool:
        """Equality comparison based on qualified name."""
        if not isinstance(other, DAGNode):
            return NotImplemented
        return self.qualified_name == other.qualified_name

    def __repr__(self) -> str:
        """String representation for debugging."""
        return f"DAGNode({self.qualified_name}, kind={self.kind.value})"

    # Properties for compatibility with executors
    @property
    def id(self) -> str:
        """Get node ID (alias for qualified_name)."""
        return self.qualified_name

    @property
    def config(self) -> dict[str, Any]:
        """Get node config (alias for yaml_data)."""
        return self.yaml_data

    @property
    def node_type(self) -> NodeType:
        """Get node type (alias for kind)."""
        return self.kind


@dataclass(slots=True)
class DAGEdge:
    """A directed edge in the DAG.

    Represents a dependency relationship where 'to_node' depends on 'from_node'.

    Attributes:
        from_node: Qualified name of the source node
        to_node: Qualified name of the destination node
    """

    from_node: str
    to_node: str

    def __repr__(self) -> str:
        """String representation for debugging."""
        return f"DAGEdge({self.from_node} -> {self.to_node})"


class CycleDetectedError(Exception):
    """
    Exception raised when a cycle is detected in the DAG.

    Attributes:
        cycle_path: List of node names forming the cycle
    """

    def __init__(self, cycle_path: list[str], message: str | None = None) -> None:
        """
        Initialize the cycle detection error.

        Args:
            cycle_path: List of node names forming the cycle
            message: Optional custom error message
        """
        self.cycle_path = cycle_path
        if message is None:
            cycle_str = " -> ".join(cycle_path)
            message = f"Cycle detected in DAG: {cycle_str}"
        super().__init__(message)
        self.message = message


class MissingDependencyError(Exception):
    """
    Exception raised when a node references a dependency that doesn't exist.

    Attributes:
        node_name: Name of the node with the missing dependency
        dependency_name: Name of the missing dependency
    """

    def __init__(self, node_name: str, dependency_name: str) -> None:
        """
        Initialize the missing dependency error.

        Args:
            node_name: Name of the node with the missing dependency
            dependency_name: Name of the missing dependency
        """
        self.node_name = node_name
        self.dependency_name = dependency_name
        message = (
            f"Node '{node_name}' depends on '{dependency_name}' "
            f"which does not exist in the DAG"
        )
        super().__init__(message)
        self.message = message


class DAGBuilder:
    """
    Builds and manages a Directed Acyclic Graph (DAG) from YAML files.

    The DAG builder performs the following operations:
    1. Discovers all *.yml files in the seeknal/ directory
    2. Parses each YAML file to extract nodes (kind, name, metadata)
    3. Extracts dependencies from the 'inputs' field
    4. Builds an adjacency list representation
    5. Validates the graph (no cycles, all dependencies exist)
    6. Provides topological sort for execution order

    Example:
        Build a DAG and get execution order::

            builder = DAGBuilder(project_path="/path/to/project")
            builder.build()

            # Get nodes in topological order
            execution_order = builder.topological_sort()

            # Detect cycles
            has_cycle = builder.has_cycle()

            # Get dependencies for a specific node
            upstream = builder.get_upstream("source.raw_data")
            downstream = builder.get_downstream("source.raw_data")
    """

    # Supported node types from YAML 'kind' field
    KIND_MAP: dict[str, NodeType] = {
        "source": NodeType.SOURCE,
        "transform": NodeType.TRANSFORM,
        "feature_group": NodeType.FEATURE_GROUP,
        "model": NodeType.MODEL,
        "aggregation": NodeType.AGGREGATION,
        "second_order_aggregation": NodeType.SECOND_ORDER_AGGREGATION,
        "profile": NodeType.PROFILE,
        "rule": NodeType.RULE,
        "exposure": NodeType.EXPOSURE,
        "semantic_model": NodeType.SEMANTIC_MODEL,
        "metric": NodeType.METRIC,
    }

    def __init__(
    self,
    project_path: str | Path = ".",
    cli_overrides: dict[str, Any] | None = None,
    run_id: str | None = None,
    profile_path: Optional[Path] = None,
    python_discoverer: Any | None = None,
) -> None:
        """
        Initialize the DAG builder.

        Args:
            project_path: Path to the project root directory. The seeknal/
                         directory will be searched relative to this path.
            cli_overrides: Parameter values from CLI flags (takes precedence).
            run_id: Custom run ID for parameterization.
            profile_path: Path to profiles.yml for source_defaults and connections.

        Raises:
            ValueError: If the project path contains path traversal sequences
        """
        self.project_path = Path(project_path).resolve()

        # Validate path to prevent path traversal attacks
        if ".." in Path(project_path).parts:
            raise ValueError("Invalid project path: path traversal not allowed")

        # Warn about insecure paths
        warn_if_insecure_path(
            str(self.project_path), context="DAG builder project path"
        )

        self.seeknal_dir = self.project_path / "seeknal"
        self._python_discoverer = python_discoverer
        self.python_bindings: dict[str, dict[str, str]] = {}

        # Node storage: qualified_name -> DAGNode
        self.nodes: dict[str, DAGNode] = {}

        # Edge storage
        self.edges: list[DAGEdge] = []

        # Adjacency lists for efficient graph traversal
        self._upstream: dict[str, set[str]] = defaultdict(set)  # node -> dependencies
        self._downstream: dict[str, set[str]] = defaultdict(set)  # node -> dependents

        # Errors collected during parsing
        self._parse_errors: list[str] = []
        # Python files that could not be read; build() stops on these
        self._python_file_errors: list[str] = []

        # Profile config (for default materialization settings)
        self.profile: dict[str, Any] = {}

        # Parameter resolution support
        self.cli_overrides: dict[str, Any] = cli_overrides or {}
        self.run_id: str | None = run_id

        # Profile path for source_defaults (lazy-loaded)
        self.profile_path: Optional[Path] = profile_path
        self._profile_loader: Any = None  # Lazy ProfileLoader instance

        # Common config (loaded in build())
        self._common_config: dict[str, str] | None = None

    def _merge_materialization_config(
        self,
        decorator_config: Optional[dict],
        yaml_config: Optional[dict],
        profile_config: Optional[dict] = None,
    ) -> dict:
        """
        Merge materialization configuration with priority:
        decorator > yaml > profile > defaults

        Args:
            decorator_config: Materialization config from Python decorator
            yaml_config: Materialization config from YAML override file
            profile_config: Materialization config from profile defaults

        Returns:
            Merged materialization configuration dict

        Note:
            Only non-None decorator values override lower-priority configs.
            This allows selective override (e.g., decorator sets table, inherits mode).
        """
        # Start with system defaults
        result = {
            "enabled": False,  # Default: opt-in
            "mode": "append",
            "create_table": True,
        }

        # Merge profile config (if exists)
        if profile_config:
            result.update(profile_config)

        # Merge YAML config (overrides profile)
        if yaml_config:
            result.update(yaml_config)

        # Merge decorator config (highest priority)
        if decorator_config:
            # CRITICAL: Only override non-None values
            for key, value in decorator_config.items():
                if value is not None:
                    result[key] = value

        return result

    def _load_yaml_override_for_node(self, qualified_name: str) -> Optional[dict]:
        """
        Load YAML override file for a specific node.

        Checks for a YAML file matching the node name in seeknal/ subdirectories.
        For example: 'transform.sales_forecast' -> seeknal/transforms/sales_forecast.yml

        Args:
            qualified_name: Fully qualified node name (e.g., "transform.sales_forecast")

        Returns:
            Parsed YAML data dict, or None if no override file exists
        """
        # Parse qualified name: "kind.name" -> kind, name
        parts = qualified_name.split(".", 1)
        if len(parts) != 2:
            return None

        kind, name = parts
        kind_dir = kind + "s"  # "transform" -> "transforms"

        # Look for YAML file in seeknal/{kind_dir}/{name}.yml
        yaml_path = self.seeknal_dir / kind_dir / f"{name}.yml"

        if not yaml_path.exists():
            return None

        try:
            import yaml  # ty: ignore[unresolved-import]
            with open(yaml_path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f)

            if isinstance(data, dict) and "materialization" in data:
                return data.get("materialization")

            return None

        except Exception:
            # If loading fails, just return None (don't fail on override)
            return None

    def _normalize_materializations(
        self,
        data: dict[str, Any],
        file_path: Path,
    ) -> dict[str, Any]:
        """Normalize materialization config into a ``materializations`` list.

        Handles three cases:

        1. ``materializations:`` (plural) — already a list, validate and keep
        2. ``materialization:`` (singular) — wrap in list, infer type
        3. Both present — error with migration message

        For backward compat, singular ``materialization:`` without a ``type:``
        field is treated as Iceberg (the original default).

        Args:
            data: Parsed YAML data dict (mutated in place)
            file_path: Source file path (for error messages)

        Returns:
            The (possibly mutated) data dict
        """
        has_singular = "materialization" in data
        has_plural = "materializations" in data

        if has_singular and has_plural:
            self._parse_errors.append(
                f"Both 'materialization' and 'materializations' present in "
                f"{file_path}. Use only 'materializations' (plural) for "
                f"multi-target support. Migrate: rename the key and wrap the "
                f"value in a list."
            )
            return data

        if has_plural:
            mat_list = data["materializations"]
            if not isinstance(mat_list, list):
                self._parse_errors.append(
                    f"'materializations' must be a list in {file_path}"
                )
                return data
            # Store normalized key
            data["materializations"] = mat_list
            return data

        if has_singular:
            mat = data["materialization"]
            if mat is None:
                return data
            if isinstance(mat, dict):
                # Backward compat: singular without type → Iceberg. Without a type
                # and a table it holds other settings, not a target to write to.
                is_target = "type" in mat or bool(mat.get("table"))
                if "type" not in mat:
                    mat["type"] = "iceberg"
                if is_target:
                    data["materializations"] = [mat]
            elif isinstance(mat, list):
                # Someone already used a list under singular key — accept it
                data["materializations"] = mat
            else:
                self._parse_errors.append(
                    f"'materialization' must be a dictionary or list in "
                    f"{file_path}"
                )

        return data

    def _get_profile_loader(self) -> Any:
        """Get or create a ProfileLoader instance (lazy import to avoid circular deps).

        Returns:
            ProfileLoader instance, or None if no profile_path is set.
        """
        if self._profile_loader is not None:
            return self._profile_loader
        if self.profile_path is None:
            return None
        # Lazy import to avoid circular dependency through seeknal.dag.manifest
        from seeknal.workflow.materialization.profile_loader import ProfileLoader  # ty: ignore[unresolved-import]

        self._profile_loader = ProfileLoader(profile_path=self.profile_path)
        return self._profile_loader

    def _resolve_node_templates(
        self, data: dict[str, Any], kind_str: str, *, convert_types: bool = True
    ) -> None:
        """Resolve {{ }} expressions in a node's params, transform SQL and source table.

        ``params:`` values are resolved, and a CLI override replaces a declared
        key. Transform SQL and a source's ``table:`` are then resolved using:
        1. CLI overrides (highest precedence)
        2. Resolved params from the node's params: section (defaults)
        3. Common config, functions, env vars

        Args:
            data: Parsed YAML data dict (mutated in place)
            kind_str: Node kind (e.g., "source", "transform")
            convert_types: Convert resolved param strings to bool/int/float, as
                YAML params always have. Python decorator params pass False so
                only ``{{ }}`` strings change and other values stay as written.
        """
        from seeknal.workflow.parameters.resolver import ParameterResolver  # ty: ignore[unresolved-import]

        resolved_params: dict[str, Any] = {}
        if "params" in data:
            resolver = ParameterResolver(
                cli_overrides=self.cli_overrides,
                run_id=self.run_id,
                common_config=self._common_config,
            )
            if convert_types:
                resolved_params = resolver.resolve(data["params"])
            else:
                for key, value in (data["params"] or {}).items():
                    if key in self.cli_overrides:
                        value = self.cli_overrides[key]
                    elif isinstance(value, str) and "{{" in value:
                        value = resolver.resolve_string(value)
                    resolved_params[key] = value
            data["params"] = resolved_params

        # Merge resolved params as base, CLI overrides take precedence
        resolver = ParameterResolver(
            cli_overrides={**resolved_params, **self.cli_overrides},
            run_id=self.run_id,
            common_config=self._common_config,
        )
        if isinstance(data.get("transform"), str):
            data["transform"] = resolver.resolve_string(data["transform"])
        if kind_str == "source" and isinstance(data.get("table"), str):
            data["table"] = resolver.resolve_string(data["table"])

    def _merge_source_defaults(self, data: dict[str, Any], source_type: str) -> None:
        """Merge source_defaults from profile into a source node's params.

        Shallow merge: ``{**source_defaults[type], **inline_params}``.
        Inline params always win over defaults.

        Args:
            data: Parsed YAML data dict (mutated in place)
            source_type: Source type string (e.g., "iceberg", "postgresql")
        """
        loader = self._get_profile_loader()
        if loader is None:
            return

        defaults = loader.load_source_defaults(source_type)
        if not defaults:
            return

        # Guard against params: null in YAML
        inline_params = data.get("params") or {}

        # Shallow merge: defaults first, then inline overrides
        merged = {**defaults, **inline_params}
        data["params"] = merged

    def build(self) -> None:
        """
        Build the DAG by scanning and parsing all YAML and Python files.

        This method:
        1. Discovers all *.yml files in seeknal/ subdirectories
        2. Discovers all *.py files in seeknal/ subdirectories
        3. Parses each file to extract node metadata
        4. Extracts dependencies from inputs (YAML) or ctx.ref() calls (Python)
        5. Builds the adjacency list representation

        Raises:
            ValueError: If no YAML or Python files are found
        """
        # Load common config (seeknal/common/) before parsing nodes
        common_dir = self.seeknal_dir / "common"
        if common_dir.is_dir():
            from seeknal.workflow.common.loader import load_common_config  # ty: ignore[unresolved-import]

            self._common_config = load_common_config(common_dir)

        # Discover and parse YAML files
        yaml_files = self._discover_yaml_files()

        # Discover and parse Python files
        python_files = self._discover_python_files()

        if not yaml_files and not python_files:
            raise ValueError(
                f"No YAML or Python files found in {self.seeknal_dir}. "
                "Create at least one YAML or Python file in seeknal/ subdirectories "
                "to define nodes."
            )

        # Parse YAML files
        for yaml_file in yaml_files:
            self._parse_yaml_file(yaml_file)

        # Parse Python files
        for py_file in python_files:
            self._parse_python_file(py_file)

        # A file that cannot be read has no steps, so carrying on would
        # silently drop them from the run.
        if self._python_file_errors:
            problems = self._python_file_errors + self._parse_errors
            details = "\n".join(f"  - {problem}" for problem in problems)
            raise ValueError(
                f"Could not read {len(self._python_file_errors)} Python file(s):\n{details}\n"
                "Seeknal imports each Python file to find its steps. Fix the file, or "
                "import a package that only the step's script dependencies provide "
                "inside the step's function."
            )

        # Extract dependencies and build edges
        for node in self.nodes.values():
            self._extract_dependencies(node)

        # Build adjacency lists from edges
        self._build_adjacency_lists()

    def _discover_yaml_files(self) -> list[Path]:
        """
        Discover all *.yml files in the seeknal/ directory.

        Excludes files under seeknal/common/ since those are loaded
        separately by the common config loader.

        Returns:
            List of paths to YAML files
        """
        if not self.seeknal_dir.exists():
            return []

        common_dir = self.seeknal_dir / "common"
        yaml_files = [
            f
            for f in self.seeknal_dir.glob("**/*.yml")
            if not f.is_relative_to(common_dir)
        ]
        return yaml_files

    def _discover_python_files(self) -> list[Path]:
        """
        Discover all *.py files in the seeknal/ directory tree.

        Scans all subdirectories (sources/, transforms/, feature_groups/,
        pipelines/, etc.) for Python pipeline files. Excludes common/
        and templates/ directories, as well as private files starting
        with underscore.

        Returns:
            List of paths to Python files
        """
        if not self.seeknal_dir.exists():
            return []

        common_dir = self.seeknal_dir / "common"
        templates_dir = self.seeknal_dir / "templates"

        python_files = [
            f
            for f in self.seeknal_dir.glob("**/*.py")
            if not f.is_relative_to(common_dir)
            and not f.is_relative_to(templates_dir)
            and not f.name.startswith("_")
        ]
        return python_files

    def _parse_yaml_file(self, file_path: Path) -> None:
        """
        Parse a YAML file and extract node information.

        Args:
            file_path: Path to the YAML file
        """
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f)

            if not data or not isinstance(data, dict):
                self._parse_errors.append(
                    f"Invalid YAML in {file_path}: must be a dictionary"
                )
                return

            # Extract required fields
            kind_str = data.get("kind")
            name = data.get("name")

            if not kind_str:
                self._parse_errors.append(f"Missing 'kind' field in {file_path}")
                return

            if not name:
                self._parse_errors.append(f"Missing 'name' field in {file_path}")
                return

            # Map kind string to NodeType enum
            if kind_str not in self.KIND_MAP:
                self._parse_errors.append(
                    f"Invalid kind '{kind_str}' in {file_path}. "
                    f"Valid kinds: {', '.join(self.KIND_MAP.keys())}"
                )
                return

            kind = self.KIND_MAP[kind_str]

            # Build qualified name (e.g., "source.raw_customers")
            qualified_name = f"{kind_str}.{name}"

            # Check for duplicate nodes
            if qualified_name in self.nodes:
                self._parse_errors.append(
                    f"Duplicate node '{qualified_name}' found in {file_path} "
                    f"(already defined in {self.nodes[qualified_name].file_path})"
                )
                return

            # Resolve {{ }} expressions in params, transform SQL and source table
            self._resolve_node_templates(data, kind_str)

            # Merge source_defaults from profile into source nodes
            if kind_str == "source":
                source_type = data.get("source")
                if source_type:
                    self._merge_source_defaults(data, source_type)

            # Normalize materializations (plural/singular)
            data = self._normalize_materializations(data, file_path)

            # Create node
            node = DAGNode(
                qualified_name=qualified_name,
                kind=kind,
                name=name,
                file_path=str(file_path.resolve()),
                yaml_data=data,
                description=data.get("description"),
                owner=data.get("owner"),
                tags=data.get("tags", []),
            )

            self.nodes[qualified_name] = node

        except yaml.YAMLError as e:
            self._parse_errors.append(f"Failed to parse YAML in {file_path}: {e}")
        except Exception as e:
            self._parse_errors.append(f"Error processing {file_path}: {e}")

    def _parse_python_file(self, file_path: Path) -> None:
        """
        Parse a Python file and extract decorated nodes.

        Uses the PythonPipelineDiscoverer to import the file and extract
        nodes decorated with @source, @transform, or @feature_group.

        Args:
            file_path: Path to the Python file
        """
        from seeknal.pipeline.discoverer import PythonPipelineDiscoverer  # ty: ignore[unresolved-import]

        discoverer = self._python_discoverer or PythonPipelineDiscoverer(self.project_path)

        try:
            # Parse the file to extract decorated nodes
            nodes = discoverer.parse_file(file_path)

            # Extract dependencies via AST
            deps_map = discoverer.extract_dependencies_ast(file_path)
            code_hash = discoverer.code_hash(file_path)

            for node_meta in nodes:
                kind_str = node_meta["kind"]
                name = node_meta["name"]
                dependency_name = node_meta.get("_remote_function_name", name)

                # Map kind string to NodeType enum
                if kind_str not in self.KIND_MAP:
                    self._parse_errors.append(
                        f"Invalid kind '{kind_str}' in {file_path}. "
                        f"Valid kinds: {', '.join(self.KIND_MAP.keys())}"
                    )
                    continue

                kind = self.KIND_MAP[kind_str]

                # Build qualified name
                qualified_name = f"{kind_str}.{name}"

                # Check for duplicate nodes
                if qualified_name in self.nodes:
                    self._parse_errors.append(
                        f"Duplicate node '{qualified_name}' found in {file_path} "
                        f"(already defined in {self.nodes[qualified_name].file_path})"
                    )
                    continue

                # Create yaml_data from node metadata
                yaml_data = {
                    "kind": kind_str,
                    "name": name,
                    "description": node_meta.get("description"),
                    "tags": node_meta.get("tags", []),
                }
                # The file's code decides what the step computes, so an edit to
                # it reruns the step. A Python source's function does not run.
                if kind_str != "source":
                    yaml_data["code_hash"] = code_hash

                # Add kind-specific fields
                if kind_str == "source":
                    yaml_data["source"] = node_meta.get("source", "unknown")
                    yaml_data["table"] = node_meta.get("table", "")
                    yaml_data["columns"] = node_meta.get("columns", {})
                    # Copy params (e.g., catalog_uri, warehouse for iceberg sources)
                    if "params" in node_meta:
                        yaml_data["params"] = node_meta["params"]
                    self._resolve_node_templates(yaml_data, kind_str, convert_types=False)
                    # Merge source_defaults from profile
                    source_type = yaml_data.get("source")
                    if source_type:
                        self._merge_source_defaults(yaml_data, source_type)
                elif kind_str in ("transform", "feature_group"):
                    # Include inputs from metadata
                    if "inputs" in node_meta:
                        yaml_data["inputs"] = node_meta["inputs"]
                    # Also include AST-extracted dependencies
                    if dependency_name in deps_map:
                        # Merge inputs from decorator and AST
                        existing_inputs = yaml_data.get("inputs", [])
                        ast_deps = [{"ref": d} for d in deps_map[dependency_name]]
                        # Combine, avoiding duplicates
                        all_refs = {inp["ref"]: inp for inp in existing_inputs + ast_deps}
                        yaml_data["inputs"] = list(all_refs.values())
                    elif dependency_name in deps_map:
                        # Only AST dependencies found
                        yaml_data["inputs"] = [{"ref": d} for d in deps_map[dependency_name]]

                elif kind_str == "second_order_aggregation":
                    # Copy SOA-specific fields from decorator metadata
                    yaml_data["id_col"] = node_meta.get("id_col")
                    yaml_data["feature_date_col"] = node_meta.get("feature_date_col")
                    yaml_data["application_date_col"] = node_meta.get("application_date_col")
                    yaml_data["features"] = node_meta.get("features", {})
                    # Synthesize source and inputs from ctx.ref() AST deps
                    if dependency_name in deps_map and deps_map[dependency_name]:
                        yaml_data["source"] = deps_map[dependency_name][0]
                        yaml_data["inputs"] = [{"ref": d} for d in deps_map[dependency_name]]

                if kind_str == "feature_group":
                    entity_raw = node_meta.get("entity")
                    # Normalize entity to dict format for consolidator compatibility
                    # Decorator accepts string ("customer") or dict ({"name": "customer", "join_keys": [...]})
                    if isinstance(entity_raw, str) and entity_raw:
                        yaml_data["entity"] = {
                            "name": entity_raw,
                            "join_keys": [f"{entity_raw}_id"],
                        }
                    else:
                        yaml_data["entity"] = entity_raw
                    yaml_data["features"] = node_meta.get("features", {})

                # Seconds a Python step may run (PythonExecutor)
                if node_meta.get("run_timeout") is not None:
                    yaml_data["run_timeout"] = node_meta["run_timeout"]

                # Decorator keyword params (e.g. run_day="{{ today }}") reach
                # ctx.params; a CLI override replaces a declared key.
                if kind_str != "source" and node_meta.get("params"):
                    yaml_data["params"] = node_meta["params"]
                    self._resolve_node_templates(yaml_data, kind_str, convert_types=False)

                # Handle materialization for all node types (source, transform, feature_group)
                decorator_mat = node_meta.get("materialization")
                if decorator_mat is not None:
                    # Load YAML override for this node
                    yaml_mat = self._load_yaml_override_for_node(qualified_name)
                    # Get profile defaults
                    profile_mat = self.profile.get("materialization", {})
                    # Merge configs: decorator > yaml > profile > defaults
                    merged_mat = self._merge_materialization_config(
                        decorator_mat, yaml_mat, profile_mat
                    )
                    yaml_data["materialization"] = merged_mat

                # Handle @materialize decorator list (plural)
                decorator_mats = node_meta.get("materializations")
                if decorator_mats and isinstance(decorator_mats, list):
                    # Combine with existing singular materialization if present
                    existing_list = []
                    if "materialization" in yaml_data:
                        mat = yaml_data["materialization"]
                        if isinstance(mat, dict):
                            if "type" not in mat:
                                mat["type"] = "iceberg"
                            existing_list.append(mat)
                    yaml_data["materializations"] = existing_list + decorator_mats
                elif "materialization" in yaml_data:
                    # Normalize singular to list for consistency
                    mat = yaml_data["materialization"]
                    if isinstance(mat, dict):
                        if "type" not in mat:
                            mat["type"] = "iceberg"
                        yaml_data["materializations"] = [mat]

                # Create node
                node = DAGNode(
                    qualified_name=qualified_name,
                    kind=kind,
                    name=name,
                    file_path=str(file_path.resolve()),
                    yaml_data=yaml_data,
                    description=node_meta.get("description"),
                    owner=node_meta.get("owner"),
                    tags=node_meta.get("tags", []),
                )

                self.nodes[qualified_name] = node
                if self._python_discoverer is not None:
                    self.python_bindings[qualified_name] = {
                        "node_id": qualified_name,
                        "kind": kind_str,
                        "script": file_path.relative_to(self.project_path).as_posix(),
                        "function": dependency_name,
                        "decorator_name": name,
                        "script_sha256": node_meta["_remote_source_sha256"],
                    }

        except SyntaxError as e:
            self._python_file_errors.append(f"Syntax error in {file_path}: {e}")
        except ImportError as e:
            self._python_file_errors.append(f"Import error in {file_path}: {e}")
        except Exception as e:
            self._python_file_errors.append(f"Error processing {file_path}: {e}")

    def _extract_dependencies(self, node: DAGNode) -> None:
        """
        Extract dependencies from a node's YAML data.

        Dependencies are specified in the 'inputs' field as a list of
        objects with 'ref' fields, e.g.:

        inputs:
          - ref: source.raw_data
          - ref: transform.clean_data

        Exposures use 'depends_on' instead of 'inputs':

        depends_on:
          - ref: transform.daily_revenue

        Args:
            node: Node to extract dependencies from
        """
        # Semantic models use 'model: ref(...)' for their dependency
        model_ref = node.yaml_data.get("model", "")
        if isinstance(model_ref, str) and model_ref.startswith("ref("):
            dep_ref = model_ref.strip("ref('\")")
            if dep_ref:
                edge = DAGEdge(from_node=dep_ref, to_node=node.qualified_name)
                self.edges.append(edge)

        inputs = node.yaml_data.get("inputs", [])

        # Exposures use 'depends_on' instead of 'inputs'
        if not inputs:
            inputs = node.yaml_data.get("depends_on", [])

        if not inputs:
            return

        if not isinstance(inputs, list):
            self._parse_errors.append(
                f"Invalid 'inputs' field in {node.file_path}: must be a list"
            )
            return

        for input_spec in inputs:
            if not isinstance(input_spec, dict):
                continue

            dep_ref = input_spec.get("ref")

            if not dep_ref:
                continue

            # Add edge: dep_ref -> node
            edge = DAGEdge(from_node=dep_ref, to_node=node.qualified_name)
            self.edges.append(edge)

    def _build_adjacency_lists(self) -> None:
        """Build upstream and downstream adjacency lists from edges."""
        # Initialize all nodes in adjacency lists
        for node_name in self.nodes:
            self._upstream[node_name] = set()
            self._downstream[node_name] = set()

        # Populate from edges
        for edge in self.edges:
            if edge.to_node in self._upstream:
                self._upstream[edge.to_node].add(edge.from_node)
            if edge.from_node in self._downstream:
                self._downstream[edge.from_node].add(edge.to_node)

    def get_upstream(self, node_name: str) -> set[str]:
        """
        Get immediate upstream dependencies for a node.

        Args:
            node_name: Qualified name of the node

        Returns:
            Set of qualified names that this node depends on
        """
        return self._upstream.get(node_name, set()).copy()

    def get_downstream(self, node_name: str) -> set[str]:
        """
        Get immediate downstream dependents for a node.

        Args:
            node_name: Qualified name of the node

        Returns:
            Set of qualified names that depend on this node
        """
        return self._downstream.get(node_name, set()).copy()

    def get_all_upstream(self, node_name: str) -> set[str]:
        """
        Get all upstream dependencies (transitive closure).

        Args:
            node_name: Qualified name of the node

        Returns:
            Set of all qualified names that this node transitively depends on
        """
        all_upstream: set[str] = set()
        to_visit: list[str] = [node_name]
        visited: set[str] = set()

        while to_visit:
            current = to_visit.pop()
            if current in visited:
                continue
            visited.add(current)

            for dep in self.get_upstream(current):
                if dep not in visited:
                    all_upstream.add(dep)
                    to_visit.append(dep)

        return all_upstream

    def get_all_downstream(self, node_name: str) -> set[str]:
        """
        Get all downstream dependents (transitive closure).

        Args:
            node_name: Qualified name of the node

        Returns:
            Set of all qualified names that transitively depend on this node
        """
        all_downstream: set[str] = set()
        to_visit: list[str] = [node_name]
        visited: set[str] = set()

        while to_visit:
            current = to_visit.pop()
            if current in visited:
                continue
            visited.add(current)

            for dependent in self.get_downstream(current):
                if dependent not in visited:
                    all_downstream.add(dependent)
                    to_visit.append(dependent)

        return all_downstream

    def has_cycle(self) -> bool:
        """
        Check if the DAG contains a cycle.

        Returns:
            True if a cycle exists, False otherwise
        """
        has_cycle, _ = self._detect_cycle()
        return has_cycle

    def detect_cycle(self) -> tuple[bool, list[str]]:
        """
        Detect if the DAG contains a cycle.

        Returns:
            Tuple of (has_cycle, cycle_path) where cycle_path is a list
            of node names forming the cycle (empty if no cycle)
        """
        return self._detect_cycle()

    def _detect_cycle(self) -> tuple[bool, list[str]]:
        """
        Detect cycles using DFS-based approach.

        Returns:
            Tuple of (has_cycle, cycle_path)
        """
        visited: set[str] = set()
        rec_stack: set[str] = set()
        cycle_path: list[str] = []
        path_positions: dict[str, int] = {}

        def dfs(node: str, path: list[str]) -> bool:
            """DFS traversal with cycle detection."""
            visited.add(node)
            rec_stack.add(node)
            path_positions[node] = len(path)
            path.append(node)

            # Check all downstream nodes
            for neighbor in self.get_downstream(node):
                if neighbor not in visited:
                    if dfs(neighbor, path):
                        return True
                elif neighbor in rec_stack:
                    # Found a cycle - extract cycle path
                    cycle_start = path_positions[neighbor]
                    cycle_path.extend(path[cycle_start:])
                    cycle_path.append(neighbor)
                    return True

            # Backtrack
            path.pop()
            if node in path_positions:
                del path_positions[node]
            rec_stack.remove(node)
            return False

        # Start DFS from each unvisited node
        for node_name in self.nodes:
            if node_name not in visited:
                if dfs(node_name, []):
                    return True, cycle_path

        return False, []

    def topological_sort(self) -> list[str]:
        """
        Perform topological sort using Kahn's algorithm.

        Returns:
            List of node qualified names in topological order (dependencies before dependents)

        Raises:
            CycleDetectedError: If the DAG contains a cycle
        """
        # Check for cycles first
        has_cycle, cycle_path = self._detect_cycle()
        if has_cycle:
            raise CycleDetectedError(cycle_path)

        # Kahn's algorithm
        in_degree: dict[str, int] = {node: 0 for node in self.nodes}

        # Calculate in-degrees (only count edges where both nodes exist)
        for edge in self.edges:
            if edge.to_node in in_degree and edge.from_node in in_degree:
                in_degree[edge.to_node] += 1

        # Initialize queue with nodes that have no dependencies
        queue: list[str] = [node for node, degree in in_degree.items() if degree == 0]
        result: list[str] = []

        while queue:
            # Process nodes in lexicographic order for deterministic output
            queue.sort()
            node = queue.pop(0)
            result.append(node)

            # Reduce in-degree for downstream nodes
            for dependent in self.get_downstream(node):
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)

        # Verify all nodes were processed (should not happen if cycle check passed)
        if len(result) != len(self.nodes):
            raise CycleDetectedError([], "Topological sort failed: cycle detected")

        return result

    def validate_dependencies(self) -> list[str]:
        """
        Validate that all referenced dependencies exist.

        Returns:
            List of validation error messages (empty if all valid)

        Raises:
            MissingDependencyError: If any dependency is missing
        """
        errors: list[str] = []

        for edge in self.edges:
            if edge.from_node not in self.nodes:
                error_msg = (
                    f"Node '{edge.to_node}' depends on '{edge.from_node}' "
                    f"which does not exist"
                )
                errors.append(error_msg)

        return errors

    def get_parse_errors(self) -> list[str]:
        """
        Get errors that occurred during YAML parsing.

        Returns:
            List of error messages
        """
        return self._parse_errors.copy()

    def get_node(self, qualified_name: str) -> DAGNode | None:
        """
        Get a node by its qualified name.

        Args:
            qualified_name: Fully qualified node name (e.g., "source.raw_customers")

        Returns:
            DAGNode if found, None otherwise
        """
        return self.nodes.get(qualified_name)

    def get_nodes_by_kind(self, kind: NodeType) -> list[DAGNode]:
        """
        Get all nodes of a specific kind.

        Args:
            kind: NodeType enum value

        Returns:
            List of nodes with the specified kind
        """
        return [node for node in self.nodes.values() if node.kind == kind]

    def get_node_count(self) -> int:
        """
        Get the total number of nodes in the DAG.

        Returns:
            Number of nodes
        """
        return len(self.nodes)

    def get_edge_count(self) -> int:
        """
        Get the total number of edges in the DAG.

        Returns:
            Number of edges
        """
        return len(self.edges)

    def __repr__(self) -> str:
        """String representation for debugging."""
        return (
            f"DAGBuilder(nodes={len(self.nodes)}, edges={len(self.edges)}, "
            f"path={self.seeknal_dir})"
        )


def build_dag(project_path: str | Path = ".") -> DAGBuilder:
    """
    Convenience function to build a DAG from a project.

    Args:
        project_path: Path to the project root

    Returns:
        DAGBuilder instance with built DAG

    Raises:
        ValueError: If no YAML files are found or project path is invalid
        CycleDetectedError: If the DAG contains a cycle
        MissingDependencyError: If any dependency is missing
    """
    builder = DAGBuilder(project_path)
    builder.build()

    # Validate dependencies
    errors = builder.validate_dependencies()
    if errors:
        # Extract node name and dependency name from first error message
        first_error = errors[0]
        # Error format: "Node '{node_name}' depends on '{dep_name}' which does not exist"
        import re

        match = re.search(r"Node '([^']+)' depends on '([^']+)'", first_error)
        if match:
            node_name, dep_name = match.groups()
            raise MissingDependencyError(node_name, dep_name)
        else:
            raise MissingDependencyError("unknown", "unknown")

    # Check for cycles
    has_cycle, cycle_path = builder.detect_cycle()
    if has_cycle:
        raise CycleDetectedError(cycle_path)

    return builder
