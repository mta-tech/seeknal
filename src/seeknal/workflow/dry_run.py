"""
Dry-run command for Seeknal workflow.

Validates YAML and Python pipeline files and previews execution.
"""

import typer
from pathlib import Path
from typing import Optional
import sys
import yaml
import ast

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from seeknal.ui.output import echo_success as _echo_success, echo_error as _echo_error, echo_warning as _echo_warning, echo_info as _echo_info
from seeknal.workflow.validators import validate_yaml_syntax, validate_schema, validate_dependencies
from seeknal.workflow.executor import execute_preview
from seeknal.utils.sql_names import (
    quote_identifier,
    quote_literal,
    quote_relation,
    set_secret_setting,
)

# Default options
DEFAULT_LIMIT = 10
DEFAULT_TIMEOUT = 30


def is_python_file(file_path: Path) -> bool:
    """Check if file is a Python pipeline file.

    Args:
        file_path: Path to check

    Returns:
        True if .py file
    """
    return file_path.suffix == ".py"


def validate_python_syntax(file_path: Path) -> dict:
    """Validate Python syntax and extract metadata.

    Args:
        file_path: Path to Python file

    Returns:
        Dictionary with metadata (name, kind, description, dependencies)

    Raises:
        ValueError: If syntax is invalid or required elements missing
    """
    try:
        content = file_path.read_text()
        tree = ast.parse(content, filename=str(file_path))
    except SyntaxError as e:
        raise ValueError(f"Python syntax error at line {e.lineno}: {e.msg}")
    except Exception as e:
        raise ValueError(f"Failed to read Python file: {e}")

    # Extract PEP 723 metadata
    pep723_metadata = extract_pep723_metadata(content)

    # Check for required dependencies
    dependencies = pep723_metadata.get("dependencies", [])
    required_deps = ["pandas", "duckdb"]
    missing_deps = [dep for dep in required_deps if dep not in dependencies]
    if missing_deps:
        _echo_warning(f"Missing recommended dependencies: {', '.join(missing_deps)}")

    # Find transform/source/feature_group decorators
    transform_info = extract_decorators(tree)

    if not transform_info:
        raise ValueError(
            "No pipeline decorator found. Expected @source, @transform, @feature_group, or @second_order_aggregation decorator"
        )

    return {
        "name": transform_info.get("name"),
        "kind": transform_info.get("kind", "transform"),
        "description": transform_info.get("description", ""),
        "dependencies": dependencies,
        "pep723": pep723_metadata
    }


def extract_pep723_metadata(content: str) -> dict:
    """Extract PEP 723 inline script metadata.

    Args:
        content: Python file content

    Returns:
        Dictionary with PEP 723 metadata
    """
    lines = content.split("\n")
    metadata = {}
    in_header = False
    in_dependencies = False
    deps_buffer = []

    for line in lines:
        if line.strip() == "# /// script":
            in_header = True
            continue
        if in_header:
            if line.strip() == "# ///":
                # End of header, process any accumulated deps
                if deps_buffer:
                    import re
                    deps_str = "\n".join(deps_buffer)
                    # Extract package names from quotes
                    deps = []
                    for match in re.finditer(r'"([^"]+)"', deps_str):
                        deps.append(match.group(1))
                    if deps:
                        metadata["dependencies"] = deps
                break

            # Parse dependencies (multi-line)
            if line.strip().startswith("# dependencies"):
                in_dependencies = True
                # Check if list starts on same line
                if "[" in line:
                    deps_buffer.append(line)
                continue

            if in_dependencies:
                deps_buffer.append(line)
                # Check if list ends on this line
                if "]" in line:
                    in_dependencies = False
                continue

            # Parse other fields
            elif "requires-python" in line:
                version_match = line.find('"')
                if version_match > 0:
                    try:
                        version = line[version_match:].split('"')[1]
                        metadata["requires_python"] = version
                    except:
                        pass

    return metadata


def extract_decorators(tree: ast.AST) -> dict:
    """Extract pipeline decorator information.

    Args:
        tree: AST tree

    Returns:
        Dictionary with decorator info (name, kind, description)
    """
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            # Check decorators
            for decorator in node.decorator_list:
                # Handle @decorator(args) or @decorator
                decorator_name = None
                decorator_args = {}

                if isinstance(decorator, ast.Call):
                    # @transform(name="foo")
                    if isinstance(decorator.func, ast.Name):
                        decorator_name = decorator.func.id
                        # Extract keyword arguments
                        for keyword in decorator.keywords:
                            if isinstance(keyword.value, ast.Constant):
                                decorator_args[keyword.arg] = keyword.value.value
                elif isinstance(decorator, ast.Name):
                    # @transform
                    decorator_name = decorator.id

                # Check if it's a pipeline decorator
                if decorator_name in ["source", "transform", "feature_group", "second_order_aggregation"]:
                    docstring = ast.get_docstring(node)
                    return {
                        "kind": decorator_name,
                        "name": decorator_args.get("name", node.name),
                        "description": decorator_args.get("description", docstring or ""),
                        "function_name": node.name
                    }

    return {}


def validate_draft_file(file_path: str) -> Path:
    """Validate draft file exists and is readable.

    Args:
        file_path: Path to draft YAML file

    Returns:
        Path object

    Raises:
        typer.Exit: If file doesn't exist or isn't readable
    """
    path = Path(file_path)

    if not path.exists():
        _echo_error(f"File not found: {file_path}")
        raise typer.Exit(1)

    if not path.is_file():
        _echo_error(f"Not a file: {file_path}")
        raise typer.Exit(1)

    return path


def dry_run_command(
    file_path: str = typer.Argument(..., help="Path to YAML or Python pipeline file"),
    limit: int = typer.Option(DEFAULT_LIMIT, "--limit", "-l", help="Row limit for preview (default: 10)"),
    timeout: int = typer.Option(DEFAULT_TIMEOUT, "--timeout", "-t", help="Query timeout in seconds (default: 30)"),
    schema_only: bool = typer.Option(False, "--schema-only", "-s", help="Validate schema only, skip execution"),
):
    """Validate YAML/Python and preview execution.

    Performs comprehensive validation:
    - YAML files: syntax, schema, dependencies, preview
    - Python files: PEP 723 metadata, decorators, imports, syntax

    Examples:
        # Validate YAML file
        $ seeknal dry-run draft_feature_group_user_behavior.yml

        # Validate Python file
        $ seeknal dry-run seeknal/pipelines/enriched_sales.py

        # Preview with 5 rows
        $ seeknal dry-run draft_transform.yml --limit 5

        # Schema validation only (no execution)
        $ seeknal dry-run draft_source.yml --schema-only
    """
    # Validate file exists
    draft_path = validate_draft_file(file_path)

    # Detect file type
    is_py = is_python_file(draft_path)

    if is_py:
        dry_run_python(draft_path, file_path, limit, timeout, schema_only)
    else:
        dry_run_yaml(draft_path, file_path, limit, timeout, schema_only)


def _resolve_source_path(table: str, project_path: Path) -> Path:
    """Resolve a source table path against project root.

    Args:
        table: Table path (relative or absolute)
        project_path: Project root path

    Returns:
        Resolved absolute Path
    """
    table_path = Path(table)
    if not table_path.is_absolute():
        table_path = project_path / table_path
    return table_path


def _load_source_data(node_meta: dict, project_path: Path):
    """Load data from a source node's configuration for preview.

    Supports all Seeknal source types:
    - File-based: csv, parquet, json, jsonl, hive
    - Database: sqlite, postgresql/postgres, starrocks, iceberg

    Args:
        node_meta: Node metadata from @source decorator
        project_path: Project root path for resolving relative paths

    Returns:
        pandas DataFrame or None if loading fails
    """
    source_type = node_meta.get("source", "").lower()
    table = node_meta.get("table", "")
    params = node_meta.get("params", {})

    if not table and source_type not in ("postgresql", "postgres", "starrocks", "iceberg"):
        return None

    # File-based sources
    if source_type in ("csv", "parquet", "json", "jsonl", "excel", "hive"):
        return _load_file_source(source_type, table, params, project_path)

    # SQLite
    if source_type == "sqlite":
        return _load_sqlite_source(table, params, project_path)

    # PostgreSQL
    if source_type in ("postgresql", "postgres"):
        return _load_postgresql_source(table, params, project_path)

    # StarRocks
    if source_type == "starrocks":
        return _load_starrocks_source(table, params)

    # Iceberg
    if source_type == "iceberg":
        return _load_iceberg_source(table, params)

    _echo_warning(f"Source type '{source_type}' not supported for dry-run preview")
    return None


def _load_file_source(source_type: str, table: str, params: dict, project_path: Path):
    """Load file-based source data using DuckDB."""
    import duckdb

    table_path = _resolve_source_path(table, project_path)
    if not table_path.exists():
        _echo_warning(f"Source file not found: {table_path}")
        return None

    path_sql = quote_literal(table_path.resolve())
    con = duckdb.connect()

    try:
        if source_type == "csv":
            delimiter = params.get("delimiter", "")
            if delimiter:
                result = con.execute(
                    f"SELECT * FROM read_csv({path_sql}, delim={quote_literal(delimiter)})"
                )
            else:
                result = con.execute(f"SELECT * FROM read_csv_auto({path_sql})")

        elif source_type == "parquet":
            result = con.execute(f"SELECT * FROM read_parquet({path_sql})")

        elif source_type in ("json", "jsonl"):
            json_format = params.get("format", "auto")
            if source_type == "jsonl" or json_format == "newline":
                result = con.execute(
                    f"SELECT * FROM read_json_auto({path_sql}, format='newline_delimited')"
                )
            elif json_format == "array":
                result = con.execute(
                    f"SELECT * FROM read_json_auto({path_sql}, format='array')"
                )
            else:
                result = con.execute(f"SELECT * FROM read_json_auto({path_sql})")

        elif source_type == "excel":
            try:
                con.execute("LOAD spatial")
            except Exception:
                con.execute("INSTALL spatial; LOAD spatial;")
            sheet_name = params.get("sheet_name", "")
            if sheet_name:
                result = con.execute(f"SELECT * FROM st_read({path_sql}, layer={quote_literal(sheet_name)})")
            else:
                result = con.execute(f"SELECT * FROM st_read({path_sql})")

        elif source_type == "hive":
            # Hive: detect file type from extension
            ext = table_path.suffix.lower()
            if ext in (".parquet", ".pq"):
                result = con.execute(f"SELECT * FROM read_parquet({path_sql})")
            elif ext == ".csv":
                result = con.execute(f"SELECT * FROM read_csv_auto({path_sql})")
            else:
                _echo_warning(f"Cannot detect file format for hive source: {ext}")
                con.close()
                return None
        else:
            con.close()
            return None

        df = result.df()
        con.close()
        return df

    except Exception as e:
        con.close()
        _echo_warning(f"Could not load {source_type} source: {e}")
        return None


def _load_sqlite_source(table: str, params: dict, project_path: Path):
    """Load SQLite source data using DuckDB."""
    import duckdb

    db_path = params.get("path", table)
    query_table = table

    # If table looks like a file path, treat it as db_path
    if table.endswith((".db", ".sqlite", ".sqlite3")):
        db_path = table
        query_table = params.get("table", "main")

    resolved_path = _resolve_source_path(db_path, project_path)
    if not resolved_path.exists():
        _echo_warning(f"SQLite database not found: {resolved_path}")
        return None

    con = duckdb.connect()
    try:
        con.execute("INSTALL sqlite; LOAD sqlite;")
        con.execute(f"ATTACH {quote_literal(resolved_path)} AS sqlite_db (TYPE sqlite)")
        schema = params.get("schema", "main")
        full_table = f"sqlite_db.{quote_relation(query_table)}"
        if schema != "main":
            full_table = f"sqlite_db.{quote_identifier(schema)}.{quote_relation(query_table)}"
        df = con.execute(f"SELECT * FROM {full_table}").df()
        con.close()
        return df
    except Exception as e:
        con.close()
        _echo_warning(f"Could not load SQLite source: {e}")
        return None


def _load_postgresql_source(table: str, params: dict, project_path: Path):
    """Load PostgreSQL source data using DuckDB postgres extension."""
    import duckdb

    connection_name = params.get("connection", "")
    query = params.get("query", "")

    # Resolve connection config from profiles or inline params
    conn_params = dict(params)
    if connection_name:
        try:
            from seeknal.workflow.materialization.profile_loader import ProfileLoader  # ty: ignore[unresolved-import]
            loader = ProfileLoader()
            profile = loader.load_connection_profile(connection_name)
            # The saved password belongs to the saved server, not to one this file names.
            moved = [k for k in ("host", "port") if k in params and params[k] != profile.get(k)]
            if moved and profile.get("password") and not params.get("password"):
                _echo_warning(
                    f"PostgreSQL: '{connection_name}' is saved for another server, and this file "
                    f"changes its {' and '.join(moved)} - skipping preview"
                )
                return None
            # Profile as base, inline params override
            for key, val in conn_params.items():
                profile[key] = val
            conn_params = profile
        except Exception as e:
            _echo_warning(f"Could not load connection profile '{connection_name}': {e}")

    host = conn_params.get("host", "localhost")
    port = conn_params.get("port", 5432)
    user = conn_params.get("user", "")
    password = conn_params.get("password", "")
    database = conn_params.get("database", "")

    if not database:
        _echo_warning("PostgreSQL: no database configured — skipping preview")
        return None

    from seeknal.connections.postgresql import (  # ty: ignore[unresolved-import]
        attach_postgres,
        libpq_quote,
        mask_password,
        needs_empty_password,
    )

    dsn = f"host={libpq_quote(str(host))} port={libpq_quote(str(port))} dbname={libpq_quote(str(database))}"
    if user:
        dsn += f" user={libpq_quote(str(user))}"
    if password or needs_empty_password(str(host), password):
        dsn += f" password={libpq_quote(str(password))}"
    dsn += " connect_timeout=5"

    con = duckdb.connect()
    try:
        con.execute("INSTALL postgres; LOAD postgres;")
        attach_postgres(con, dsn, "pg_db", read_only=True)

        if query:
            df = con.execute(f"SELECT * FROM postgres_query('pg_db', {quote_literal(query)})").df()
        elif table:
            df = con.execute(f"SELECT * FROM pg_db.{quote_relation(table)}").df()
        else:
            con.close()
            _echo_warning("PostgreSQL: no table or query specified")
            return None

        con.close()
        return df
    except Exception as e:
        con.close()
        _echo_warning(f"Could not load PostgreSQL source: {mask_password(str(e))}")
        _echo_info("Check connection config or use 'seeknal run' for full execution")
        return None


def _load_starrocks_source(table: str, params: dict):
    """Load StarRocks source data using pymysql."""
    try:
        import pymysql
        import pandas as pd
    except ImportError:
        _echo_warning("StarRocks preview requires pymysql: pip install pymysql")
        return None

    host = params.get("host", "localhost")
    port = int(params.get("port", 9030))
    user = params.get("user", "root")
    password = params.get("password", "")
    database = params.get("database", "")
    query = params.get("query", "")

    if not database:
        _echo_warning("StarRocks: no database configured — skipping preview")
        return None

    try:
        conn = pymysql.connect(
            host=host, port=port, user=user, password=password,
            database=database, connect_timeout=5
        )
        sql = query if query else f"SELECT * FROM {table}"
        df = pd.read_sql(sql, conn)
        conn.close()
        return df
    except Exception as e:
        _echo_warning(f"Could not load StarRocks source: {e}")
        _echo_info("Check connection config or use 'seeknal run' for full execution")
        return None


def _get_iceberg_token() -> str | None:
    """Get OAuth2 bearer token from Keycloak if credentials are configured."""
    import json
    import os
    import urllib.request

    token_url = os.getenv("KEYCLOAK_TOKEN_URL", "")
    client_id = os.getenv("KEYCLOAK_CLIENT_ID", "")
    client_secret = os.getenv("KEYCLOAK_CLIENT_SECRET", "")

    if not (token_url and client_id and client_secret):
        return None

    try:
        token_data = (
            f"grant_type=client_credentials"
            f"&client_id={client_id}"
            f"&client_secret={client_secret}"
        ).encode()
        req = urllib.request.Request(token_url, data=token_data)
        resp = json.loads(urllib.request.urlopen(req, timeout=10).read())
        return resp["access_token"]
    except Exception:
        return None


def _load_iceberg_source(table: str, params: dict):
    """Load Iceberg source data using DuckDB iceberg extension.

    S3 credentials are configured via SET statements (the canonical DuckDB
    pattern used by DuckDBIcebergExtension.configure_s3), NOT via the ATTACH
    SECRET keyword which references named secret objects.
    """
    import duckdb
    import os

    from seeknal.utils.lakekeeper import (
        TOKEN_WITHHELD,
        lakekeeper_uri_from_env,
        may_receive_token,
    )

    catalog_uri = params.get("catalog_uri", lakekeeper_uri_from_env())
    warehouse = params.get("warehouse", os.environ.get("LAKEKEEPER_WAREHOUSE", ""))

    if not catalog_uri:
        _echo_warning("Iceberg: no catalog_uri configured — skipping preview")
        _echo_info("Set LAKEKEEPER_URI env var or add catalog_uri to params")
        return None

    from seeknal.integrations.atlas_governance import local_read_refused

    if local_read_refused(str(catalog_uri)):
        from seeknal.integrations.atlas_config import refusal_wording

        reason, way_out = refusal_wording()
        _echo_warning(
            f"Iceberg: this may be an Atlas table, which a local run cannot read {reason}"
            " — skipping preview"
        )
        _echo_info(way_out)
        return None

    con = duckdb.connect()
    try:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("INSTALL iceberg; LOAD iceberg;")

        # Configure S3 credentials via SET (same pattern as DuckDBIcebergExtension)
        s3_endpoint = os.environ.get("AWS_ENDPOINT_URL", "")
        s3_region = os.environ.get("AWS_REGION", "us-east-1")
        s3_key = os.environ.get("AWS_ACCESS_KEY_ID", "")
        s3_secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "")

        if s3_endpoint:
            endpoint = s3_endpoint.replace("https://", "").replace("http://", "")
            con.execute(f"SET s3_endpoint = {quote_literal(endpoint)}")
            con.execute("SET s3_url_style = 'path'")
            if s3_endpoint.startswith("http://"):
                con.execute("SET s3_use_ssl = false")
        if s3_region:
            con.execute(f"SET s3_region = {quote_literal(s3_region)}")
        if s3_key:
            set_secret_setting(con.execute, "s3_access_key_id", s3_key)
        if s3_secret:
            set_secret_setting(con.execute, "s3_secret_access_key", s3_secret)

        # Get OAuth2 token if Keycloak credentials are available
        bearer_token = None
        if may_receive_token(catalog_uri):
            bearer_token = _get_iceberg_token()
        else:
            _echo_warning(TOKEN_WITHHELD)

        # Build catalog endpoint URL (add /catalog if not present)
        catalog_url = catalog_uri.rstrip("/")
        if "/catalog" not in catalog_url:
            catalog_url = f"{catalog_url}/catalog"

        # ATTACH catalog with auth (OAuth2 token or none)
        if bearer_token:
            auth_opts = f"AUTHORIZATION_TYPE 'oauth2', TOKEN {quote_literal(bearer_token)}"
        else:
            auth_opts = "AUTHORIZATION_TYPE 'none'"

        attach_name = warehouse if warehouse else "iceberg_cat"
        attach_sql = (
            f"ATTACH {quote_literal(warehouse)} AS iceberg_cat ("
            f"TYPE ICEBERG, ENDPOINT {quote_literal(catalog_url)}, {auth_opts})"
        ) if warehouse else (
            f"ATTACH '' AS iceberg_cat ("
            f"TYPE ICEBERG, ENDPOINT {quote_literal(catalog_url)}, {auth_opts})"
        )

        con.execute(attach_sql)

        # Normalize table name: if 3-part (catalog.namespace.table), strip
        # the catalog prefix since we've attached our own catalog alias.
        parts = table.split(".")
        if len(parts) == 3:
            query_table = f"iceberg_cat.{quote_identifier(parts[1])}.{quote_identifier(parts[2])}"
        elif len(parts) == 2:
            query_table = f"iceberg_cat.{quote_identifier(parts[0])}.{quote_identifier(parts[1])}"
        else:
            query_table = f"iceberg_cat.{quote_identifier(table)}"

        df = con.execute(f"SELECT * FROM {query_table}").df()
        con.close()
        return df
    except Exception as e:
        con.close()
        _echo_warning(f"Could not load Iceberg source: {e}")
        _echo_info("Check Iceberg/Lakekeeper config or use 'seeknal run' for full execution")
        return None


def dry_run_python(file_path: Path, file_path_str: str, limit: int, timeout: int, schema_only: bool):
    """Dry-run for Python pipeline files.

    Args:
        file_path: Path object
        file_path_str: Original file path string
        limit: Row limit for preview
        timeout: Query timeout
        schema_only: Skip execution
    """
    _echo_info("Validating Python pipeline...")

    # Step 1: Python syntax validation
    try:
        metadata = validate_python_syntax(file_path)
        _echo_success("Python syntax valid")
    except ValueError as e:
        _echo_error(f"Python validation failed: {e}")
        raise typer.Exit(1)
    except Exception as e:
        _echo_error(f"Validation error: {e}")
        raise typer.Exit(1)

    # Step 2: Show metadata
    _echo_info(f"Node name: {metadata.get('name')}")
    _echo_info(f"Node kind: {metadata.get('kind')}")
    if metadata.get('description'):
        _echo_info(f"Description: {metadata['description']}")

    deps = metadata.get('dependencies', [])
    if deps:
        _echo_info(f"Dependencies: {', '.join(deps)}")

    requires_python = metadata.get('pep723', {}).get('requires_python')
    if requires_python:
        _echo_info(f"Requires Python: {requires_python}")

    # Step 3: Check for ctx.ref() calls
    try:
        content = file_path.read_text()
        if 'ctx.ref(' in content:
            import re
            refs = re.findall(r'ctx\.ref\(["\']([^"\']+)["\']\)', content)
            if refs:
                _echo_info(f"References: {', '.join(refs)}")
                for ref in refs:
                    # Check if it's a valid node reference (kind.name)
                    if '.' in ref:
                        parts = ref.split('.')
                        if len(parts) == 2:
                            _echo_info(f"  - {ref}: ✓ Valid reference format")
                        else:
                            _echo_warning(f"  - {ref}: Unexpected format")
                    else:
                        _echo_warning(f"  - {ref}: Should be qualified (e.g., 'source.raw_data')")
    except Exception as e:
        _echo_warning(f"Could not analyze references: {e}")

    # Step 4: Preview execution (unless schema-only)
    if not schema_only:
        _echo_info(f"Executing preview (limit {limit} rows)...")

        try:
            import time
            import importlib.util
            from pathlib import Path as PathLib

            # Get project paths
            project_path = PathLib.cwd()
            target_path = project_path / "target"

            # Import PipelineContext
            sys.path.insert(0, str(PathLib(__file__).parent.parent.parent))
            # As in `seeknal run`, the file may import packages from the project root
            sys.path.insert(0, str(project_path))
            from seeknal.pipeline.context import PipelineContext

            # Create execution context
            ctx = PipelineContext(
                project_path=project_path,
                target_dir=target_path,
                config={},
                params=dict(metadata.get("params", {}) or {}),
                node_id=metadata.get("id"),
                node_kind=metadata.get("kind"),
                node_meta=dict(metadata),
            )

            # Import and execute the pipeline function
            spec = importlib.util.spec_from_file_location("pipeline_module", str(file_path))
            module = importlib.util.module_from_spec(spec)

            # Execute the module to register decorators
            spec.loader.exec_module(module)

            # Use Python function name (not decorator name=) for module lookup
            func_name = metadata.get('function_name') or metadata.get('name')
            func = getattr(module, func_name)

            start_time = time.time()
            result = func(ctx)
            duration = time.time() - start_time

            # For source nodes with pass body, load data from source config
            if result is None and metadata.get('kind') == 'source':
                node_meta = getattr(func, '_seeknal_node', None)
                if node_meta:
                    result = _load_source_data(node_meta, project_path)

            # Display preview
            if result is not None:
                import pandas as pd

                # Convert non-DataFrame results to pandas for display
                result_df = None
                if isinstance(result, pd.DataFrame):
                    result_df = result
                else:
                    # Try pyarrow Table
                    try:
                        import pyarrow as pa
                        if isinstance(result, pa.Table):
                            result_df = result.to_pandas()
                    except ImportError:
                        pass

                    # Try DuckDB relation
                    if result_df is None:
                        try:
                            if hasattr(result, 'df'):
                                result_df = result.df()
                        except Exception:
                            pass

                if result_df is not None:
                    preview_df = result_df.head(limit)
                    _echo_info(f"Preview ({len(result_df)} total rows, showing {min(limit, len(result_df))}):")
                    typer.echo(preview_df.to_string(index=False))
                else:
                    _echo_info(f"Result type: {type(result).__name__}")
                    _echo_info(f"Result: {str(result)[:200]}")
            else:
                _echo_warning("No preview data available")
                _echo_info("Use 'seeknal run' for full execution")

            ctx.close()
            _echo_success(f"Preview completed in {duration:.1f}s")

        except ImportError as e:
            _echo_warning(f"Preview skipped (missing dependency): {e}")
            _echo_info(f"Install missing dependencies and try again")
        except FileNotFoundError as e:
            _echo_warning(f"Preview skipped (upstream data not found): {e}")
            _echo_info(f"Ensure upstream nodes are executed first, or use 'seeknal run' for full pipeline")
        except Exception as e:
            _echo_warning(f"Preview failed: {e}")
            _echo_info(f"Use 'seeknal run --nodes {metadata.get('name')}' to execute in full pipeline")
    else:
        _echo_info("Schema-only mode: execution skipped")
        _echo_info(f"Use 'seeknal run --nodes {metadata.get('name')}' to execute")


def dry_run_yaml(file_path: Path, file_path_str: str, limit: int, timeout: int, schema_only: bool):
    """Dry-run for YAML pipeline files.

    Args:
        file_path: Path object
        file_path_str: Original file path string
        limit: Row limit for preview
        timeout: Query timeout
        schema_only: Skip execution
    """
    _echo_info("Validating YAML...")

    # Step 1: YAML syntax validation
    try:
        yaml_data = validate_yaml_syntax(file_path)
        _echo_success("YAML syntax valid")
    except typer.Exit:
        raise
    except Exception as e:
        _echo_error(f"YAML validation failed: {e}")
        raise typer.Exit(1)

    # Step 2: Schema validation
    try:
        validate_schema(yaml_data)
        _echo_success("Schema validation passed")
    except typer.Exit:
        raise
    except Exception as e:
        _echo_error(f"Schema validation failed: {e}")
        raise typer.Exit(1)

    # Step 3: Dependency validation
    try:
        validate_dependencies(yaml_data)
        _echo_success("Dependency check passed")
    except Exception as e:
        # Dependency issues are warnings, not errors
        _echo_warning(f"Dependency warning: {e}")

    # Step 4: Preview execution (unless schema-only)
    if not schema_only:
        _echo_info(f"Executing preview (limit {limit} rows)...")

        try:
            result = execute_preview(yaml_data, file_path, limit, timeout)

            if result and result.get("failed"):
                _echo_warning("Preview failed (see above). Correct the file, then run this check again")
            elif result and (result.get("schema_only") or result.get("preview_available") is False):
                _echo_warning("No data to preview (see above)")
                _echo_info(f"Run 'seeknal apply {file_path_str}' to apply")
            elif result:
                _echo_success(f"Preview completed in {result.get('duration', 0):.1f}s")
                _echo_info(f"Run 'seeknal apply {file_path_str}' to apply")
            else:
                _echo_warning("No preview available for this node type")
                _echo_info(f"Run 'seeknal apply {file_path_str}' to apply")
        except typer.Exit:
            raise
        except Exception as e:
            _echo_error(f"Execution failed: {e}")
            raise typer.Exit(1)
    else:
        _echo_info("Schema-only mode: execution skipped")
        _echo_info(f"Run 'seeknal apply {file_path_str}' to apply")


if __name__ == "__main__":
    typer.run(dry_run_command)
