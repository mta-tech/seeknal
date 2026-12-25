"""Static declarations for remote Python pipeline discovery.

This module deliberately accepts only declarative, literal decorator metadata.
It never imports or executes bundle code.
"""

from __future__ import annotations

import ast
import copy
from dataclasses import dataclass
import math
import re
from typing import Any, NoReturn, cast


NODE_DECORATORS = frozenset(
    {"source", "transform", "feature_group", "second_order_aggregation"}
)
MATERIALIZATION_CONFIG_KEYS = frozenset(
    {
        "enabled", "table", "mode", "create_table", "unique_keys",
        "partition_by", "max_batch_bytes", "when_matched_update_if",
        "compare_columns", "when_not_matched",
    }
)
CONSTRUCTORS = frozenset(
    {"MaterializationConfig", "Materialization", "OfflineConfig", "OnlineConfig", "IcebergTable"}
)
NODE_NAME = re.compile(r"^[A-Za-z0-9_.:-]{1,256}$")


class StaticDeclarationError(ValueError):
    """A Python declaration cannot be resolved without executing bundle code."""

    def __init__(self, code: str, path: str, line: int, detail: str = "") -> None:
        self.code = code
        self.path = path
        self.line = line
        self.detail = detail
        message = f"{code} at {path}:{line}"
        if detail:
            message = f"{message}: {detail}"
        super().__init__(message)


@dataclass(frozen=True)
class PythonDeclaration:
    """One statically discovered decorated function."""

    node_id: str
    kind: str
    name: str
    function_name: str
    metadata: dict[str, Any]
    dependencies: tuple[str, ...]

def _fail(code: str, path: str, node: ast.AST, detail: str = "") -> NoReturn:
    raise StaticDeclarationError(code, path, getattr(node, "lineno", 1), detail)


def _literal(node: ast.AST, path: str) -> Any:
    """Decode JSON-domain Python literals without evaluating names or calls."""
    if isinstance(node, ast.Constant) and (
        node.value is None or isinstance(node.value, (str, bool, int, float))
    ):
        value = node.value
        if isinstance(value, int) and not isinstance(value, bool) and abs(value) > 9_007_199_254_740_991:
            _fail("invalid_metadata", path, node, "integer exceeds canonical JSON domain")
        if isinstance(value, float) and not math.isfinite(value):
            _fail("invalid_metadata", path, node, "float must be finite")
        return value
    if isinstance(node, (ast.List, ast.Tuple)):
        return [_literal(item, path) for item in node.elts]
    if isinstance(node, ast.Dict):
        result: dict[str, Any] = {}
        for index, value_node in enumerate(node.values):
            key_node = node.keys[index]
            if key_node is None:
                _fail("dynamic_metadata", path, node, "dictionary unpack is unsupported")
            key = _literal(key_node, path)
            if not isinstance(key, str) or key in result:
                _fail("invalid_metadata", path, node, "dictionary keys must be unique strings")
            result[key] = _literal(value_node, path)
        return result
    if (
        isinstance(node, ast.UnaryOp)
        and isinstance(node.op, (ast.UAdd, ast.USub))
        and isinstance(node.operand, ast.Constant)
        and isinstance(node.operand.value, (int, float))
        and not isinstance(node.operand.value, bool)
    ):
        value = node.operand.value if isinstance(node.op, ast.UAdd) else -node.operand.value
        if isinstance(value, int) and abs(value) > 9_007_199_254_740_991:
            _fail("invalid_metadata", path, node, "integer exceeds canonical JSON domain")
        if isinstance(value, float) and not math.isfinite(value):
            _fail("invalid_metadata", path, node, "float must be finite")
        return value
    _fail("dynamic_metadata", path, node, "metadata must be a JSON-domain literal")


def _call_name(call: ast.Call, path: str) -> str:
    if not isinstance(call.func, ast.Name):
        _fail("dynamic_decorator", path, call, "decorator must be an unqualified name")
    return cast(ast.Name, call.func).id


def _arguments(call: ast.Call, names: tuple[str, ...], path: str) -> dict[str, Any]:
    if len(call.args) > len(names):
        _fail("invalid_decorator", path, call, "too many positional arguments")
    values: dict[str, Any] = {}
    for index, argument in enumerate(call.args):
        values[names[index]] = _literal(argument, path)
    for keyword in call.keywords:
        if keyword.arg is None:
            _fail("dynamic_metadata", path, keyword, "**kwargs are not supported")
        assert keyword.arg is not None
        if keyword.arg in values:
            _fail("ambiguous_metadata", path, keyword, f"duplicate argument {keyword.arg!r}")
        values[keyword.arg] = _literal_or_supported_constructor(keyword.value, path)
    return values


def _literal_or_supported_constructor(node: ast.AST, path: str) -> Any:
    if not isinstance(node, ast.Call):
        return _literal(node, path)
    if not isinstance(node.func, ast.Name):
        _fail("dynamic_metadata", path, node, "unsupported metadata constructor")
    if node.func.id == "Materialization":
        return _materialization_constructor(node, path)
    if node.func.id != "MaterializationConfig":
        _fail("dynamic_metadata", path, node, "unsupported metadata constructor")
    if node.args:
        _fail("invalid_metadata", path, node, "MaterializationConfig requires keywords")
    values: dict[str, Any] = {}
    for keyword in node.keywords:
        if keyword.arg is None or keyword.arg in values:
            _fail("ambiguous_metadata", path, keyword, "invalid MaterializationConfig keywords")
        assert keyword.arg is not None
        if keyword.arg not in MATERIALIZATION_CONFIG_KEYS:
            _fail("invalid_metadata", path, keyword, "unknown MaterializationConfig field")
        value = _literal(keyword.value, path)
        if value is not None:
            values[keyword.arg] = value
    return values


def _constructor_keywords(
    call: ast.Call, path: str, allowed: set[str], defaults: dict[str, Any]
) -> dict[str, Any]:
    if call.args:
        _fail("invalid_metadata", path, call, "materialization constructors require keywords")
    values = dict(defaults)
    seen: set[str] = set()
    for keyword in call.keywords:
        if keyword.arg is None or keyword.arg in seen or keyword.arg not in allowed:
            _fail("invalid_metadata", path, keyword, "invalid materialization constructor field")
        seen.add(keyword.arg)
        values[keyword.arg] = _literal(keyword.value, path)
    return values


def _materialization_constructor(call: ast.Call, path: str) -> dict[str, Any]:
    values: dict[str, Any] = {}
    if call.args:
        _fail("invalid_metadata", path, call, "Materialization requires keywords")
    for keyword in call.keywords:
        if keyword.arg is None or keyword.arg in values or keyword.arg not in {"offline", "online", "table"}:
            _fail("invalid_metadata", path, keyword, "invalid Materialization field")
        assert keyword.arg is not None
        value = keyword.value
        if isinstance(value, ast.Constant) and value.value is None:
            continue
        if not isinstance(value, ast.Call) or not isinstance(value.func, ast.Name):
            _fail("dynamic_metadata", path, value, "Materialization children must be constructors")
        if keyword.arg == "offline" and value.func.id == "OfflineConfig":
            child = _constructor_keywords(
                value, path, {"format", "partition_by"}, {"format": "parquet", "partition_by": None}
            )
            rendered = {"format": child["format"]}
            if child["partition_by"]:
                rendered["partition_by"] = child["partition_by"]
            values["offline"] = rendered
        elif keyword.arg == "online" and value.func.id == "OnlineConfig":
            child = _constructor_keywords(
                value, path, {"enabled", "ttl_seconds"}, {"enabled": True, "ttl_seconds": None}
            )
            rendered = {"enabled": child["enabled"]}
            if child["ttl_seconds"]:
                rendered["ttl_seconds"] = child["ttl_seconds"]
            values["online"] = rendered
        elif keyword.arg == "table" and value.func.id == "IcebergTable":
            child = _constructor_keywords(
                value, path, {"namespace", "name", "catalog"}, {"catalog": "atlas"}
            )
            if "namespace" not in child or "name" not in child:
                _fail("invalid_metadata", path, value, "IcebergTable requires namespace and name")
            values["table"] = child
        else:
            _fail("dynamic_metadata", path, value, "unsupported Materialization child")
    return values


def _materialize(call: ast.Call, path: str) -> dict[str, Any]:
    values = _arguments(
        call,
        (
            "type",
            "connection",
            "table",
            "mode",
            "time_column",
            "lookback",
            "unique_keys",
            "partition_by",
            "create_table",
            "max_batch_bytes",
        ),
        path,
    )
    target_type = values.pop("type", "iceberg")
    if not isinstance(target_type, str):
        _fail("invalid_materialization", path, call, "type must be a string")
    mode = values.pop("mode", None)
    if mode is None:
        mode = "append" if target_type == "iceberg" else "full"
    table = values.pop("table", "")
    if not isinstance(table, str) or not isinstance(mode, str):
        _fail("invalid_materialization", path, call, "table and mode must be strings")
    for list_key in ("unique_keys", "partition_by"):
        if values.get(list_key) is not None:
            values[list_key] = _string_list(values[list_key], list_key, call, path)
    result = {"type": target_type, "table": table, "mode": mode}
    for key, value in values.items():
        if value is not None:
            result[key] = value
    if target_type == "iceberg":
        _validate_iceberg_config(result, call, path)
    return result


def _validate_iceberg_config(
    config: dict[str, Any], node: ast.AST, path: str
) -> None:
    """Use the installed trusted validator without evaluating bundle code."""
    from seeknal.pipeline.decorators import _validate_materialization_config

    try:
        _validate_materialization_config(config)
    except (TypeError, ValueError) as error:
        _fail("invalid_materialization", path, node, str(error))


def _validated_inline_materialization(
    kind: str, value: Any, call: ast.Call, path: str
) -> dict[str, Any] | None:
    if value is None:
        return None
    config = _mapping(value, "materialization", call, path)
    if kind != "feature_group":
        _validate_iceberg_config(config, call, path)
    return config


def _refs(function: ast.FunctionDef, path: str) -> tuple[str, ...]:
    positional = [*function.args.posonlyargs, *function.args.args]
    context_name = positional[0].arg if positional else None
    refs: list[str] = []

    class RefVisitor(ast.NodeVisitor):
        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            return

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            return

        def visit_Lambda(self, node: ast.Lambda) -> None:
            return

        def visit_Call(self, node: ast.Call) -> None:
            if isinstance(node.func, ast.Attribute) and node.func.attr == "ref":
                if (
                    context_name is None
                    or not isinstance(node.func.value, ast.Name)
                    or node.func.value.id != context_name
                ):
                    _fail(
                        "dynamic_dependency",
                        path,
                        node,
                        "dependencies must use the context argument",
                    )
                if len(node.args) != 1 or node.keywords:
                    _fail(
                        "dynamic_dependency",
                        path,
                        node,
                        "context.ref requires one literal argument",
                    )
                target = _literal(node.args[0], path)
                if not isinstance(target, str) or not target:
                    _fail(
                        "dynamic_dependency",
                        path,
                        node,
                        "context.ref target must be a nonempty string",
                    )
                if target not in refs:
                    refs.append(target)
            self.generic_visit(node)

    visitor = RefVisitor()
    for statement in function.body:
        visitor.visit(statement)
    return tuple(refs)


def _string_list(value: Any, key: str, call: ast.Call, path: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) or not item for item in value):
        _fail("invalid_metadata", path, call, f"{key} must be a list of nonempty strings")
    if len(value) != len(set(value)):
        _fail("ambiguous_metadata", path, call, f"{key} contains duplicates")
    return value


def _mapping(value: Any, key: str, call: ast.Call, path: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        _fail("invalid_metadata", path, call, f"{key} must be a mapping")
    return value


def _target_names(target: ast.AST) -> set[str]:
    if isinstance(target, ast.Name):
        return {target.id}
    if isinstance(target, (ast.Tuple, ast.List)):
        return set().union(*(_target_names(item) for item in target.elts))
    if isinstance(target, ast.Starred):
        return _target_names(target.value)
    if (
        isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and target.value.id in {"contextlib", "dataclasses"}
    ):
        return {target.value.id}
    return set()


def _pattern_names(pattern: ast.AST) -> set[str]:
    pattern_type = type(pattern).__name__
    if pattern_type == "MatchAs":
        name = getattr(pattern, "name", None)
        child = getattr(pattern, "pattern", None)
        names = {name} if name else set()
        return names | (_pattern_names(child) if child is not None else set())
    if pattern_type == "MatchStar":
        name = getattr(pattern, "name", None)
        return {name} if name else set()
    if pattern_type == "MatchMapping":
        rest = getattr(pattern, "rest", None)
        names = {rest} if rest else set()
        return names | set().union(
            *(_pattern_names(item) for item in getattr(pattern, "patterns", []))
        )
    if pattern_type == "MatchClass":
        return set().union(
            *(
                _pattern_names(item)
                for item in [
                    *getattr(pattern, "patterns", []),
                    *getattr(pattern, "kwd_patterns", []),
                ]
            )
        )
    if pattern_type in {"MatchSequence", "MatchOr"}:
        return set().union(
            *(_pattern_names(item) for item in getattr(pattern, "patterns", []))
        )
    return set()


def _provenance(
    tree: ast.Module, path: str
) -> tuple[dict[str, list[tuple[int, int, int, bool]]], set[str]]:
    import_sources = {
        "seeknal.pipeline": NODE_DECORATORS
        | {"Materialization", "OfflineConfig", "OnlineConfig", "IcebergTable"},
        "seeknal.pipeline.decorators": NODE_DECORATORS | {"materialize"},
        "seeknal.pipeline.materialization_config": {"MaterializationConfig"},
        "seeknal.pipeline.materialization": {
            "Materialization", "OfflineConfig", "OnlineConfig", "IcebergTable"
        },
    }
    protected = NODE_DECORATORS | {"materialize"} | CONSTRUCTORS
    helper_imports = {"contextmanager", "dataclass", "contextlib", "dataclasses"}
    declared_functions = {
        statement.name
        for statement in tree.body
        if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(
            isinstance(decorator, ast.Call)
            and isinstance(decorator.func, ast.Name)
            and decorator.func.id in NODE_DECORATORS
            for decorator in statement.decorator_list
        )
    }
    events: dict[str, list[tuple[int, int, int, bool]]] = {
        name: [] for name in protected | helper_imports | declared_functions
    }
    aliases: set[str] = set()
    ordinal = 0

    def bind(name: str, node: ast.AST, trusted: bool) -> None:
        nonlocal ordinal
        if name in events:
            ordinal += 1
            events[name].append(
                (
                    getattr(node, "lineno", 1),
                    getattr(node, "col_offset", 0),
                    ordinal,
                    trusted,
                )
            )

    def named_expressions(node: ast.AST) -> list[ast.NamedExpr]:
        found: list[ast.NamedExpr] = []

        class Visitor(ast.NodeVisitor):
            def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
                found.append(node)

            def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
                return

            def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                return

            def visit_ClassDef(self, node: ast.ClassDef) -> None:
                return

            def visit_Lambda(self, node: ast.Lambda) -> None:
                return

        Visitor().visit(node)
        return found

    def references_protected(value: ast.AST) -> bool:
        return any(
            (isinstance(node, ast.Name) and node.id in protected)
            or (isinstance(node, ast.Attribute) and node.attr in protected)
            for node in ast.walk(value)
        )

    def visit_statements(statements: list[ast.stmt], *, unconditional: bool) -> None:
        for statement in statements:
            if isinstance(statement, ast.ImportFrom):
                module = statement.module or ""
                if (module == "seeknal.pipeline" or module.startswith("seeknal.pipeline.")) and statement.level:
                    _fail("ambiguous_import", path, statement, "relative Seeknal imports are unsupported")
                if module == "seeknal" and any(item.name == "pipeline" for item in statement.names):
                    _fail("ambiguous_import", path, statement, "qualified Seeknal imports are unsupported")
                allowed = (
                    import_sources.get(statement.module or "", frozenset())
                    if statement.level == 0 else frozenset()
                )
                helper_names = {
                    "contextlib": {"contextmanager"},
                    "dataclasses": {"dataclass"},
                }.get(statement.module or "", set()) if statement.level == 0 else set()
                for imported in statement.names:
                    if imported.name == "*":
                        _fail("ambiguous_import", path, statement, "wildcard imports are unsupported")
                    bound = imported.asname or imported.name
                    if imported.asname and imported.name in protected:
                        _fail("ambiguous_import", path, statement, "aliased declaration imports are unsupported")
                    bind(
                        bound,
                        statement,
                        unconditional
                        and imported.asname is None
                        and (imported.name in allowed or imported.name in helper_names),
                    )
            elif isinstance(statement, ast.Import):
                for imported in statement.names:
                    if imported.name == "seeknal.pipeline" or imported.name.startswith("seeknal.pipeline."):
                        _fail("ambiguous_import", path, statement, "qualified Seeknal imports are unsupported")
                    bind(
                        imported.asname or imported.name.split(".")[0],
                        statement,
                        unconditional and imported.asname is None
                        and imported.name in {"contextlib", "dataclasses"},
                    )
            elif isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                bind(statement.name, statement, False)
                continue
            elif isinstance(statement, ast.Assign):
                for target in statement.targets:
                    for name in _target_names(target):
                        bind(name, target, False)
                        if references_protected(statement.value):
                            aliases.add(name)
            elif isinstance(statement, ast.AnnAssign):
                for name in _target_names(statement.target):
                    bind(name, statement.target, False)
                    if statement.value is not None and references_protected(statement.value):
                        aliases.add(name)
            elif isinstance(statement, ast.AugAssign):
                for name in _target_names(statement.target):
                    bind(name, statement.target, False)
            elif isinstance(statement, ast.Delete):
                for target in statement.targets:
                    for name in _target_names(target):
                        bind(name, target, False)
            elif isinstance(statement, (ast.For, ast.AsyncFor)):
                for name in _target_names(statement.target):
                    bind(name, statement.target, False)
            elif isinstance(statement, (ast.With, ast.AsyncWith)):
                for item in statement.items:
                    if item.optional_vars is not None:
                        for name in _target_names(item.optional_vars):
                            bind(name, item.optional_vars, False)
            elif isinstance(statement, ast.Try) or type(statement).__name__ == "TryStar":
                for handler in getattr(statement, "handlers", []):
                    if handler.name:
                        bind(handler.name, handler, False)
            elif type(statement).__name__ == "Match":
                for case in getattr(statement, "cases", []):
                    for name in _pattern_names(case.pattern):
                        bind(name, case.pattern, False)

            for named in named_expressions(statement):
                for name in _target_names(named.target):
                    bind(name, named.target, False)
                    if references_protected(named.value):
                        aliases.add(name)

            nested: list[list[ast.stmt]] = []
            for field in ("body", "orelse", "finalbody"):
                value = getattr(statement, field, None)
                if isinstance(value, list):
                    nested.append(value)
            if isinstance(statement, ast.Try) or type(statement).__name__ == "TryStar":
                nested.extend(handler.body for handler in getattr(statement, "handlers", []))
            if type(statement).__name__ == "Match":
                nested.extend(case.body for case in getattr(statement, "cases", []))
            for block in nested:
                visit_statements(block, unconditional=False)

    visit_statements(tree.body, unconditional=True)
    for values in events.values():
        values.sort(key=lambda event: event[:3])
    return events, aliases


def _node_metadata(
    kind: str,
    function: ast.FunctionDef,
    call: ast.Call,
    materializations: list[dict[str, Any]],
    path: str,
) -> PythonDeclaration:
    signatures = {
        "source": ("name", "source", "table", "columns", "tags", "materialization", "query", "connection"),
        "transform": ("name", "sql", "inputs", "tags", "materialization", "run_timeout"),
        "feature_group": ("name", "entity", "features", "inputs", "materialization", "tags", "run_timeout"),
        "second_order_aggregation": (
            "name", "id_col", "feature_date_col", "features", "application_date_col",
            "description", "owner", "tags", "materialization", "run_timeout",
        ),
    }
    values = _arguments(call, signatures[kind], path)
    name = values.pop("name", function.name if kind in {"transform", "feature_group"} else None)
    if not isinstance(name, str) or not name:
        _fail("invalid_decorator", path, call, f"{kind} requires a literal name")
    if not NODE_NAME.fullmatch(name) or name in {".", ".."}:
        _fail("invalid_decorator", path, call, "node name is unsafe")
    node_id = f"{kind}.{name}"
    dependencies = _refs(function, path)

    if kind == "source":
        known = {"source", "table", "columns", "tags", "materialization", "query", "connection"}
        params = {key: value for key, value in values.items() if key not in known}
        if values.get("query") is not None:
            params["query"] = values["query"]
        if values.get("connection") is not None:
            params["connection"] = values["connection"]
        columns = values.get("columns")
        tags = values.get("tags")
        materialization = values.get("materialization")
        metadata = {
            "kind": kind, "name": name, "id": node_id,
            "source": values.get("source", "csv"), "table": values.get("table", ""),
            "columns": {} if columns is None else _mapping(columns, "columns", call, path),
            "tags": [] if tags is None else _string_list(tags, "tags", call, path),
            "params": params,
            "materialization": _validated_inline_materialization(
                kind, materialization, call, path
            ),
        }
    elif kind == "transform":
        known = {"sql", "inputs", "tags", "materialization", "run_timeout"}
        inputs = values.get("inputs")
        tags = values.get("tags")
        materialization = values.get("materialization")
        run_timeout = values.get("run_timeout")
        if run_timeout is not None:
            from seeknal.pipeline.decorators import _check_run_timeout

            try:
                _check_run_timeout(run_timeout)
            except (TypeError, ValueError) as error:
                _fail("invalid_decorator", path, call, str(error))
        metadata = {
            "kind": kind, "name": name, "id": node_id,
            "sql": values.get("sql"),
            "inputs": [{"ref": item} for item in (
                [] if inputs is None else _string_list(inputs, "inputs", call, path)
            )],
            "tags": [] if tags is None else _string_list(tags, "tags", call, path),
            "params": {key: value for key, value in values.items() if key not in known},
            "materialization": _validated_inline_materialization(
                kind, materialization, call, path
            ),
            "run_timeout": run_timeout,
        }
    elif kind == "feature_group":
        known = {"entity", "features", "inputs", "materialization", "tags", "run_timeout"}
        features = values.get("features")
        inputs = values.get("inputs")
        tags = values.get("tags")
        materialization = values.get("materialization")
        run_timeout = values.get("run_timeout")
        if run_timeout is not None:
            from seeknal.pipeline.decorators import _check_run_timeout

            try:
                _check_run_timeout(run_timeout)
            except (TypeError, ValueError) as error:
                _fail("invalid_decorator", path, call, str(error))
        metadata = {
            "kind": kind, "name": name, "id": node_id,
            "entity": values.get("entity"),
            "features": {} if features is None else _mapping(features, "features", call, path),
            "inputs": [{"ref": item} for item in (
                [] if inputs is None else _string_list(inputs, "inputs", call, path)
            )],
            "materialization": _validated_inline_materialization(
                kind, materialization, call, path
            ),
            "tags": [] if tags is None else _string_list(tags, "tags", call, path),
            "params": {key: value for key, value in values.items() if key not in known},
            "run_timeout": run_timeout,
        }
    else:
        required = ("id_col", "feature_date_col", "features")
        if any(key not in values for key in required):
            _fail("invalid_decorator", path, call, "second_order_aggregation is incomplete")
        known = {
            "id_col", "feature_date_col", "features", "application_date_col",
            "description", "owner", "tags", "materialization", "run_timeout",
        }
        tags = values.get("tags")
        materialization = values.get("materialization")
        run_timeout = values.get("run_timeout")
        if run_timeout is not None:
            from seeknal.pipeline.decorators import _check_run_timeout

            try:
                _check_run_timeout(run_timeout)
            except (TypeError, ValueError) as error:
                _fail("invalid_decorator", path, call, str(error))
        metadata = {
            "kind": kind, "name": name, "id": node_id,
            "description": values.get("description"), "owner": values.get("owner"),
            "id_col": values["id_col"], "feature_date_col": values["feature_date_col"],
            "application_date_col": values.get("application_date_col"),
            "features": _mapping(values["features"], "features", call, path),
            "tags": [] if tags is None else _string_list(tags, "tags", call, path),
            "materialization": _validated_inline_materialization(
                kind, materialization, call, path
            ),
            "params": {key: value for key, value in values.items() if key not in known},
            "run_timeout": run_timeout,
        }
    if materializations:
        metadata["materializations"] = materializations
    return PythonDeclaration(
        node_id=node_id,
        kind=kind,
        name=name,
        function_name=function.name,
        metadata=copy.deepcopy(metadata),
        dependencies=dependencies,
    )


def _is_stdlib_helper(
    decorator: ast.AST,
    events: dict[str, list[tuple[int, int, int, bool]]],
    path: str,
    owner: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef,
) -> bool:
    """Recognize only directly imported, unshadowed standard-library helpers."""
    target = decorator.func if isinstance(decorator, ast.Call) else decorator
    if isinstance(target, ast.Name):
        name = target.id
        if name not in {"contextmanager", "dataclass"}:
            return False
        binding = name
    elif (
        isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and (target.value.id, target.attr) in {
            ("contextlib", "contextmanager"), ("dataclasses", "dataclass")
        }
    ):
        binding, name = target.value.id, target.attr
    else:
        return False
    if (name == "dataclass") != isinstance(owner, ast.ClassDef):
        return False
    prior = [event for event in events[binding] if event[:2] < (target.lineno, target.col_offset)]
    if not prior or not prior[-1][3]:
        return False
    if isinstance(decorator, ast.Call):
        if name != "dataclass":
            return False
        for argument in decorator.args:
            _literal(argument, path)
        for keyword in decorator.keywords:
            if keyword.arg is None:
                return False
            _literal(keyword.value, path)
    return True


def _has_declaration_signal(tree: ast.Module) -> bool:
    """Conservatively identify source-local Seeknal syntax or provenance."""
    protected = NODE_DECORATORS | {"materialize"} | CONSTRUCTORS
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in protected:
            return True
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name in protected:
                return True
        if isinstance(node, ast.arg) and node.arg in protected:
            return True
        if isinstance(node, ast.ExceptHandler) and node.name in protected:
            return True
        if isinstance(node, (ast.Global, ast.Nonlocal)) and set(node.names) & protected:
            return True
        if type(node).__name__.startswith("Match") and _pattern_names(node) & protected:
            return True
        if isinstance(node, ast.Attribute) and node.attr in protected:
            return True
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value in protected
        ):
            return True
        if isinstance(node, ast.alias) and (
            node.name.split(".")[-1] in protected
            or node.asname in protected
        ):
            return True
        if isinstance(node, ast.Import):
            if any(
                alias.name == "seeknal.pipeline"
                or alias.name.startswith("seeknal.pipeline.")
                for alias in node.names
            ):
                return True
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if module == "seeknal.pipeline" or module.startswith("seeknal.pipeline."):
                return True
            if module == "seeknal" and any(alias.name == "pipeline" for alias in node.names):
                return True
    return False


def parse_python_declarations(
    source: str | bytes, *, path: str = "<memory>"
) -> list[PythonDeclaration]:
    """Parse declarations without execution.

    Remote nodes require explicit, statically recognizable Seeknal declaration
    syntax. Opaque decorators in source files with no recognizable declaration
    signal are treated as ordinary helpers and produce no compiled node.
    """
    if isinstance(source, bytes):
        try:
            source = source.decode("utf-8")
        except UnicodeDecodeError as error:
            raise StaticDeclarationError("invalid_utf8", path, 1, str(error)) from error
    try:
        tree = ast.parse(source, filename=path)
    except SyntaxError as error:
        raise StaticDeclarationError("syntax_error", path, error.lineno or 1, error.msg) from error

    if not _has_declaration_signal(tree):
        return []

    events, aliases = _provenance(tree, path)
    protected = NODE_DECORATORS | {"materialize"} | CONSTRUCTORS
    if aliases:
        _fail("ambiguous_import", path, tree, "aliased declaration bindings are unsupported")
    allowed_protected_calls = {
        id(node)
        for statement in tree.body
        if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef))
        for decorator in statement.decorator_list
        for node in ast.walk(decorator)
        if isinstance(node, ast.Call)
    }
    for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
        if (
            isinstance(call.func, ast.Name) and call.func.id == "getattr"
            and len(call.args) >= 2 and isinstance(call.args[1], ast.Constant)
            and call.args[1].value in protected
        ):
            _fail("dynamic_decorator", path, call, "dynamic protected bindings are unsupported")
        if isinstance(call.func, ast.Name):
            if call.func.id in aliases:
                _fail("ambiguous_import", path, call, "aliased declaration imports are unsupported")
            if call.func.id in protected:
                if id(call) not in allowed_protected_calls:
                    _fail(
                        "conditional_declaration",
                        path,
                        call,
                        "Seeknal declaration calls are allowed only in top-level decorators",
                    )
                call_position = (call.lineno, call.col_offset)
                prior = [
                    event
                    for event in events[call.func.id]
                    if event[:2] < call_position
                ]
                if not prior or not prior[-1][3]:
                    _fail(
                        "untrusted_decorator",
                        path,
                        call,
                        f"{call.func.id} is not a trusted direct import at this line",
                    )

    top_level_functions = {
        id(statement)
        for statement in tree.body
        if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    for candidate in ast.walk(tree):
        if not isinstance(candidate, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        if id(candidate) in top_level_functions:
            continue
        for decorator in candidate.decorator_list:
            recognized = any(
                (isinstance(node, ast.Name) and node.id in (NODE_DECORATORS | {"materialize"} | aliases))
                or (isinstance(node, ast.Attribute) and node.attr in (NODE_DECORATORS | {"materialize"}))
                for node in ast.walk(decorator)
            )
            if recognized:
                _fail(
                    "conditional_declaration",
                    path,
                    candidate,
                    "pipeline declarations must be top-level functions",
                )
            if not _is_stdlib_helper(decorator, events, path, candidate):
                _fail(
                    "unsupported_decorator",
                    path,
                    decorator,
                    "statically unresolved decorated helper in declaration module",
                )

    declarations: list[PythonDeclaration] = []
    resolved_functions: set[tuple[str, int, int]] = set()
    seen_ids: set[str] = set()
    for statement in tree.body:
        if not isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if isinstance(statement, ast.AsyncFunctionDef):
            if statement.decorator_list and not all(
                _is_stdlib_helper(decorator, events, path, statement)
                for decorator in statement.decorator_list
            ):
                _fail("unsupported_function", path, statement, "async decorated functions are unsupported")
            continue
        node_calls: list[ast.Call] = []
        materialize_calls: list[ast.Call] = []
        other_decorators: list[ast.AST] = []
        for decorator in statement.decorator_list:
            if isinstance(decorator, ast.Name) and decorator.id in NODE_DECORATORS:
                _fail("invalid_decorator", path, decorator, "node decorator must be called")
            if not isinstance(decorator, ast.Call):
                other_decorators.append(decorator)
                continue
            if not isinstance(decorator.func, ast.Name):
                if (
                    isinstance(decorator.func, ast.Attribute)
                    and decorator.func.attr in (NODE_DECORATORS | {"materialize"})
                ):
                    _fail(
                        "dynamic_decorator",
                        path,
                        decorator,
                        "Seeknal decorators must be unqualified names",
                    )
                other_decorators.append(decorator)
                continue
            name = decorator.func.id
            if name in NODE_DECORATORS:
                node_calls.append(decorator)
            elif name == "materialize":
                materialize_calls.append(decorator)
            else:
                other_decorators.append(decorator)
        if not node_calls and not materialize_calls:
            if statement.decorator_list and not all(
                _is_stdlib_helper(decorator, events, path, statement)
                for decorator in statement.decorator_list
            ):
                _fail(
                    "unsupported_decorator",
                    path,
                    statement.decorator_list[0],
                    "statically unresolved decorated function",
                )
            continue
        if len(node_calls) != 1:
            _fail("ambiguous_declaration", path, statement, "function must have exactly one node decorator")
        if statement.decorator_list[0] is not node_calls[0]:
            _fail(
                "invalid_decorator_order",
                path,
                statement,
                "the node decorator must be outermost",
            )
        if other_decorators:
            _fail(
                "unsupported_decorator",
                path,
                other_decorators[0],
                "pipeline functions cannot use additional decorators",
            )
        declaration = _node_metadata(
            _call_name(node_calls[0], path),
            statement,
            node_calls[0],
            [_materialize(call, path) for call in reversed(materialize_calls)],
            path,
        )
        if declaration.node_id in seen_ids:
            _fail("duplicate_node", path, statement, declaration.node_id)
        seen_ids.add(declaration.node_id)
        declarations.append(declaration)
        resolved_functions.add((statement.name, statement.lineno, statement.col_offset))
    for function_name, line, column in resolved_functions:
        if not events[function_name] or events[function_name][-1][:2] != (line, column):
            _fail("ambiguous_declaration", path, tree, "declared function is rebound")
    for name in protected:
        if not events[name]:
            continue
        line, column, _ordinal, trusted = events[name][-1]
        if not trusted and (name, line, column) not in resolved_functions:
            _fail("untrusted_decorator", path, tree, "unresolved protected binding")
    return declarations


def declaration_for_binding(
    source: str | bytes,
    *,
    node_id: str,
    function_name: str | None = None,
    path: str = "<memory>",
) -> PythonDeclaration:
    """Return one exact declaration for worker binding validation."""
    matches = [item for item in parse_python_declarations(source, path=path) if item.node_id == node_id]
    if function_name is not None:
        matches = [item for item in matches if item.function_name == function_name]
    if len(matches) != 1:
        raise StaticDeclarationError("binding_mismatch", path, 1, node_id)
    return matches[0]
