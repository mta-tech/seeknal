"""Static Python declaration parser controls."""

from __future__ import annotations

import pytest

from seeknal.pipeline.declaration_ast import (
    StaticDeclarationError,
    declaration_for_binding,
    parse_python_declarations,
)
from seeknal.pipeline.discoverer import PythonPipelineDiscoverer


def test_literal_transform_preserves_compiled_and_function_identity() -> None:
    source = '''
from seeknal.pipeline import transform

@transform("governed_python", inputs=["source.raw"], run_day="{{ today }}")
def host_function(ctx):
    return ctx.ref("source.other")
'''
    declaration, = parse_python_declarations(source, path="bundle/host.py")

    assert declaration.node_id == "transform.governed_python"
    assert declaration.function_name == "host_function"
    assert declaration.dependencies == ("source.other",)
    assert declaration.metadata == {
        "kind": "transform",
        "name": "governed_python",
        "id": "transform.governed_python",
        "sql": None,
        "inputs": [{"ref": "source.raw"}],
        "tags": [],
        "params": {"run_day": "{{ today }}"},
        "materialization": None,
        "run_timeout": None,
    }
    assert declaration_for_binding(
        source,
        node_id="transform.governed_python",
        function_name="host_function",
    ) == declaration


def test_function_name_default_and_stacked_materializations() -> None:
    source = '''
from seeknal.pipeline import transform
from seeknal.pipeline.decorators import materialize
from seeknal.pipeline.materialization_config import MaterializationConfig
@transform(materialization=MaterializationConfig(enabled=True, table="atlas.ns.out"))
@materialize(type="postgresql", connection="pg", table="public.out")
@materialize(table="atlas.ns.out")
def different_function(ctx):
    return ctx.ref("source.raw")
'''
    declaration, = parse_python_declarations(source)

    assert declaration.node_id == "transform.different_function"
    assert declaration.metadata["materialization"] == {
        "enabled": True,
        "table": "atlas.ns.out",
    }
    assert declaration.metadata["materializations"] == [
        {"type": "iceberg", "table": "atlas.ns.out", "mode": "append"},
        {
            "type": "postgresql",
            "table": "public.out",
            "mode": "full",
            "connection": "pg",
        },
    ]


def test_source_and_second_order_metadata_match_runtime_shape() -> None:
    source = '''
from seeknal.pipeline import source, second_order_aggregation
@source("orders", source="postgres", connection="pg", query="select 1", custom=True)
def load_orders(): pass

@second_order_aggregation(
    "metrics", "customer_id", "order_date",
    {"amount": {"basic": ["sum"]}},
    description="literal",
)
def aggregate(ctx): return ctx.ref("source.orders")
'''
    source_decl, aggregate_decl = parse_python_declarations(source)

    assert source_decl.metadata["params"] == {
        "custom": True,
        "query": "select 1",
        "connection": "pg",
    }
    assert aggregate_decl.metadata["id_col"] == "customer_id"
    assert aggregate_decl.metadata["feature_date_col"] == "order_date"
    assert aggregate_decl.dependencies == ("source.orders",)


@pytest.mark.parametrize(
    ("source", "code"),
    [
        (
            "from seeknal.pipeline import transform\n@transform(name=NAME)\ndef run(ctx): pass",
            "dynamic_metadata",
        ),
        ("@pipeline.transform(name='x')\ndef run(ctx): pass", "dynamic_decorator"),
        (
            "from seeknal.pipeline import transform, source\n"
            "@transform(name='a')\n@source(name='b')\ndef run(ctx): pass",
            "ambiguous_declaration",
        ),
        (
            "from seeknal.pipeline import transform\n"
            "@transform(name='x', **PARAMS)\ndef run(ctx): pass",
            "dynamic_metadata",
        ),
        (
            "from seeknal.pipeline import transform\n"
            "@transform(name='x')\ndef run(ctx): return ctx.ref(NAME)",
            "dynamic_metadata",
        ),
        (
            "from seeknal.pipeline import transform\n"
            "@transform(name='x', materialization={'table':'a','table':'b'})\n"
            "def run(ctx): pass",
            "invalid_metadata",
        ),
        (
            "from seeknal.pipeline import transform\n"
            "@transform(name='x', materialization={**CONFIG})\ndef run(ctx): pass",
            "dynamic_metadata",
        ),
    ],
)
def test_dynamic_or_ambiguous_declarations_fail_closed(source: str, code: str) -> None:
    with pytest.raises(StaticDeclarationError) as error:
        parse_python_declarations(source, path="bundle/dynamic.py")
    assert error.value.code == code


def test_source_text_is_never_executed() -> None:
    source = '''
raise RuntimeError("must not execute")
from seeknal.pipeline import transform
@transform(name="safe")
def dangerous(ctx):
    raise RuntimeError("must not run")
'''
    declaration, = parse_python_declarations(source)
    assert declaration.node_id == "transform.safe"


def test_real_materialization_constructor_is_rendered_without_execution() -> None:
    source = '''
from seeknal.pipeline import feature_group, Materialization, OfflineConfig, OnlineConfig, IcebergTable
@feature_group(
    name="features",
    materialization=Materialization(
        offline=OfflineConfig(format="iceberg", partition_by=["day"]),
        online=OnlineConfig(enabled=True, ttl_seconds=60),
        table=IcebergTable(namespace="curated", name="features"),
    ),
)
def build(context): return context.ref("source.raw")
'''
    declaration, = parse_python_declarations(source)
    assert declaration.dependencies == ("source.raw",)
    assert declaration.metadata["materialization"] == {
        "offline": {"format": "iceberg", "partition_by": ["day"]},
        "online": {"enabled": True, "ttl_seconds": 60},
        "table": {"namespace": "curated", "name": "features", "catalog": "atlas"},
    }


def test_literal_metadata_matches_existing_local_discovery(tmp_path) -> None:
    pipelines = tmp_path / "seeknal" / "pipelines"
    pipelines.mkdir(parents=True)
    source = '''
from seeknal.pipeline import transform
from seeknal.pipeline.decorators import materialize
@transform(name="different", inputs=["source.raw"], tags=["literal"], run_day="fixed")
@materialize(type="postgresql", connection="pg", table="public.out")
def host_name(context): return context.ref("source.other")
'''
    path = pipelines / "host_file.py"
    path.write_text(source, encoding="utf-8")

    local, = PythonPipelineDiscoverer(tmp_path).parse_file(path)
    local = {key: value for key, value in local.items() if key != "func"}
    static, = parse_python_declarations(source, path=str(path))
    assert static.metadata == local


@pytest.mark.parametrize(
    "source",
    [
        '''import contextlib
@contextlib.contextmanager
def helper():
    yield
''',
        '''import dataclasses
@dataclasses.dataclass
class Helper:
    value: str
''',
        '''from contextlib import contextmanager
@contextmanager
def helper():
    yield
''',
        '''from dataclasses import dataclass
@dataclass
class Helper:
    value: str
''',
    ],
)
def test_stdlib_helper_decorators_are_unrelated_to_pipeline_declarations(
    source: str,
) -> None:
    assert parse_python_declarations(source) == []


def test_opaque_decorators_are_ignored_only_in_a_helper_only_module() -> None:
    helper_only = '''from functools import lru_cache

def application_helper(fn):
    return fn

@lru_cache(maxsize=4)
def cached(value):
    return value

@application_helper
def traced(value):
    return value
'''
    assert parse_python_declarations(helper_only) == []

    declaration_module = '''from functools import lru_cache
from seeknal.pipeline import transform

@lru_cache(maxsize=4)
def cached(value):
    return value

@transform(name="actual")
def actual(ctx):
    return None
'''
    with pytest.raises(StaticDeclarationError) as error:
        parse_python_declarations(declaration_module)
    assert error.value.code == "unsupported_decorator"


@pytest.mark.parametrize(
    "helper_source",
    [
        '''from contextlib import contextmanager
contextmanager = lambda function: function
@contextmanager
def helper():
    yield
''',
        '''import contextlib
contextlib = object()
@contextlib.contextmanager
def helper():
    yield
''',
    ],
)
def test_rebound_helper_names_follow_the_source_local_boundary(
    helper_source: str,
) -> None:
    assert parse_python_declarations(helper_source) == []

    declaration_source = (
        "from seeknal.pipeline import transform\n"
        + helper_source
        + '\n@transform(name="actual")\ndef actual(ctx): return None\n'
    )
    with pytest.raises(StaticDeclarationError):
        parse_python_declarations(declaration_source)


def test_proven_stdlib_helpers_remain_allowed_in_declaration_module() -> None:
    source = '''from contextlib import contextmanager
from dataclasses import dataclass
from seeknal.pipeline import transform

@dataclass
class HelperRecord:
    value: str

@contextmanager
def helper_context():
    yield HelperRecord("safe")

@transform(name="actual")
def actual(ctx):
    return None
'''
    declarations = parse_python_declarations(source)
    assert [declaration.node_id for declaration in declarations] == ["transform.actual"]


@pytest.mark.parametrize(
    "source",
    [
        '''from application_helpers import model
from seeknal.pipeline import transform

@model
class Helper:
    pass

@transform(name="actual")
def actual(ctx): return None
''',
        '''from dataclasses import dataclass
from seeknal.pipeline import transform

dataclass = lambda value: value
@dataclass
class Helper:
    pass

@transform(name="actual")
def actual(ctx): return None
''',
        '''from seeknal.pipeline import transform

def trace(fn): return fn
def outer():
    @trace
    def nested(): return None
    return nested

@transform(name="actual")
def actual(ctx): return None
''',
    ],
)
def test_declaration_module_rejects_opaque_class_or_nested_helpers(
    source: str,
) -> None:
    with pytest.raises(StaticDeclarationError) as error:
        parse_python_declarations(source)
    assert error.value.code == "unsupported_decorator"


def test_protected_local_definition_keeps_module_declaration_bearing() -> None:
    source = '''def transform(**kwargs):
    return lambda function: function

def application_helper(function):
    return function

@application_helper
def helper(value):
    return value
'''
    with pytest.raises(StaticDeclarationError) as error:
        parse_python_declarations(source)
    assert error.value.code == "unsupported_decorator"


def test_unused_direct_absolute_seeknal_import_is_an_empty_declaration_module() -> None:
    source = '''from seeknal.pipeline import transform

def ordinary_helper(value):
    return value
'''
    assert parse_python_declarations(source) == []


@pytest.mark.parametrize(
    "source",
    [
        "from seeknal.pipeline import transform as t\n",
        "from .seeknal.pipeline import transform\n",
        "import seeknal.pipeline as p\n",
        "from seeknal import pipeline\n",
        "from .seeknal import pipeline\n",
        "def transform(**kwargs): return lambda function: function\n",
        "transform = object()\n",
        "import module\nalias = getattr(module, 'transform')\n",
        (
            "import module\nalias = getattr(module, 'transform')\n"
            "@alias(name='hidden')\ndef run(ctx): return None\n"
        ),
        "alias = object.transform\n",
        "aliases = (object.transform,)\n",
        "alias: object = object.transform\n",
        "if (alias := object.transform): pass\n",
        "*aliases, = (object.transform,)\n",
    ],
)
def test_unresolved_seeknal_alias_or_protected_binding_fails_without_decorator(
    source: str,
) -> None:
    with pytest.raises(StaticDeclarationError):
        parse_python_declarations(source)


def test_unresolved_protected_binding_rejects_mixed_valid_module() -> None:
    source = '''from seeknal.pipeline import transform

source = object()

@transform(name="actual")
def actual(ctx):
    return None
'''
    with pytest.raises(StaticDeclarationError):
        parse_python_declarations(source)


def test_default_named_node_function_may_share_the_imported_decorator_name() -> None:
    source = '''from seeknal.pipeline import transform

@transform()
def transform(ctx):
    return None
'''
    declaration, = parse_python_declarations(source)
    assert declaration.node_id == "transform.transform"
    assert declaration.function_name == "transform"


@pytest.mark.parametrize(
    "source",
    [
        '''from seeknal.pipeline import transform
@transform(name="x")
def transform(ctx): return None
def transform(ctx): return "shadow"
''',
        '''from seeknal.pipeline import transform
@transform(name="x")
def implementation(ctx): return None
def implementation(ctx): return "shadow"
''',
        '''from seeknal.pipeline import transform
@transform(name="x")
def implementation(ctx): return None
implementation = object()
''',
    ],
)
def test_recognized_node_function_rejects_later_binding_shadow(source: str) -> None:
    with pytest.raises(StaticDeclarationError):
        parse_python_declarations(source)


def test_recognizable_untrusted_seeknal_syntax_never_becomes_helper_only() -> None:
    source = '''def application_helper(fn):
    return fn

@application_helper
def helper(value):
    return value

@transform(name="untrusted")
def run(ctx):
    return None
'''
    with pytest.raises(StaticDeclarationError) as error:
        parse_python_declarations(source)
    assert error.value.code == "untrusted_decorator"


@pytest.mark.parametrize(
    "source",
    [
        '''@transform(name="nested")
class Helper:
    pass
''',
        '''def outer():
    @transform(name="nested")
    def nested(ctx):
        return None
''',
        '''import seeknal.pipeline as pipeline
@pipeline.transform(name="qualified")
def run(ctx):
    return None
''',
        '''from seeknal.pipeline import transform as pipeline_node
@pipeline_node(name="aliased")
def run(ctx):
    return None
''',
    ],
)
def test_recognizable_protected_or_aliased_declarations_fail_closed(
    source: str,
) -> None:
    with pytest.raises(StaticDeclarationError):
        parse_python_declarations(source)


@pytest.mark.parametrize(
    "source",
    [
        "from seeknal.pipeline import transform as t\n@t(name='x')\ndef run(ctx): pass",
        "def transform(**kwargs): return lambda fn: fn\n@transform(name='x')\ndef run(ctx): pass",
        "@transform(name='x')\ndef run(ctx): pass\nfrom seeknal.pipeline import transform",
        "from seeknal.pipeline import transform\n(transform, other) = (lambda **k: None, None)\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nimport math as transform\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import MaterializationConfig, transform\n@transform(name='x', materialization=MaterializationConfig())\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@other\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nif True:\n @transform(name='x')\n def run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='../x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='x', inputs='source.raw')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='x')\ndef run(context): return other.ref('source.raw')",
        "from seeknal.pipeline import transform\n@transform(name='x', value=1e999)\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='x', value=9007199254740992)\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nt = transform\n@t(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@unknown(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='x', materialization={'mode':'bogus'})\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='x', materialization={'enabled':True})\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\n@transform(name='x', materialization={'table':'bad'})\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nfrom evil import *\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nfrom seeknal.pipeline.decorators import materialize\n@materialize(table='atlas.ns.out')\n@transform(name='x')\ndef run(ctx): pass",
        "if False:\n from seeknal.pipeline import transform\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform; transform = evil\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\ntransform += evil\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\ndel transform\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nif (transform := evil): pass\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\nmatch object():\n case transform: pass\n@transform(name='x')\ndef run(ctx): pass",
        "from seeknal.pipeline import transform\ntry:\n pass\nexcept* Exception as transform:\n pass\n@transform(name='x')\ndef run(ctx): pass",
    ],
)
def test_untrusted_conditional_or_wrapped_declarations_fail(source: str) -> None:
    with pytest.raises(StaticDeclarationError):
        parse_python_declarations(source)
