"""
Tests for the Atlas pre-run access enforcement hooked into ``seeknal run``.

These exercise the enforcement at the hook level (``_enforce_pre_run``) and the pure
``_source_fqtn`` resolver -- no data is materialized and no DAG is built. A fake gate
stands in for the live Atlas backend, and ``create_governance_gate_from_env`` is
monkeypatched on ``seeknal.cli.main`` so the gate-None / deny / allow paths are
covered without ATLAS_API_URL or a network.
"""

from __future__ import annotations

from typing import Any

import pytest

from seeknal.cli import main as main_module
from seeknal.dag.manifest import NodeType
from seeknal.integrations.atlas_client import AtlasPolicyDenied


class _FakeNode:
    """Minimal stand-in for a DAG node exposing ``config`` and ``node_type``."""

    def __init__(self, node_type: NodeType, config: dict[str, Any]) -> None:
        self.node_type = node_type
        self.kind = node_type
        self.config = config


class _FakeDAG:
    """Minimal stand-in for the DAG builder exposing ``nodes`` by id."""

    def __init__(self, nodes: dict[str, _FakeNode]) -> None:
        self.nodes = nodes


class _FakeGate:
    """Records ``enforce_access`` calls; optionally denies a named resource."""

    def __init__(self, deny: str | None = None) -> None:
        self.deny = deny
        self.calls: list[dict[str, Any]] = []

    def enforce_access(self, *, resource: str, action: str, actor: str | None) -> Any:
        self.calls.append({"resource": resource, "action": action, "actor": actor})
        if self.deny is not None and resource == self.deny:
            raise AtlasPolicyDenied(f"denied {action} on {resource}")
        return object()


# -- _source_fqtn ------------------------------------------------------------


def test_source_fqtn_iceberg_three_part_table_used_verbatim() -> None:
    node = _FakeNode(
        NodeType.SOURCE,
        {"source": "iceberg", "table": "atlas.qa_iceberg.signal_events"},
    )
    assert main_module._source_fqtn(node) == "atlas.qa_iceberg.signal_events"


def test_source_fqtn_prepends_warehouse_from_params() -> None:
    node = _FakeNode(
        NodeType.SOURCE,
        {"source": "iceberg", "table": "qa.events", "params": {"warehouse": "seeknal-warehouse"}},
    )
    assert main_module._source_fqtn(node) == "seeknal-warehouse.qa.events"


def test_source_fqtn_postgresql_schema_table_fallback() -> None:
    # No warehouse/catalog context -> most-qualified string available is returned.
    node = _FakeNode(
        NodeType.SOURCE,
        {"source": "postgresql", "table": "public.events", "params": {"connection": "pg"}},
    )
    assert main_module._source_fqtn(node) == "public.events"


def test_source_fqtn_none_when_no_table() -> None:
    node = _FakeNode(NodeType.SOURCE, {"source": "csv"})
    assert main_module._source_fqtn(node) is None
    node_empty = _FakeNode(NodeType.SOURCE, {"source": "csv", "table": "  "})
    assert main_module._source_fqtn(node_empty) is None


# -- _enforce_pre_run (see also tests/cli/test_run_atlas_rules.py) ----------


def test_gate_none_skips_enforcement() -> None:
    dag = _FakeDAG(
        {"source.a": _FakeNode(NodeType.SOURCE, {"source": "iceberg", "table": "w.n.a"})}
    )
    assert main_module._enforce_pre_run({"source.a"}, dag, None) == set()


def test_the_old_access_check_is_not_called(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("ATLAS_RUNTIME_MODE", "ATLAS_ASK_MODE", "LAKEKEEPER_URI", "LAKEKEEPER_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("ATLAS_API_URL", "https://atlas.example.test")

    class Dag(_FakeDAG):
        def get_downstream(self, node_id: str) -> set:
            return {"transform.b"} if node_id == "source.a" else set()

        def get_upstream(self, node_id: str) -> set:
            return {"source.a"} if node_id == "transform.b" else set()

    dag = Dag(
        {
            "source.a": _FakeNode(NodeType.SOURCE, {"source": "iceberg", "table": "w.n.a"}),
            "source.c": _FakeNode(NodeType.SOURCE, {"source": "csv", "table": "data/c.csv"}),
            "transform.b": _FakeNode(NodeType.TRANSFORM, {"transform": "SELECT 1"}),
        }
    )
    gate = _FakeGate()

    left_out = main_module._enforce_pre_run({"source.a", "source.c", "transform.b"}, dag, gate)

    assert left_out == {"source.a", "transform.b"}
    assert gate.calls == []
