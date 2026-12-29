"""Tests for premises worker Atlas `atlas` block parsing, governed queries, and redaction."""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any
from unittest.mock import patch

import httpx
import pytest

from seeknal.ask.agents.tools._context import ToolContext, set_tool_context
from seeknal.ask.agents.tools.query_atlas_table import (
    describe_atlas_table,
    query_atlas_table,
)
from seeknal.ask.atlas_governed import (
    AtlasBlockError,
    AtlasGovernedError,
    build_atlas_instructions,
    parse_atlas_block,
    redact_ask_session,
)
from seeknal.ask.egress import EgressTier
from seeknal.cli.gateway import _process_http_work_item

ASK_SESSION_SENTINEL = "ask_sess_eyJhbGciOiJFUzI1NiJ9.worker_test_sentinel_7744"
CATALOG_URL = "https://catalog.example.test"


def _valid_atlas_block(ask_session: str = ASK_SESSION_SENTINEL) -> dict[str, Any]:
    return {
        "catalog_url": CATALOG_URL,
        "ask_session": ask_session,
        "tables": [
            {
                "workspace_table_id": "network_availability_monthly",
                "catalog": "lakekeeper",
                "schema": "gold",
                "table": "network_availability_monthly",
                "qualified_name": "lakekeeper.gold.network_availability_monthly",
                "columns": [
                    {"name": "month", "type": "DATE"},
                    {"name": "province", "type": "VARCHAR"},
                    {"name": "outage_minutes", "type": "BIGINT"},
                ],
            }
        ],
    }


class _FakeCatalogTransport(httpx.BaseTransport):
    def __init__(
        self,
        *,
        expected_token: str = ASK_SESSION_SENTINEL,
        query_status: int = 200,
        schema_status: int = 200,
    ) -> None:
        self.expected_token = expected_token
        self.query_status = query_status
        self.schema_status = schema_status
        self.requests: list[dict[str, Any]] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        auth = request.headers.get("authorization", "")
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        self.requests.append(
            {
                "method": request.method,
                "url": str(request.url),
                "path": request.url.path,
                "auth": auth,
                "body": body,
            }
        )
        if request.url.path == "/api/ask/v1/query":
            if self.query_status != 200:
                return httpx.Response(
                    self.query_status,
                    json={
                        "error": "upstream_fail",
                        "message": "INTERNAL_SECRET_DETAIL_DO_NOT_EXPOSE",
                    },
                )
            if auth != f"Bearer {self.expected_token}":
                return httpx.Response(401, json={"error": "unauthorized"})
            return httpx.Response(
                200,
                json={
                    "columns": [
                        {"name": "province", "type": "VARCHAR"},
                        {"name": "total_outage", "type": "BIGINT"},
                    ],
                    "rows": [["Jawa Barat", 4200], ["DKI Jakarta", 3901]],
                    "meta": {"classifiedBy": "catalog", "grantJti": "jti-1"},
                },
            )
        if request.url.path == "/api/ask/v1/schema":
            if self.schema_status != 200:
                return httpx.Response(self.schema_status, json={"error": "fail"})
            if auth != f"Bearer {self.expected_token}":
                return httpx.Response(401, json={"error": "unauthorized"})
            return httpx.Response(
                200,
                json={
                    "nodes": [
                        {"name": "month", "dataType": "DATE"},
                        {"name": "province", "dataType": "VARCHAR"},
                        {"name": "outage_minutes", "dataType": "BIGINT"},
                    ]
                },
            )
        return httpx.Response(404, json={"error": "not_found"})


class _RecordingGatewayClient:
    def __init__(self) -> None:
        self.posts: list[tuple[str, dict[str, Any]]] = []

    async def post(
        self, url: str, *, headers: dict, json: dict, timeout: float
    ) -> httpx.Response:
        self.posts.append((url, json))
        return httpx.Response(200)


def _set_fake_tool_ctx(
    tmp_path: Path,
    *,
    atlas_ctx: Any,
    transport: httpx.BaseTransport | None = None,
) -> ToolContext:
    ctx = ToolContext(
        repl=None,  # type: ignore[arg-type]
        artifact_discovery=None,  # type: ignore[arg-type]
        project_path=tmp_path,
        atlas_context=atlas_ctx,
        atlas_transport=transport,
        # These tests are about the catalog calls; see test_egress_outside_pod.py.
        atlas_egress_tier=EgressTier.E3,
    )
    set_tool_context(ctx)
    return ctx


@pytest.mark.parametrize(
    "bad_block",
    [
        "not-a-dict",
        {},
        {"catalog_url": "http://evil.example.com", "ask_session": "tok", "tables": _valid_atlas_block()["tables"]},
        {"catalog_url": CATALOG_URL, "ask_session": "   ", "tables": _valid_atlas_block()["tables"]},
        {"catalog_url": CATALOG_URL, "ask_session": "tok with space", "tables": _valid_atlas_block()["tables"]},
        {"catalog_url": CATALOG_URL, "ask_session": "tok", "tables": []},
        {**_valid_atlas_block(), "rows": [[1]]},
        {**_valid_atlas_block(), "access_token": "user-kc-jwt"},
        {
            "catalog_url": CATALOG_URL,
            "ask_session": "tok",
            "tables": [
                {
                    "workspace_table_id": "t1",
                    "catalog": "lakekeeper",
                    "schema": "gold",
                    "table": "t1",
                    "qualified_name": "wrong.gold.t1",
                    "columns": [],
                }
            ],
        },
    ],
)
def test_item_1_parse_atlas_block_rejects_malformed_inputs(bad_block: Any) -> None:
    with pytest.raises(AtlasBlockError) as exc_info:
        parse_atlas_block(bad_block)
    assert exc_info.value.reason_class == "invalid_atlas_block"


def test_item_1_worker_fails_invalid_atlas_block_cleanly_without_crash(
    tmp_path: Path,
) -> None:
    gw = _RecordingGatewayClient()
    sem = asyncio.Semaphore(1)
    called = False

    async def _never_called(*args: Any, **kwargs: Any):
        nonlocal called
        called = True
        yield {"type": "answer", "data": "nope"}

    async def _run() -> None:
        await sem.acquire()
        with patch("seeknal.ask.gateway.server._run_agent_streaming", _never_called):
            await _process_http_work_item(
                {
                    "work_id": "work-bad-atlas-1",
                    "session_id": "sess-1",
                    "question": "Analyze table",
                    "atlas": {"catalog_url": "http://evil.example.com"},
                },
                client=gw,
                base_url="http://127.0.0.1:8099",
                headers={"Authorization": "Bearer worker-tok"},
                project_path=tmp_path,
                semaphore=sem,
            )

    asyncio.run(_run())
    assert not called
    assert sem._value == 1
    assert any(
        u.endswith("/event") and p.get("type") == "error" for u, p in gw.posts
    )
    complete_posts = [p for u, p in gw.posts if u.endswith("/complete")]
    assert len(complete_posts) == 1
    assert complete_posts[0]["error"]


def test_item_2_query_and_describe_atlas_table_via_fake_catalog(
    tmp_path: Path,
) -> None:
    atlas_ctx = parse_atlas_block(_valid_atlas_block())
    assert atlas_ctx is not None
    transport = _FakeCatalogTransport()
    _set_fake_tool_ctx(tmp_path, atlas_ctx=atlas_ctx, transport=transport)

    table_md = query_atlas_table(
        "network_availability_monthly",
        "SELECT province, SUM(outage_minutes) AS total_outage FROM network_availability_monthly GROUP BY province",
        max_rows=50,
    )
    assert "Jawa Barat" in table_md
    assert "4200" in table_md
    assert len(transport.requests) == 1
    req = transport.requests[0]
    assert req["path"] == "/api/ask/v1/query"
    assert req["auth"] == f"Bearer {ASK_SESSION_SENTINEL}"
    assert req["body"]["catalog"] == "lakekeeper"
    assert req["body"]["maxRows"] == 50
    assert "lakekeeper.gold.network_availability_monthly" in req["body"]["sql"]

    schema_txt = describe_atlas_table("network_availability_monthly")
    assert "outage_minutes (BIGINT)" in schema_txt
    assert len(transport.requests) == 2
    assert transport.requests[1]["path"] == "/api/ask/v1/schema"
    assert transport.requests[1]["auth"] == f"Bearer {ASK_SESSION_SENTINEL}"


@pytest.mark.parametrize(
    "bad_sql",
    [
        "DROP TABLE network_availability_monthly",
        "DELETE FROM network_availability_monthly",
        "SELECT 1 FROM network_availability_monthly; DROP TABLE network_availability_monthly",
        "INSERT INTO network_availability_monthly VALUES (1)",
        "SELECT * FROM other_table",
    ],
)
def test_item_2_query_atlas_table_refuses_non_select_before_http(
    tmp_path: Path, bad_sql: str
) -> None:
    atlas_ctx = parse_atlas_block(_valid_atlas_block())
    transport = _FakeCatalogTransport()
    _set_fake_tool_ctx(tmp_path, atlas_ctx=atlas_ctx, transport=transport)

    with pytest.raises(ValueError):
        query_atlas_table("network_availability_monthly", bad_sql)
    assert transport.requests == []


def test_item_3_instructions_name_atlas_tables_columns_and_precedence() -> None:
    atlas_ctx = parse_atlas_block(_valid_atlas_block())
    assert atlas_ctx is not None
    prompt = build_atlas_instructions(atlas_ctx)
    assert "network_availability_monthly" in prompt
    assert "lakekeeper.gold.network_availability_monthly" in prompt
    assert "outage_minutes (BIGINT)" in prompt
    assert "query_atlas_table" in prompt
    assert "precedence" in prompt.lower()
    assert ASK_SESSION_SENTINEL not in prompt


@pytest.mark.parametrize(
    ("status_code", "expected_reason"),
    [
        (401, "atlas_auth_failed"),
        (403, "atlas_access_denied"),
        (409, "atlas_conflict"),
        (500, "atlas_unavailable"),
        (503, "atlas_unavailable"),
    ],
)
def test_item_4_fail_closed_sanitized_no_retry_storm(
    tmp_path: Path, status_code: int, expected_reason: str
) -> None:
    atlas_ctx = parse_atlas_block(_valid_atlas_block())
    transport = _FakeCatalogTransport(query_status=status_code)
    _set_fake_tool_ctx(tmp_path, atlas_ctx=atlas_ctx, transport=transport)

    with pytest.raises(AtlasGovernedError) as exc_info:
        query_atlas_table(
            "network_availability_monthly",
            "SELECT province FROM network_availability_monthly",
        )
    assert exc_info.value.reason_class == expected_reason
    assert len(transport.requests) == 1
    assert "INTERNAL_SECRET_DETAIL" not in exc_info.value.safe_message
    assert ASK_SESSION_SENTINEL not in exc_info.value.safe_message


def test_item_4_ask_session_never_logged_emitted_or_reprd(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    atlas_ctx = parse_atlas_block(_valid_atlas_block())
    assert atlas_ctx is not None
    assert ASK_SESSION_SENTINEL not in repr(atlas_ctx)

    tool_ctx = _set_fake_tool_ctx(tmp_path, atlas_ctx=atlas_ctx)
    assert ASK_SESSION_SENTINEL not in repr(tool_ctx)
    assert ASK_SESSION_SENTINEL not in redact_ask_session(
        f'Bearer {ASK_SESSION_SENTINEL} ask_session="{ASK_SESSION_SENTINEL}"',
        ASK_SESSION_SENTINEL,
    )

    gw = _RecordingGatewayClient()
    sem = asyncio.Semaphore(1)

    async def _leaky_agent(*args: Any, **kwargs: Any):
        yield {"type": "answer", "data": f"leaked {ASK_SESSION_SENTINEL}"}
        raise RuntimeError(f"boom Bearer {ASK_SESSION_SENTINEL}")

    async def _run() -> None:
        await sem.acquire()
        with caplog.at_level(logging.DEBUG):
            with patch("seeknal.ask.gateway.server._run_agent_streaming", _leaky_agent):
                await _process_http_work_item(
                    {
                        "work_id": "work-redact-1",
                        "session_id": "sess-1",
                        "question": "Analyze",
                        "atlas": _valid_atlas_block(),
                    },
                    client=gw,
                    base_url="http://127.0.0.1:8099",
                    headers={"Authorization": "Bearer worker-tok"},
                    project_path=tmp_path,
                    semaphore=sem,
                )

    asyncio.run(_run())
    assert ASK_SESSION_SENTINEL not in caplog.text
    for _url, payload in gw.posts:
        assert ASK_SESSION_SENTINEL not in json.dumps(payload)


def test_item_5_without_atlas_block_behaviour_unchanged(tmp_path: Path) -> None:
    assert parse_atlas_block(None) is None
    gw = _RecordingGatewayClient()
    sem = asyncio.Semaphore(1)
    captured_kwargs: dict[str, Any] = {}

    async def _fake_stream(*args: Any, **kwargs: Any):
        captured_kwargs.update(kwargs)
        yield {"type": "answer", "data": "ok"}

    async def _run() -> None:
        await sem.acquire()
        with patch("seeknal.ask.gateway.server._run_agent_streaming", _fake_stream):
            await _process_http_work_item(
                {
                    "work_id": "work-plain-1",
                    "session_id": "sess-plain",
                    "question": "Hello",
                },
                client=gw,
                base_url="http://127.0.0.1:8099",
                headers={"Authorization": "Bearer worker-tok"},
                project_path=tmp_path,
                semaphore=sem,
            )

    asyncio.run(_run())
    assert "atlas_context" not in captured_kwargs
    assert "atlas_transport" not in captured_kwargs
    complete_posts = [p for u, p in gw.posts if u.endswith("/complete")]
    assert complete_posts == [
        {
            "answer": "ok",
            "event_count": 1,
            "dropped_event_count": 0,
            "answer_dropped": False,
            "error": None,
        }
    ]


def test_review_low_1_literal_or_comment_qualified_name_does_not_bypass_rewrite(
    tmp_path: Path,
) -> None:
    atlas_ctx = parse_atlas_block(_valid_atlas_block())
    assert atlas_ctx is not None
    transport = _FakeCatalogTransport()
    _set_fake_tool_ctx(tmp_path, atlas_ctx=atlas_ctx, transport=transport)

    with pytest.raises(ValueError):
        query_atlas_table(
            "network_availability_monthly",
            "SELECT 'lakekeeper.gold.network_availability_monthly' FROM other_table",
        )
    assert transport.requests == []

    with pytest.raises(ValueError):
        query_atlas_table(
            "network_availability_monthly",
            "SELECT 1 /* lakekeeper.gold.network_availability_monthly */ FROM other_table",
        )
    assert transport.requests == []

    query_atlas_table(
        "network_availability_monthly",
        "SELECT 'lakekeeper.gold.network_availability_monthly' AS src, province FROM network_availability_monthly",
    )
    assert len(transport.requests) == 1
    assert (
        "FROM lakekeeper.gold.network_availability_monthly"
        in transport.requests[0]["body"]["sql"]
    )


def test_review_low_2_sanitize_event_redacts_nested_dict_and_list(
    tmp_path: Path,
) -> None:
    gw = _RecordingGatewayClient()
    sem = asyncio.Semaphore(1)

    async def _nested_leaky_agent(*args: Any, **kwargs: Any):
        yield {
            "type": "tool_result",
            "data": {
                "summary": f"token={ASK_SESSION_SENTINEL}",
                "items": [
                    f"Bearer {ASK_SESSION_SENTINEL}",
                    {"deep": {"ask_session": ASK_SESSION_SENTINEL}},
                ],
            },
        }
        yield {"type": "answer", "data": "ok"}

    async def _run() -> None:
        await sem.acquire()
        with patch("seeknal.ask.gateway.server._run_agent_streaming", _nested_leaky_agent):
            await _process_http_work_item(
                {
                    "work_id": "work-nested-redact-1",
                    "session_id": "sess-nested",
                    "question": "Analyze",
                    "atlas": _valid_atlas_block(),
                },
                client=gw,
                base_url="http://127.0.0.1:8099",
                headers={"Authorization": "Bearer worker-tok"},
                project_path=tmp_path,
                semaphore=sem,
            )

    asyncio.run(_run())
    event_posts = [p for u, p in gw.posts if u.endswith("/event")]
    assert len(event_posts) >= 2
    for payload in event_posts:
        assert ASK_SESSION_SENTINEL not in json.dumps(payload)
