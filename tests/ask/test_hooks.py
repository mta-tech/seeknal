"""Tests for seeknal ask hooks (security + self-correction)."""

import asyncio
import json
from unittest.mock import MagicMock, patch

import pytest

from seeknal.ask.agents.hooks import (
    _sql_security_handler,
    _sql_self_correction_handler,
    get_ask_hooks,
    get_security_hooks,
)
from pydantic_deep import HookEvent, HookInput, HookResult


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_pre_input(sql: str) -> HookInput:
    """Create a HookInput for execute_sql PRE_TOOL_USE."""
    return HookInput(
        event=HookEvent.PRE_TOOL_USE.value,
        tool_name="execute_sql",
        tool_input={"sql": sql},
    )


def _make_post_input(tool_result: str) -> HookInput:
    """Create a HookInput for execute_sql POST_TOOL_USE."""
    return HookInput(
        event=HookEvent.POST_TOOL_USE.value,
        tool_name="execute_sql",
        tool_input={"sql": "SELECT 1"},
        tool_result=tool_result,
    )


def _error_json(category: str, message: str, hint: str | None = None) -> str:
    """Build a structured error JSON string."""
    return json.dumps({
        "category": category,
        "retryable": category.startswith("retryable"),
        "message": message,
        "hint": hint,
    })


# ---------------------------------------------------------------------------
# PRE_TOOL_USE: SQL security hook tests (existing, unchanged)
# ---------------------------------------------------------------------------


class TestSqlSecurityHook:
    def test_allows_valid_select(self):
        result = asyncio.run(_sql_security_handler(_make_pre_input("SELECT * FROM customers")))
        assert result.allow is True

    def test_allows_valid_with_select(self):
        result = asyncio.run(
            _sql_security_handler(_make_pre_input("WITH cte AS (SELECT 1) SELECT * FROM cte"))
        )
        assert result.allow is True

    def test_blocks_drop_table(self):
        result = asyncio.run(_sql_security_handler(_make_pre_input("DROP TABLE customers")))
        assert result.allow is False
        assert "SQL validation error" in result.reason

    def test_blocks_install(self):
        result = asyncio.run(_sql_security_handler(_make_pre_input("INSTALL httpfs")))
        assert result.allow is False

    def test_blocks_dangerous_functions(self):
        result = asyncio.run(
            _sql_security_handler(_make_pre_input("SELECT read_parquet('/etc/passwd')"))
        )
        assert result.allow is False

    def test_blocks_http_functions(self):
        result = asyncio.run(
            _sql_security_handler(_make_pre_input("SELECT http_get('http://evil.com')"))
        )
        assert result.allow is False

    def test_handler_exception_returns_clean_result(self):
        """Even if validation throws unexpectedly, hook returns HookResult, never raises."""
        hook_input = HookInput(
            event=HookEvent.PRE_TOOL_USE.value,
            tool_name="execute_sql",
            tool_input={},  # Missing 'sql' key
        )
        result = asyncio.run(_sql_security_handler(hook_input))
        assert isinstance(result, HookResult)

    # -- `query` alias: execute_sql accepts `sql` OR `query`; the hook must validate
    #    whichever the tool will actually run (regression for the query-alias hard-block) --

    def test_allows_valid_select_via_query_alias(self):
        """A model that passes only `query=` (no `sql`) must still be allowed."""
        hook_input = HookInput(
            event=HookEvent.PRE_TOOL_USE.value,
            tool_name="execute_sql",
            tool_input={"query": "SELECT * FROM customers"},
        )
        result = asyncio.run(_sql_security_handler(hook_input))
        assert result.allow is True

    def test_allows_query_alias_when_sql_is_none(self):
        """Regression: sql=None + query=... must not hard-block (was NoneType.strip())."""
        hook_input = HookInput(
            event=HookEvent.PRE_TOOL_USE.value,
            tool_name="execute_sql",
            tool_input={"sql": None, "query": "SELECT 1"},
        )
        result = asyncio.run(_sql_security_handler(hook_input))
        assert result.allow is True

    def test_blocks_dangerous_function_via_query_alias(self):
        """The guard must still validate the aliased SQL, not wave it through."""
        hook_input = HookInput(
            event=HookEvent.PRE_TOOL_USE.value,
            tool_name="execute_sql",
            tool_input={"query": "SELECT read_parquet('/etc/passwd')"},
        )
        result = asyncio.run(_sql_security_handler(hook_input))
        assert result.allow is False


# ---------------------------------------------------------------------------
# POST_TOOL_USE: SQL self-correction hook tests
# ---------------------------------------------------------------------------


class TestSqlSelfCorrectionHook:
    def test_passes_through_successful_result(self):
        """Non-JSON result (success) is not modified."""
        hook_input = _make_post_input("| id | name |\n| --- | --- |\n| 1 | Alice |")
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert result.modified_result is None

    def test_passes_through_non_json_result(self):
        """Arbitrary non-JSON text is not modified."""
        hook_input = _make_post_input("Query executed successfully but returned no results.")
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert result.modified_result is None

    def test_passes_through_json_without_category(self):
        """JSON without 'category' key is not an error — pass through."""
        hook_input = _make_post_input(json.dumps({"data": [1, 2, 3]}))
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert result.modified_result is None

    def test_passes_through_empty_result(self):
        """Empty tool_result is not modified."""
        hook_input = _make_post_input("")
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert result.modified_result is None

    def test_passes_through_none_result(self):
        """None tool_result is not modified."""
        hook_input = HookInput(
            event=HookEvent.POST_TOOL_USE.value,
            tool_name="execute_sql",
            tool_input={"sql": "SELECT 1"},
            tool_result=None,
        )
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert result.modified_result is None

    @patch("seeknal.ask.agents.tools._context.get_tool_context")
    def test_enriches_missing_ref_with_table_names(self, mock_get_ctx):
        """missing_ref error gets available table names appended to hint."""
        mock_ctx = MagicMock()
        mock_ctx.repl.execute_oneshot.return_value = (
            ["name"],
            [("customers",), ("orders",), ("products",)],
        )
        mock_get_ctx.return_value = mock_ctx

        error = _error_json(
            "retryable_missing_ref",
            "Catalog Error: Table 'foo' does not exist",
        )
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))

        assert result.modified_result is not None
        data = json.loads(result.modified_result)
        assert "customers" in data["hint"]
        assert "orders" in data["hint"]
        assert "products" in data["hint"]
        assert "Available tables:" in data["hint"]

    @patch("seeknal.ask.agents.tools._context.get_tool_context")
    def test_enriches_missing_ref_preserves_existing_hint(self, mock_get_ctx):
        """Existing hint is preserved when appending table names."""
        mock_ctx = MagicMock()
        mock_ctx.repl.execute_oneshot.return_value = (["name"], [("t1",)])
        mock_get_ctx.return_value = mock_ctx

        error = _error_json(
            "retryable_missing_ref",
            "Catalog Error: Table 'x' does not exist",
            hint="Check spelling",
        )
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))

        assert result.modified_result is not None
        data = json.loads(result.modified_result)
        assert data["hint"].startswith("Check spelling")
        assert "t1" in data["hint"]

    def test_enriches_syntax_error_with_interval_hint(self):
        """Syntax error mentioning INTERVAL gets timestamp casting hint."""
        error = _error_json(
            "retryable_syntax",
            "Parser Error: Cannot use INTERVAL with string literal",
        )
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))

        assert result.modified_result is not None
        data = json.loads(result.modified_result)
        assert "CAST" in data["hint"]
        assert "TIMESTAMP" in data["hint"]

    def test_enriches_syntax_error_with_group_by_hint(self):
        """Syntax error mentioning GROUP BY gets column hint."""
        error = _error_json(
            "retryable_syntax",
            "Parser Error: column must appear in GROUP BY clause",
        )
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))

        assert result.modified_result is not None
        data = json.loads(result.modified_result)
        assert "GROUP BY" in data["hint"]

    def test_no_enrichment_for_generic_syntax_error(self):
        """Syntax error without known patterns is not enriched."""
        error = _error_json(
            "retryable_syntax",
            "Parser Error: unexpected token 'xyz'",
        )
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))

        # No enrichment -> modified_result stays None
        assert result.modified_result is None

    def test_terminal_errors_not_enriched(self):
        """Terminal errors are not enriched — passed through unchanged."""
        error = _error_json("terminal_crash", "IO Error: file not found")
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert result.modified_result is None

    @patch("seeknal.ask.agents.tools._context.get_tool_context", side_effect=RuntimeError("no ctx"))
    def test_missing_ref_enrichment_survives_context_error(self, mock_get_ctx):
        """If get_tool_context() fails, missing_ref enrichment is skipped gracefully."""
        error = _error_json(
            "retryable_missing_ref",
            "Catalog Error: Table 'foo' does not exist",
        )
        hook_input = _make_post_input(error)
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        # Should not raise — returns unchanged
        assert result.modified_result is None

    def test_handler_exception_never_propagates(self):
        """Even with completely broken input, the handler returns HookResult."""
        hook_input = HookInput(
            event=HookEvent.POST_TOOL_USE.value,
            tool_name="execute_sql",
            tool_input={"sql": "SELECT 1"},
            tool_result="{invalid json",
        )
        result = asyncio.run(_sql_self_correction_handler(hook_input))
        assert isinstance(result, HookResult)
        assert result.modified_result is None


# ---------------------------------------------------------------------------
# get_ask_hooks (replaces get_security_hooks)
# ---------------------------------------------------------------------------


class TestGetAskHooks:
    def test_returns_two_hooks(self):
        # PRE sql_security + POST sql_self_correction. The csv_upload_reminder
        # hook was retired — CSV export is now a deliberate one-time agent
        # decision made as part of the answering workflow, not a
        # POST_TOOL_USE hook that fired on every execute_sql call.
        hooks = get_ask_hooks()
        assert len(hooks) == 2

    def test_first_hook_is_pre_tool_use(self):
        hooks = get_ask_hooks()
        assert hooks[0].event == HookEvent.PRE_TOOL_USE
        # Covers execute_sql, upload_to_s3, run_forecast, detect_anomaly
        # (audit fix 2026-07-09; extended for forecast/anomaly 2026-07-22).
        assert hooks[0].matcher == "execute_sql|upload_to_s3|run_forecast|detect_anomaly|visualize_chart"

    def test_second_hook_is_post_tool_use(self):
        hooks = get_ask_hooks()
        assert hooks[1].event == HookEvent.POST_TOOL_USE
        assert hooks[1].matcher == "execute_sql|upload_to_s3|run_forecast|detect_anomaly|visualize_chart"

    def test_backward_compat_alias(self):
        """get_security_hooks is an alias for get_ask_hooks."""
        assert get_security_hooks is get_ask_hooks

    def test_csv_upload_reminder_key_no_longer_registers_anything(self):
        """The retired config key is accepted (no KeyError) but has no effect."""
        hooks = get_ask_hooks({"csv_upload_reminder": True})
        assert len(hooks) == 2
        assert all("csv_upload_reminder" not in (h.handler.__name__ or "") for h in hooks)


SQL_CAPABLE_TOOLS = (
    "execute_sql",
    "upload_to_s3",
    "run_forecast",
    "detect_anomaly",
    "visualize_chart",
)


def _run_hooked_agent(tool_name: str, tool_result: str, *, sql: str):
    """Run one real pydantic-ai tool call through pydantic-deep hooks."""
    from pydantic_ai import Agent, Tool
    from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import FunctionModel
    from pydantic_deep.features.hooks import HooksCapability

    executions = []
    model_messages = []

    def sql_tool(sql: str) -> str:
        executions.append(sql)
        return tool_result

    def model(messages, _info):
        model_messages[:] = messages
        if any(isinstance(message, ModelResponse) for message in messages):
            return ModelResponse(parts=[TextPart("done")])
        return ModelResponse(parts=[ToolCallPart(tool_name, {"sql": sql})])

    agent = Agent(
        FunctionModel(model),
        tools=[Tool(sql_tool, name=tool_name)],
        capabilities=[HooksCapability(hooks=get_ask_hooks())],
    )
    result = agent.run_sync("test")
    assert result.output == "done"
    assert any(isinstance(message, ModelRequest) for message in model_messages)
    return executions, model_messages


@pytest.mark.parametrize("tool_name", SQL_CAPABLE_TOOLS)
def test_real_agent_denies_prohibited_sql_for_every_sql_capable_tool(tool_name):
    executions, messages = _run_hooked_agent(
        tool_name, "should not execute", sql="DROP TABLE customers"
    )

    assert executions == []
    assert "SQL validation error" in repr(messages)


@pytest.mark.parametrize("tool_name", SQL_CAPABLE_TOOLS)
def test_real_agent_enriches_retryable_errors_for_every_sql_capable_tool(tool_name):
    from pydantic_ai.messages import ModelRequest, ToolReturnPart

    retryable_error = _error_json(
        "retryable_syntax",
        "Parser Error: Cannot use INTERVAL with string literal",
    )
    executions, messages = _run_hooked_agent(
        tool_name, retryable_error, sql="SELECT INTERVAL '1 day'"
    )

    assert executions == ["SELECT INTERVAL '1 day'"]
    tool_returns = [
        part
        for message in messages
        if isinstance(message, ModelRequest)
        for part in message.parts
        if isinstance(part, ToolReturnPart)
    ]
    assert len(tool_returns) == 1
    assert "CAST" in tool_returns[0].model_response_str()
    assert "TIMESTAMP" in tool_returns[0].model_response_str()
