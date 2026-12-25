"""Ask turns do not print pydantic-ai / pydantic-ai-shields noise."""

import asyncio
import logging
import warnings

import pytest
from pydantic_ai import Agent
from pydantic_ai.models.test import TestModel

from seeknal.ask.agents.agent import (
    _configure_unpriced_model_warning,
)

SHIELDS_LOGGER = "pydantic_ai_shields.guardrails"
UNPRICED = "CostTracking: failed to resolve price for model '%s'"


@pytest.fixture
def shields_logger():
    logger = logging.getLogger(SHIELDS_LOGGER)
    saved = list(logger.filters)
    yield logger
    logger.filters[:] = saved


def _price_warnings(logger, caplog):
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        logger.warning(UNPRICED, "openai:some-gateway-model")
    return [r for r in caplog.records if "failed to resolve price" in r.getMessage()]


def test_reading_run_usage_as_streaming_does_gives_tokens_without_a_warning():
    async def turn():
        async with Agent(TestModel()).iter("hi") as run:
            async for _ in run:
                pass
            return run.usage.total_tokens

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert asyncio.run(turn()) > 0


def test_ask_disables_banner_and_version_check():
    import importlib
    import os

    from pydantic_ai import _display

    assert "PYDANTIC_AI_NO_BANNER" in os.environ
    assert "PYDANTIC_AI_NO_VERSION_CHECK" in os.environ
    assert not _display.banner_available(is_terminal=True)
    try:
        # The daily update check only exists in newer pydantic-ai releases.
        _version_check = importlib.import_module("pydantic_ai._version_check")
    except ImportError:
        return
    assert not _version_check.version_check_enabled()


def test_an_unpriced_model_is_quiet_without_a_budget(shields_logger, caplog):
    _configure_unpriced_model_warning(budget_usd=None)
    assert _price_warnings(shields_logger, caplog) == []


def test_an_unpriced_model_still_warns_when_a_budget_is_set(shields_logger, caplog):
    _configure_unpriced_model_warning(budget_usd=None)
    _configure_unpriced_model_warning(budget_usd=1.0)
    assert len(_price_warnings(shields_logger, caplog)) == 1


def test_other_shields_warnings_are_kept(shields_logger, caplog):
    _configure_unpriced_model_warning(budget_usd=None)
    with caplog.at_level(logging.WARNING):
        shields_logger.warning("something else")
    assert [r.getMessage() for r in caplog.records] == ["something else"]
