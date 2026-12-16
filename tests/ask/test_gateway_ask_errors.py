"""POST /ask says what went wrong, without passing on the text of the cause."""

import logging
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic_ai.exceptions import ModelAPIError, ModelHTTPError
from starlette.testclient import TestClient

from seeknal.ask.gateway.server import create_gateway_app


@pytest.mark.parametrize(
    "error, status, words",
    [
        (ModelHTTPError(401, "gpt-x", {"error": "key sk-secret refused"}), 502, "AI service"),
        (ModelAPIError("gpt-x", "no route to sk-secret.example"), 502, "AI service"),
        (RuntimeError("sk-secret"), 500, "could not be answered"),
    ],
)
def test_ask_returns_a_readable_error(tmp_path, caplog, error, status, words):
    async def fail(*args, **kwargs):
        raise error
        yield  # an async generator, like the real one

    with (
        patch("seeknal.ask.gateway.server._run_agent_streaming", fail),
        TestClient(create_gateway_app(project_path=tmp_path)) as client,
        caplog.at_level(logging.ERROR),
    ):
        response = client.post("/ask", json={"question": "hi", "session_id": "s1"})

    assert response.status_code == status
    assert words in response.json()["error"]
    assert "sk-secret" not in response.text
    assert "/ask failed" in caplog.text


def test_chat_page_ends_each_tool_card_and_shows_the_answer_once():
    """Read the script: there is no browser in the test suite."""
    page = Path("src/seeknal/ask/gateway/static/chat.html")
    text = (Path(__file__).parents[2] / page).read_text(encoding="utf-8")
    assert "delete activeToolCards[key]" in text
    assert 'last.className === "reasoning-block"' in text
