"""Unit tests for the Mailtrap API client, using httpx.MockTransport —
no real network calls."""

import json

import httpx
import pytest

from mailer import send_email

TOKEN = "test-token"
INBOX_ID = "12345"


@pytest.fixture(autouse=True)
def mailtrap_env(monkeypatch):
    monkeypatch.setenv("MAILTRAP_TOKEN", TOKEN)
    monkeypatch.setenv("MAILTRAP_INBOX_ID", INBOX_ID)


def make_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_sends_expected_request():
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["auth"] = request.headers["Authorization"]
        captured["payload"] = json.loads(request.content)
        return httpx.Response(200, json={"success": True})

    async with make_client(handler) as client:
        await send_email(
            client=client,
            to="user@example.com",
            subject="Hello",
            html="<b>Hi</b>",
            text="Hi",
            from_email="noreply@example.com",
            from_name="App",
        )

    assert captured["url"] == f"https://sandbox.api.mailtrap.io/api/send/{INBOX_ID}"
    assert captured["auth"] == f"Bearer {TOKEN}"
    assert captured["payload"] == {
        "from": {"email": "noreply@example.com", "name": "App"},
        "to": "user@example.com",
        "subject": "Hello",
        "html": "<b>Hi</b>",
        "text": "Hi",
    }


async def test_empty_html_and_text_are_omitted():
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["payload"] = json.loads(request.content)
        return httpx.Response(200, json={"success": True})

    async with make_client(handler) as client:
        await send_email(
            client=client,
            to="user@example.com",
            subject="Hello",
            html="",
            text="",
            from_email="noreply@example.com",
            from_name="App",
        )

    assert "html" not in captured["payload"]
    assert "text" not in captured["payload"]


async def test_api_error_raises_with_status_and_body():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text="Unauthorized")

    async with make_client(handler) as client:
        with pytest.raises(Exception, match="Mailtrap 401: Unauthorized"):
            await send_email(
                client=client,
                to="user@example.com",
                subject="Hello",
                html="",
                text="hi",
                from_email="noreply@example.com",
                from_name="App",
            )
