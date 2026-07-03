"""Unit tests for the email consumer's retry/ack/dead-letter logic.

The broker (aio_pika) and the mailer are mocked — these tests verify that
on_message classifies outcomes correctly and drives the right broker calls.
"""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

import consumer


def make_message(body: dict | bytes, x_death: list | None = None) -> MagicMock:
    message = MagicMock()
    message.body = body if isinstance(body, bytes) else json.dumps(body).encode()
    message.headers = {"x-death": x_death} if x_death is not None else {}
    message.ack = AsyncMock()
    message.nack = AsyncMock()
    return message


def make_channel() -> MagicMock:
    channel = MagicMock()
    channel.default_exchange.publish = AsyncMock()
    return channel


def x_death(count: int, queue: str = consumer.QUEUE) -> list:
    return [{"queue": queue, "count": count}]


VALID_BODY = {
    "to": "user@example.com",
    "subject": "Hi",
    "html": "<b>Hi</b>",
    "text": "Hi",
    "from": {"email": "noreply@example.com", "name": "App"},
}


# ── get_retry_count ──────────────────────────────────────────────────────────


def test_retry_count_no_header():
    assert consumer.get_retry_count(make_message(VALID_BODY)) == 0


def test_retry_count_counts_only_main_queue():
    message = make_message(
        VALID_BODY,
        x_death=[
            {"queue": consumer.QUEUE, "count": 2},
            {"queue": consumer.RETRY_QUEUE, "count": 2},
            {"queue": "unrelated", "count": 5},
        ],
    )
    assert consumer.get_retry_count(message) == 2


def test_retry_count_missing_count_defaults_to_zero():
    message = make_message(VALID_BODY, x_death=[{"queue": consumer.QUEUE}])
    assert consumer.get_retry_count(message) == 0


# ── on_message: success ──────────────────────────────────────────────────────


async def test_success_acks(monkeypatch):
    send = AsyncMock()
    monkeypatch.setattr(consumer, "send_email", send)
    message = make_message(VALID_BODY)
    channel = make_channel()

    await consumer.on_message(message, MagicMock(), channel)

    send.assert_awaited_once()
    assert send.await_args.kwargs["to"] == "user@example.com"
    assert send.await_args.kwargs["from_email"] == "noreply@example.com"
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()
    channel.default_exchange.publish.assert_not_awaited()


async def test_optional_html_and_text_default_to_empty(monkeypatch):
    send = AsyncMock()
    monkeypatch.setattr(consumer, "send_email", send)
    body = {k: v for k, v in VALID_BODY.items() if k not in ("html", "text")}

    await consumer.on_message(make_message(body), MagicMock(), make_channel())

    assert send.await_args.kwargs["html"] == ""
    assert send.await_args.kwargs["text"] == ""


# ── on_message: failure → retry ──────────────────────────────────────────────


async def test_send_failure_nacks_to_retry_queue(monkeypatch):
    monkeypatch.setattr(consumer, "send_email", AsyncMock(side_effect=Exception("smtp down")))
    message = make_message(VALID_BODY)
    channel = make_channel()

    await consumer.on_message(message, MagicMock(), channel)

    message.nack.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    channel.default_exchange.publish.assert_not_awaited()


async def test_malformed_json_is_treated_as_failure(monkeypatch):
    send = AsyncMock()
    monkeypatch.setattr(consumer, "send_email", send)
    message = make_message(b"not json")

    await consumer.on_message(message, MagicMock(), make_channel())

    send.assert_not_awaited()
    message.nack.assert_awaited_once_with(requeue=False)


async def test_missing_required_field_is_treated_as_failure(monkeypatch):
    monkeypatch.setattr(consumer, "send_email", AsyncMock())
    message = make_message({"subject": "no recipient"})

    await consumer.on_message(message, MagicMock(), make_channel())

    message.nack.assert_awaited_once_with(requeue=False)


async def test_retries_below_max_still_nack(monkeypatch):
    monkeypatch.setattr(consumer, "send_email", AsyncMock(side_effect=Exception("boom")))
    message = make_message(VALID_BODY, x_death=x_death(consumer.MAX_RETRIES - 1))

    await consumer.on_message(message, MagicMock(), make_channel())

    message.nack.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()


# ── on_message: retries exhausted → dead-letter ──────────────────────────────


async def test_retries_exhausted_dead_letters_and_acks(monkeypatch):
    monkeypatch.setattr(consumer, "send_email", AsyncMock(side_effect=Exception("boom")))
    message = make_message(VALID_BODY, x_death=x_death(consumer.MAX_RETRIES))
    channel = make_channel()

    await consumer.on_message(message, MagicMock(), channel)

    channel.default_exchange.publish.assert_awaited_once()
    _, kwargs = channel.default_exchange.publish.await_args
    assert kwargs["routing_key"] == consumer.FAILED_QUEUE
    published = channel.default_exchange.publish.await_args.args[0]
    assert published.body == message.body
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()


# ── on_message: broker failures must not raise ───────────────────────────────


async def test_ack_failure_does_not_raise(monkeypatch):
    monkeypatch.setattr(consumer, "send_email", AsyncMock())
    message = make_message(VALID_BODY)
    message.ack = AsyncMock(side_effect=ConnectionError("channel closed"))

    await consumer.on_message(message, MagicMock(), make_channel())  # must not raise


async def test_nack_failure_does_not_raise(monkeypatch):
    monkeypatch.setattr(consumer, "send_email", AsyncMock(side_effect=Exception("boom")))
    message = make_message(VALID_BODY)
    message.nack = AsyncMock(side_effect=ConnectionError("channel closed"))

    await consumer.on_message(message, MagicMock(), make_channel())  # must not raise


async def test_dead_letter_publish_failure_does_not_ack(monkeypatch):
    """If publishing to the failed queue breaks, the message must stay unacked
    so it is redelivered — otherwise it would be lost."""
    monkeypatch.setattr(consumer, "send_email", AsyncMock(side_effect=Exception("boom")))
    message = make_message(VALID_BODY, x_death=x_death(consumer.MAX_RETRIES))
    channel = make_channel()
    channel.default_exchange.publish = AsyncMock(side_effect=ConnectionError("closed"))

    await consumer.on_message(message, MagicMock(), channel)

    message.ack.assert_not_awaited()
