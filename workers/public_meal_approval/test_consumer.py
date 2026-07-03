"""Unit tests for the meal-approval consumer's routing logic: success →
output queue, retryable errors → retry queue, permanent errors / exhausted
retries → failed queue. Broker and moderation are mocked."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

import consumer
from moderator import RetryableError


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


def x_death(count: int, queue: str = consumer.INPUT_QUEUE) -> list:
    return [{"queue": queue, "count": count}]


def published_bodies(channel) -> list[tuple[str, dict]]:
    """(routing_key, decoded body) for every publish on the channel."""
    return [
        (call.kwargs["routing_key"], json.loads(call.args[0].body))
        for call in channel.default_exchange.publish.await_args_list
    ]


MEAL_PAYLOAD = {"data": {"id": "meal-1", "name": "Koshari"}}


# ── get_retry_count ──────────────────────────────────────────────────────────


def test_retry_count_no_header():
    assert consumer.get_retry_count(make_message(MEAL_PAYLOAD)) == 0


def test_retry_count_counts_only_input_queue():
    message = make_message(
        MEAL_PAYLOAD,
        x_death=[
            {"queue": consumer.INPUT_QUEUE, "count": 1},
            {"queue": consumer.RETRY_QUEUE, "count": 1},
        ],
    )
    assert consumer.get_retry_count(message) == 1


# ── success ──────────────────────────────────────────────────────────────────


async def test_success_publishes_result_and_acks(monkeypatch):
    result = {"meal_id": "meal-1", "approved": True}
    monkeypatch.setattr(consumer, "moderate_meal", lambda meal: result)
    message = make_message(MEAL_PAYLOAD)
    channel = make_channel()

    await consumer.on_message(message, channel)

    assert published_bodies(channel) == [(consumer.OUTPUT_QUEUE, result)]
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()


async def test_rejected_meal_still_goes_to_output_queue(monkeypatch):
    """A moderation rejection is a *successful* run — it must reach the
    output queue, not retry or failed."""
    result = {"meal_id": "meal-1", "approved": False, "failed_stage": "text_toxicity"}
    monkeypatch.setattr(consumer, "moderate_meal", lambda meal: result)
    channel = make_channel()

    await consumer.on_message(make_message(MEAL_PAYLOAD), channel)

    assert published_bodies(channel) == [(consumer.OUTPUT_QUEUE, result)]


# ── retryable errors ─────────────────────────────────────────────────────────


async def test_retryable_error_nacks_to_retry_queue(monkeypatch):
    def transient(meal):
        raise RetryableError("model down")

    monkeypatch.setattr(consumer, "moderate_meal", transient)
    message = make_message(MEAL_PAYLOAD)
    channel = make_channel()

    await consumer.on_message(message, channel)

    message.nack.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    channel.default_exchange.publish.assert_not_awaited()


async def test_retryable_error_exhausted_dead_letters(monkeypatch):
    def transient(meal):
        raise RetryableError("model still down")

    monkeypatch.setattr(consumer, "moderate_meal", transient)
    message = make_message(MEAL_PAYLOAD, x_death=x_death(consumer.MAX_RETRIES))
    channel = make_channel()

    await consumer.on_message(message, channel)

    [(routing_key, body)] = published_bodies(channel)
    assert routing_key == consumer.FAILED_QUEUE
    assert body["meal_id"] == "meal-1"
    assert body["approved"] is False
    assert "model still down" in body["error"]
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()


# ── permanent errors ─────────────────────────────────────────────────────────


async def test_permanent_error_dead_letters_without_retrying(monkeypatch):
    def broken(meal):
        raise KeyError("id")

    monkeypatch.setattr(consumer, "moderate_meal", broken)
    message = make_message({"data": {"id": "meal-1"}})  # zero retries so far
    channel = make_channel()

    await consumer.on_message(message, channel)

    [(routing_key, _)] = published_bodies(channel)
    assert routing_key == consumer.FAILED_QUEUE
    message.ack.assert_awaited_once()
    message.nack.assert_not_awaited()


async def test_malformed_payload_dead_letters(monkeypatch):
    monkeypatch.setattr(consumer, "moderate_meal", lambda meal: {"approved": True})
    message = make_message(b"not json")
    channel = make_channel()

    await consumer.on_message(message, channel)

    [(routing_key, body)] = published_bodies(channel)
    assert routing_key == consumer.FAILED_QUEUE
    assert body["meal_id"] == "?"
    message.ack.assert_awaited_once()


# ── broker failures must not raise ───────────────────────────────────────────


async def test_publish_failure_leaves_message_unacked(monkeypatch):
    monkeypatch.setattr(consumer, "moderate_meal", lambda meal: {"approved": True})
    message = make_message(MEAL_PAYLOAD)
    channel = make_channel()
    channel.default_exchange.publish = AsyncMock(side_effect=ConnectionError("closed"))

    await consumer.on_message(message, channel)  # must not raise

    message.ack.assert_not_awaited()


async def test_nack_failure_does_not_raise(monkeypatch):
    def transient(meal):
        raise RetryableError("down")

    monkeypatch.setattr(consumer, "moderate_meal", transient)
    message = make_message(MEAL_PAYLOAD)
    message.nack = AsyncMock(side_effect=ConnectionError("closed"))

    await consumer.on_message(message, make_channel())  # must not raise
