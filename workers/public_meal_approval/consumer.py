import asyncio
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor

import aio_pika
import aio_pika.abc

from moderator import RetryableError, moderate_meal

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

INPUT_QUEUE = "meal.public_approval.input"
OUTPUT_QUEUE = "meal.public_approval.output"
RETRY_QUEUE = "meal.public_approval.retry"
FAILED_QUEUE = "meal.public_approval.failed"

MAX_RETRIES = int(os.environ.get("MEAL_MAX_RETRIES", 3))
RETRY_DELAY_MS = int(os.environ.get("MEAL_RETRY_DELAY_MS", 30_000))  # 30s between retries

# ML models are memory-heavy; one concurrent job per worker is safest.
PREFETCH_COUNT = 1
_executor = ThreadPoolExecutor(max_workers=1)


def get_retry_count(message: aio_pika.abc.AbstractIncomingMessage) -> int:
    x_death = message.headers.get("x-death")
    if not x_death:
        return 0
    return sum(
        int(entry.get("count", 0))
        for entry in x_death
        if entry.get("queue") == INPUT_QUEUE
    )


async def on_message(
    message: aio_pika.abc.AbstractIncomingMessage,
    channel: aio_pika.abc.AbstractChannel,
) -> None:
    meal_id = "?"

    # Phase 1: process the message. No broker calls in here — a failed
    # publish/ack must not be classified as a moderation failure.
    result = None
    error: Exception | None = None
    retryable = False
    try:
        payload = json.loads(message.body)
        meal = payload["data"]
        meal_id = meal["id"]
        log.info("Processing meal %s", meal_id)

        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(_executor, moderate_meal, meal)
    except RetryableError as exc:
        error, retryable = exc, True
    except Exception as exc:
        error, retryable = exc, False

    # Phase 2: broker operations. If these fail the channel/connection is
    # broken — leave the message unacked so it is redelivered on reconnect.
    try:
        if error is None:
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=json.dumps(result).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=OUTPUT_QUEUE,
            )
            await message.ack()
            log.info(
                "Finished meal %s — approved=%s", meal_id, result.get("approved")
            )
        elif retryable and (retry_count := get_retry_count(message)) < MAX_RETRIES:
            # Transient/infra failure — retry via the delay queue.
            log.warning(
                "meal %s transient error (attempt %d/%d): %s — retrying in %ds",
                meal_id,
                retry_count + 1,
                MAX_RETRIES,
                error,
                RETRY_DELAY_MS // 1000,
            )
            await message.nack(requeue=False)  # routed to RETRY_QUEUE via DLX
        else:
            # Retries exhausted, or permanent (e.g. malformed payload).
            if retryable:
                log.error(
                    "meal %s dead-lettered after %d retries: %s",
                    meal_id,
                    MAX_RETRIES,
                    error,
                )
            else:
                log.error("meal %s permanent error: %s", meal_id, error)
            await _dead_letter(channel, message.body, meal_id, str(error))
            await message.ack()
    except Exception:
        log.exception(
            "meal %s: broker operation failed — message will be redelivered",
            meal_id,
        )


async def _dead_letter(
    channel: aio_pika.abc.AbstractChannel,
    body: bytes,
    meal_id: str,
    error: str,
) -> None:
    await channel.default_exchange.publish(
        aio_pika.Message(
            body=json.dumps(
                {"meal_id": meal_id, "approved": False, "error": error}
            ).encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        ),
        routing_key=FAILED_QUEUE,
    )


async def main() -> None:
    while True:
        try:
            connection = await aio_pika.connect_robust(
                host=os.environ.get("RABBITMQ_HOST", "rabbitmq"),
                port=int(os.environ.get("RABBITMQ_PORT", 5672)),
                login=os.environ["RABBITMQ_DEFAULT_USER"],
                password=os.environ["RABBITMQ_DEFAULT_PASS"],
                heartbeat=60,
            )
            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=PREFETCH_COUNT)

                # Retry queue: holds failed messages for RETRY_DELAY_MS, then
                # dead-letters them back to INPUT_QUEUE for another attempt.
                await channel.declare_queue(
                    RETRY_QUEUE,
                    durable=True,
                    arguments={
                        "x-message-ttl": RETRY_DELAY_MS,
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": INPUT_QUEUE,
                    },
                )

                # Main queue: nacked messages go to the retry queue.
                queue = await channel.declare_queue(
                    INPUT_QUEUE,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": RETRY_QUEUE,
                    },
                )
                await channel.declare_queue(OUTPUT_QUEUE, durable=True)
                await channel.declare_queue(FAILED_QUEUE, durable=True)

                log.info("Waiting for meals on %s", INPUT_QUEUE)
                # Keep strong references so in-flight tasks can't be GC'd.
                tasks: set[asyncio.Task] = set()
                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        task = asyncio.create_task(on_message(message, channel))
                        tasks.add(task)
                        task.add_done_callback(tasks.discard)

        except Exception as exc:
            log.warning("Connection error (%s), retrying in 5s…", exc)
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
