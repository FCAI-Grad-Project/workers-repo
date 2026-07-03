import asyncio
import json
import logging
import os

import aio_pika
import aio_pika.abc
import httpx

from mailer import send_email

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

QUEUE = "email_queue"
RETRY_QUEUE = "email_retry_queue"
FAILED_QUEUE = "email_failed_queue"
PREFETCH_COUNT = 100
MAX_RETRIES = 3
RETRY_DELAY_MS = 30_000  # 30 seconds between retries


def get_retry_count(message: aio_pika.abc.AbstractIncomingMessage) -> int:
    x_death = message.headers.get("x-death")
    if not x_death:
        return 0
    return sum(
        int(entry.get("count", 0))
        for entry in x_death
        if entry.get("queue") == QUEUE
    )


async def on_message(
    message: aio_pika.abc.AbstractIncomingMessage,
    client: httpx.AsyncClient,
    channel: aio_pika.abc.AbstractChannel,
) -> None:
    to = "?"

    # Phase 1: process the message. No broker calls in here — a failed ack
    # must not be classified as a send failure (it would resend the email).
    error: Exception | None = None
    try:
        data = json.loads(message.body)
        to = data["to"]
        await send_email(
            client=client,
            to=to,
            subject=data["subject"],
            html=data.get("html", ""),
            text=data.get("text", ""),
            from_email=data["from"]["email"],
            from_name=data["from"]["name"],
        )
    except Exception as exc:
        error = exc

    # Phase 2: broker operations. If these fail the channel/connection is
    # broken — leave the message unacked so it is redelivered on reconnect.
    try:
        if error is None:
            await message.ack()
            log.info("Sent email to %s", to)
            return

        retry_count = get_retry_count(message)
        if retry_count < MAX_RETRIES:
            log.warning(
                "Failed to send email (attempt %d/%d): %s — retrying in %ds",
                retry_count + 1,
                MAX_RETRIES,
                error,
                RETRY_DELAY_MS // 1000,
            )
            await message.nack(requeue=False)  # routed to RETRY_QUEUE via DLX
        else:
            log.error(
                "Failed to send email after %d attempts: %s — dead-lettering",
                MAX_RETRIES,
                error,
            )
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=message.body,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=FAILED_QUEUE,
            )
            await message.ack()
    except Exception:
        log.exception(
            "Broker operation failed for email to %s — message will be redelivered",
            to,
        )


async def main() -> None:
    async with httpx.AsyncClient(timeout=30) as client:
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
                    # dead-letters them back to email_queue for another attempt.
                    await channel.declare_queue(
                        RETRY_QUEUE,
                        durable=True,
                        arguments={
                            "x-message-ttl": RETRY_DELAY_MS,
                            "x-dead-letter-exchange": "",
                            "x-dead-letter-routing-key": QUEUE,
                        },
                    )

                    # Main queue: nacked messages go to the retry queue.
                    queue = await channel.declare_queue(
                        QUEUE,
                        durable=True,
                        arguments={
                            "x-dead-letter-exchange": "",
                            "x-dead-letter-routing-key": RETRY_QUEUE,
                        },
                    )

                    # Failed queue: permanent graveyard after MAX_RETRIES exhausted.
                    await channel.declare_queue(FAILED_QUEUE, durable=True)

                    log.info(
                        "Waiting for messages on %s (prefetch=%d, max_retries=%d, retry_delay=%ds)",
                        QUEUE,
                        PREFETCH_COUNT,
                        MAX_RETRIES,
                        RETRY_DELAY_MS // 1000,
                    )
                    # Keep strong references so in-flight tasks can't be GC'd.
                    tasks: set[asyncio.Task] = set()
                    async with queue.iterator() as queue_iter:
                        async for message in queue_iter:
                            task = asyncio.create_task(
                                on_message(message, client, channel)
                            )
                            tasks.add(task)
                            task.add_done_callback(tasks.discard)
            except Exception as exc:
                log.warning("Connection error (%s), retrying in 5s…", exc)
                await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
