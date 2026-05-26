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
PREFETCH_COUNT = 100


async def on_message(message: aio_pika.abc.AbstractIncomingMessage, client: httpx.AsyncClient) -> None:
    try:
        data = json.loads(message.body)
        await send_email(
            client=client,
            to=data["to"],
            subject=data["subject"],
            html=data.get("html", ""),
            text=data.get("text", ""),
            from_email=data["from"]["email"],
            from_name=data["from"]["name"],
        )
        await message.ack()
        log.info("Sent email to %s", data["to"])
    except Exception as exc:
        log.error("Failed to send email: %s", exc)
        await message.nack(requeue=False)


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
                    queue = await channel.declare_queue(QUEUE, durable=True)
                    log.info("Waiting for messages on %s (prefetch=%d)", QUEUE, PREFETCH_COUNT)
                    async with queue.iterator() as queue_iter:
                        async for message in queue_iter:
                            asyncio.create_task(on_message(message, client))
            except Exception as exc:
                log.warning("Connection error (%s), retrying in 5s…", exc)
                await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
