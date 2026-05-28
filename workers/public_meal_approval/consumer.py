import asyncio
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor

import aio_pika
import aio_pika.abc

from moderator import moderate_meal

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

INPUT_QUEUE = "meal.public_approval.input"
OUTPUT_QUEUE = "meal.public_approval.output"
FAILED_QUEUE = "meal.public_approval.failed"

# ML models are memory-heavy; one concurrent job per worker is safest.
PREFETCH_COUNT = 1
_executor = ThreadPoolExecutor(max_workers=1)


async def on_message(
    message: aio_pika.abc.AbstractIncomingMessage,
    channel: aio_pika.abc.AbstractChannel,
) -> None:
    try:
        payload = json.loads(message.body)
        meal = payload["data"]
        log.info("Processing meal %s", meal["id"])

        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(_executor, moderate_meal, meal)

        await channel.default_exchange.publish(
            aio_pika.Message(
                body=json.dumps(result).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=OUTPUT_QUEUE,
        )
        await message.ack()
        log.info("Finished meal %s — approved=%s", meal["id"], result.get("approved"))

    except Exception as exc:
        log.error("Error processing meal: %s", exc, exc_info=True)
        await channel.default_exchange.publish(
            aio_pika.Message(
                body=json.dumps({"approved": False, "error": str(exc)}).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key=FAILED_QUEUE,
        )
        await message.ack()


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

                await channel.declare_queue(INPUT_QUEUE, durable=True)
                await channel.declare_queue(OUTPUT_QUEUE, durable=True)
                await channel.declare_queue(FAILED_QUEUE, durable=True)

                queue = await channel.get_queue(INPUT_QUEUE)

                log.info("Waiting for meals on %s", INPUT_QUEUE)
                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        asyncio.create_task(on_message(message, channel))

        except Exception as exc:
            log.warning("Connection error (%s), retrying in 5s…", exc)
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
