"""Worker process entrypoint.

Runs, in a single process:
  * the RabbitMQ topology setup,
  * the FastStream consumer for ``payments.new``,
  * the outbox relay loop (publisher).

Per the spec this is the single "consumer that does everything", co-located
with the outbox relay so the whole async pipeline runs as one deployable unit.
"""

import asyncio
import logging

from faststream import FastStream

from app.core.db import engine
from app.workers.broker import broker
from app.workers.consumer import handle_payment  # noqa: F401 - registers subscriber
from app.workers.outbox_relay import run_relay
from app.workers.topology import setup_topology

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s [%(name)s] %(message)s",
)
logger = logging.getLogger("worker")

app = FastStream(broker)


@app.on_startup
async def on_startup() -> None:
    # Connect explicitly and declare the full topology BEFORE FastStream starts
    # the subscribers, so the durable main queue exists with the correct
    # arguments and the subscriber's declaration matches it.
    await broker.connect()
    await setup_topology()
    logger.info("RabbitMQ topology declared")


@app.after_startup
async def start_relay() -> None:
    # Launch the outbox relay as a background task alongside the consumer.
    asyncio.create_task(run_relay())
    logger.info("Outbox relay task scheduled")


@app.on_shutdown
async def on_shutdown() -> None:
    await engine.dispose()


def run() -> None:
    asyncio.run(app.run())


if __name__ == "__main__":
    run()
