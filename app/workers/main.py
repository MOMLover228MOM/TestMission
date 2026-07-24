import asyncio
import logging

from faststream import FastStream

from app.core.db import engine
from app.workers.broker import broker
from app.workers.consumer import handle_payment  # noqa: F401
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
    await broker.connect()
    await setup_topology()
    logger.info("Топология RabbitMQ объявлена")


@app.after_startup
async def start_relay() -> None:
    asyncio.create_task(run_relay())


@app.on_shutdown
async def on_shutdown() -> None:
    await engine.dispose()


def run() -> None:
    asyncio.run(app.run())


if __name__ == "__main__":
    run()
