"""RabbitMQ topology setup.

Declares all exchanges and queues (including the retry queue and DLQ, which
have no direct subscriber) and binds them, using the shared topology objects
from ``broker`` so declarations are identical to the consumer's subscriber.
"""

from app.workers.broker import (
    broker,
    dlx_exchange,
    payments_dlq,
    payments_exchange,
    payments_new_queue,
    payments_retry_queue,
    retry_exchange,
)


async def setup_topology() -> None:
    """Idempotently declare exchanges, queues and bindings.

    ``broker`` must already be connected (declared on FastStream startup).
    ``declare_queue``/``declare_exchange`` return the live aio-pika objects,
    which we bind together. Declarations use the shared RabbitQueue objects, so
    their durability/arguments match the consumer's subscriber exactly.
    """
    main_exchange = await broker.declare_exchange(payments_exchange)
    r_exchange = await broker.declare_exchange(retry_exchange)
    d_exchange = await broker.declare_exchange(dlx_exchange)

    main_queue = await broker.declare_queue(payments_new_queue)
    retry_queue = await broker.declare_queue(payments_retry_queue)
    dlq = await broker.declare_queue(payments_dlq)

    await main_queue.bind(main_exchange, routing_key=payments_new_queue.routing_key)
    await retry_queue.bind(r_exchange, routing_key=payments_retry_queue.routing_key)
    await dlq.bind(d_exchange, routing_key=payments_dlq.routing_key)
