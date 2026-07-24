"""Объявление топологии RabbitMQ.

Ретрай-очередь и DLQ ни к кому не подписаны, поэтому объявляем всё явно здесь,
до старта подписчиков. Идемпотентно — можно звать при каждом запуске.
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
    main_exchange = await broker.declare_exchange(payments_exchange)
    r_exchange = await broker.declare_exchange(retry_exchange)
    d_exchange = await broker.declare_exchange(dlx_exchange)

    main_queue = await broker.declare_queue(payments_new_queue)
    retry_queue = await broker.declare_queue(payments_retry_queue)
    dlq = await broker.declare_queue(payments_dlq)

    await main_queue.bind(main_exchange, routing_key=payments_new_queue.routing_key)
    await retry_queue.bind(r_exchange, routing_key=payments_retry_queue.routing_key)
    await dlq.bind(d_exchange, routing_key=payments_dlq.routing_key)
