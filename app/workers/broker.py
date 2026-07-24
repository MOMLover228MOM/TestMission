"""Shared RabbitMQ broker and topology objects (FastStream).

These ``RabbitExchange`` / ``RabbitQueue`` objects are the single source of
truth for the topology. They are used both by the consumer's ``@subscriber``
(so FastStream declares the queue with identical arguments) and by the explicit
topology setup for the retry queue and DLQ.
"""

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.core.config import settings
from app.core.constants import (
    PAYMENTS_DLQ,
    PAYMENTS_DLX,
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_QUEUE,
    PAYMENTS_NEW_ROUTING_KEY,
    PAYMENTS_RETRY_EXCHANGE,
    PAYMENTS_RETRY_QUEUE,
)

broker = RabbitBroker(settings.rabbitmq_url)

# --- Exchanges ---
payments_exchange = RabbitExchange(
    PAYMENTS_EXCHANGE, type=ExchangeType.DIRECT, durable=True
)
retry_exchange = RabbitExchange(
    PAYMENTS_RETRY_EXCHANGE, type=ExchangeType.DIRECT, durable=True
)
dlx_exchange = RabbitExchange(PAYMENTS_DLX, type=ExchangeType.DIRECT, durable=True)

# --- Queues ---
# Main queue: rejected messages dead-letter to the retry exchange.
payments_new_queue = RabbitQueue(
    PAYMENTS_NEW_QUEUE,
    durable=True,
    routing_key=PAYMENTS_NEW_ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": PAYMENTS_RETRY_EXCHANGE,
        "x-dead-letter-routing-key": PAYMENTS_NEW_ROUTING_KEY,
    },
)

# Retry queue: messages wait (per-message TTL) then dead-letter back to the
# main exchange for another attempt.
payments_retry_queue = RabbitQueue(
    PAYMENTS_RETRY_QUEUE,
    durable=True,
    routing_key=PAYMENTS_NEW_ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": PAYMENTS_EXCHANGE,
        "x-dead-letter-routing-key": PAYMENTS_NEW_ROUTING_KEY,
    },
)

# Dead Letter Queue: terminal failures.
payments_dlq = RabbitQueue(
    PAYMENTS_DLQ, durable=True, routing_key=PAYMENTS_NEW_ROUTING_KEY
)

# Passive view of the main queue for the consumer's subscriber: it only wants
# to consume, not (re)declare. Declaration/ownership belongs to setup_topology,
# which guarantees the durable queue with dead-letter arguments already exists.
# Passive avoids any declaration-argument mismatch across library versions.
payments_new_queue_passive = RabbitQueue(
    PAYMENTS_NEW_QUEUE,
    durable=True,
    passive=True,
    routing_key=PAYMENTS_NEW_ROUTING_KEY,
)
