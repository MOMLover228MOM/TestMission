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

payments_exchange = RabbitExchange(PAYMENTS_EXCHANGE, type=ExchangeType.DIRECT, durable=True)
retry_exchange = RabbitExchange(PAYMENTS_RETRY_EXCHANGE, type=ExchangeType.DIRECT, durable=True)
dlx_exchange = RabbitExchange(PAYMENTS_DLX, type=ExchangeType.DIRECT, durable=True)

payments_new_queue = RabbitQueue(
    PAYMENTS_NEW_QUEUE, durable=True, routing_key=PAYMENTS_NEW_ROUTING_KEY
)

payments_retry_queue = RabbitQueue(
    PAYMENTS_RETRY_QUEUE,
    durable=True,
    routing_key=PAYMENTS_NEW_ROUTING_KEY,
    arguments={
        "x-dead-letter-exchange": PAYMENTS_EXCHANGE,
        "x-dead-letter-routing-key": PAYMENTS_NEW_ROUTING_KEY,
    },
)

payments_dlq = RabbitQueue(PAYMENTS_DLQ, durable=True, routing_key=PAYMENTS_NEW_ROUTING_KEY)

payments_new_queue_passive = RabbitQueue(
    PAYMENTS_NEW_QUEUE, durable=True, passive=True, routing_key=PAYMENTS_NEW_ROUTING_KEY
)
