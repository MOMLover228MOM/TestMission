"""Общие enum'ы и имена очередей/обменников RabbitMQ."""

from enum import StrEnum


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class OutboxStatus(StrEnum):
    PENDING = "pending"
    PUBLISHED = "published"


# Основной поток
PAYMENTS_EXCHANGE = "payments"
PAYMENTS_NEW_QUEUE = "payments.new"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"

# Ретрай: сообщение ждёт TTL и дед-леттерится обратно в основную очередь
PAYMENTS_RETRY_EXCHANGE = "payments.retry"
PAYMENTS_RETRY_QUEUE = "payments.new.retry"

# Dead Letter Queue — сюда после исчерпания попыток
PAYMENTS_DLX = "payments.dlx"
PAYMENTS_DLQ = "payments.new.dlq"

# Сколько попыток обработки до отправки в DLQ
MAX_PROCESSING_ATTEMPTS = 3
