"""Enums and RabbitMQ topology constants shared across the service."""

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


# --- RabbitMQ topology ---
# Main flow
PAYMENTS_EXCHANGE = "payments"
PAYMENTS_NEW_QUEUE = "payments.new"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"

# Retry flow: messages that fail processing wait here (TTL) and are
# dead-lettered back to the main queue for another attempt.
PAYMENTS_RETRY_EXCHANGE = "payments.retry"
PAYMENTS_RETRY_QUEUE = "payments.new.retry"

# Dead Letter Queue: messages that exhausted all attempts land here.
PAYMENTS_DLX = "payments.dlx"
PAYMENTS_DLQ = "payments.new.dlq"

# Max processing attempts before a message is routed to the DLQ.
MAX_PROCESSING_ATTEMPTS = 3
