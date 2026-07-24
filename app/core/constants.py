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


PAYMENTS_EXCHANGE = "payments"
PAYMENTS_NEW_QUEUE = "payments.new"
PAYMENTS_NEW_ROUTING_KEY = "payments.new"

PAYMENTS_RETRY_EXCHANGE = "payments.retry"
PAYMENTS_RETRY_QUEUE = "payments.new.retry"

PAYMENTS_DLX = "payments.dlx"
PAYMENTS_DLQ = "payments.new.dlq"

MAX_PROCESSING_ATTEMPTS = 3
