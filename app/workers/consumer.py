"""Single consumer that processes payments end to end.

For each ``payments.new`` message it:
  1. Loads the payment and emulates gateway processing (2-5s, 90%/10%).
  2. Updates the payment status in the DB.
  3. Sends a webhook notification (with its own in-call retries).
  4. On any unrecoverable error, drives broker-level retry: the message is
     rejected and dead-lettered to the retry queue (exponential TTL), then
     replayed. After MAX_PROCESSING_ATTEMPTS it is sent to the DLQ.
"""

import logging
from datetime import datetime, timezone
from uuid import UUID

import aio_pika
from faststream.rabbit import RabbitMessage

from app.core.config import settings
from app.core.constants import (
    MAX_PROCESSING_ATTEMPTS,
    PAYMENTS_DLX,
    PAYMENTS_NEW_ROUTING_KEY,
    PAYMENTS_RETRY_EXCHANGE,
    PaymentStatus,
)
from app.core.db import async_session_factory
from app.models.payment import Payment
from app.services.gateway import process_via_gateway
from app.services.webhook import WebhookDeliveryError, deliver_webhook
from app.workers.broker import broker, payments_new_queue_passive

logger = logging.getLogger("consumer")


def _attempt_number(message: RabbitMessage) -> int:
    """Derive the current attempt (1-based) from RabbitMQ's x-death header.

    x-death accumulates the number of times a message was dead-lettered from
    the retry queue. Attempt 1 = first delivery (no x-death yet).
    """
    headers = message.headers or {}
    x_death = headers.get("x-death")
    if not x_death:
        return 1
    total = 0
    for entry in x_death:
        if entry.get("queue") and "retry" in str(entry.get("queue")):
            total += int(entry.get("count", 0))
    return total + 1


async def _update_payment_status(payment_id: UUID, status: PaymentStatus) -> Payment | None:
    async with async_session_factory() as session:
        async with session.begin():
            payment = await session.get(Payment, payment_id, with_for_update=True)
            if payment is None:
                return None
            payment.status = status
            payment.processed_at = datetime.now(timezone.utc)
        await session.refresh(payment)
        return payment


async def _send_to_retry_or_dlq(message: RabbitMessage, attempt: int) -> None:
    """Republish the raw message to the retry queue with exponential TTL, or to
    the DLQ once attempts are exhausted. Reuses the broker's live connection."""
    raw: aio_pika.IncomingMessage = message.raw_message
    body = raw.body
    headers = dict(raw.headers or {})

    channel = await broker._connection.channel()
    try:
        if attempt >= MAX_PROCESSING_ATTEMPTS:
            # Terminal: route straight to the DLQ.
            dlx = await channel.get_exchange(PAYMENTS_DLX)
            await dlx.publish(
                aio_pika.Message(
                    body=body,
                    headers=headers,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=PAYMENTS_NEW_ROUTING_KEY,
            )
            logger.error(
                "Payment message sent to DLQ after %d attempts (message_id=%s)",
                attempt,
                raw.message_id,
            )
            return

        # Exponential backoff delay for this attempt.
        delay_ms = settings.webhook_retry_base_delay_ms * (2 ** (attempt - 1))
        retry_exchange = await channel.get_exchange(PAYMENTS_RETRY_EXCHANGE)
        await retry_exchange.publish(
            aio_pika.Message(
                body=body,
                headers=headers,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                expiration=delay_ms / 1000,  # seconds; per-message TTL
            ),
            routing_key=PAYMENTS_NEW_ROUTING_KEY,
        )
        logger.warning(
            "Payment message scheduled for retry #%d in %dms (message_id=%s)",
            attempt,
            delay_ms,
            raw.message_id,
        )
    finally:
        await channel.close()


@broker.subscriber(payments_new_queue_passive)
async def handle_payment(event: dict, message: RabbitMessage) -> None:
    payload = event.get("payload", {})
    payment_id_str = payload.get("payment_id")
    if not payment_id_str:
        logger.error("Message without payment_id, ignoring: %s", event)
        return

    payment_id = UUID(payment_id_str)
    attempt = _attempt_number(message)
    logger.info("Processing payment %s (attempt %d)", payment_id, attempt)

    try:
        # 1. Emulate external gateway processing.
        result_status = await process_via_gateway()

        # 2. Persist the resulting status.
        payment = await _update_payment_status(payment_id, result_status)
        if payment is None:
            logger.error("Payment %s not found, dropping message", payment_id)
            return
        logger.info("Payment %s -> %s", payment_id, result_status)

        # 3. Notify via webhook (has its own in-call retries).
        if payment.webhook_url:
            await deliver_webhook(
                payment.webhook_url,
                {
                    "payment_id": str(payment.id),
                    "status": payment.status,
                    "amount": str(payment.amount),
                    "currency": payment.currency,
                    "processed_at": payment.processed_at.isoformat()
                    if payment.processed_at
                    else None,
                },
            )
    except WebhookDeliveryError as exc:
        # Webhook exhausted its own retries -> escalate to broker-level retry/DLQ.
        logger.warning("Webhook delivery failed for %s: %s", payment_id, exc)
        await _send_to_retry_or_dlq(message, attempt)
        return
    except Exception:  # noqa: BLE001
        # Any other processing failure also goes through retry/DLQ.
        logger.exception("Processing failed for %s", payment_id)
        await _send_to_retry_or_dlq(message, attempt)
        return
