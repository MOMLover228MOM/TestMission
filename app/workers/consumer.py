"""Обработчик очереди payments.new: гоняет платёж через шлюз и шлёт webhook.

Обработка идемпотентна: шлюз дёргается только для платежей в статусе pending.
Если сообщение прилетело повторно (после ретрая из-за неотправленного
webhook), статус уже проставлен и мы не перезапускаем шлюз заново — только
пытаемся до-доставить уведомление.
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
    """Номер попытки (с 1) по заголовку x-death.

    RabbitMQ инкрементит count каждый раз, когда сообщение дед-леттерится из
    retry-очереди по TTL. Первая доставка — x-death ещё нет, значит попытка 1.
    """
    x_death = (message.headers or {}).get("x-death")
    if not x_death:
        return 1
    retries = sum(
        int(e.get("count", 0))
        for e in x_death
        if "retry" in str(e.get("queue", ""))
    )
    return retries + 1


async def _process_payment(payment_id: UUID) -> Payment | None:
    """Прогнать платёж через шлюз ровно один раз.

    Возвращает платёж. Блокировка строки + проверка статуса не дают повторно
    обработать уже завершённый платёж, если сообщение придёт снова.
    """
    async with async_session_factory() as session, session.begin():
        payment = await session.get(Payment, payment_id, with_for_update=True)
        if payment is None:
            return None
        if payment.status != PaymentStatus.PENDING:
            # Уже обработан — шлюз не трогаем, отдаём как есть.
            return payment

        payment.status = await process_via_gateway()
        payment.processed_at = datetime.now(timezone.utc)
        logger.info("Платёж %s -> %s", payment_id, payment.status)
        return payment


async def _send_to_retry_or_dlq(message: RabbitMessage, attempt: int) -> None:
    """Отправить сообщение на ретрай (с экспоненциальной задержкой) или в DLQ.

    Ретрай — это публикация в retry-очередь с per-message TTL, откуда сообщение
    дед-леттерится обратно в основную очередь. После исчерпания попыток уходит
    в DLQ на разбор.
    """
    raw = message.raw_message
    channel = await broker._connection.channel()
    try:
        if attempt >= MAX_PROCESSING_ATTEMPTS:
            dlx = await channel.get_exchange(PAYMENTS_DLX)
            await dlx.publish(
                aio_pika.Message(
                    body=raw.body,
                    headers=dict(raw.headers or {}),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=PAYMENTS_NEW_ROUTING_KEY,
            )
            logger.error("Сообщение ушло в DLQ после %d попыток (%s)", attempt, raw.message_id)
            return

        delay_ms = settings.webhook_retry_base_delay_ms * (2 ** (attempt - 1))
        retry_exchange = await channel.get_exchange(PAYMENTS_RETRY_EXCHANGE)
        await retry_exchange.publish(
            aio_pika.Message(
                body=raw.body,
                headers=dict(raw.headers or {}),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                expiration=delay_ms / 1000,
            ),
            routing_key=PAYMENTS_NEW_ROUTING_KEY,
        )
        logger.warning("Ретрай #%d через %d мс (%s)", attempt, delay_ms, raw.message_id)
    finally:
        await channel.close()


@broker.subscriber(payments_new_queue_passive)
async def handle_payment(event: dict, message: RabbitMessage) -> None:
    payment_id_str = event.get("payload", {}).get("payment_id")
    if not payment_id_str:
        logger.error("Сообщение без payment_id, пропускаю: %s", event)
        return

    payment_id = UUID(payment_id_str)
    attempt = _attempt_number(message)
    logger.info("Обрабатываю платёж %s (попытка %d)", payment_id, attempt)

    payment = await _process_payment(payment_id)
    if payment is None:
        logger.error("Платёж %s не найден, пропускаю", payment_id)
        return

    if not payment.webhook_url:
        return

    # Обработка платежа завершена; дальше ретраим только доставку webhook.
    try:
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
        logger.warning("Webhook для %s не доставлен: %s", payment_id, exc)
        await _send_to_retry_or_dlq(message, attempt)
