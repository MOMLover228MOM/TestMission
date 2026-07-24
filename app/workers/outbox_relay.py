"""Relay из таблицы outbox в RabbitMQ — publisher-часть Outbox pattern.

Событие пишется в outbox в одной транзакции с платежом, поэтому не теряется,
даже если брокер в тот момент недоступен. Relay опрашивает pending-события и
публикует их. Гарантия — at-least-once: если процесс упадёт между publish и
пометкой published, событие уйдёт повторно (consumer идемпотентен).

События берутся с FOR UPDATE SKIP LOCKED, так что несколько relay-инстансов
не разберут одну и ту же строку.
"""

import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select

from app.core.config import settings
from app.core.constants import PAYMENTS_EXCHANGE, PAYMENTS_NEW_ROUTING_KEY, OutboxStatus
from app.core.db import async_session_factory
from app.models.outbox import OutboxEvent
from app.workers.broker import broker

logger = logging.getLogger("outbox_relay")


async def _publish_batch() -> int:
    """Опубликовать очередную пачку pending-событий. Возвращает число отправленных.

    Каждое событие публикуется и помечается published в своей транзакции —
    падение на одном не откатывает уже отправленные и не держит долгий лок.
    """
    async with async_session_factory() as session:
        result = await session.execute(
            select(OutboxEvent.id)
            .where(OutboxEvent.status == OutboxStatus.PENDING)
            .order_by(OutboxEvent.created_at)
            .limit(settings.outbox_batch_size)
        )
        event_ids = list(result.scalars().all())

    published = 0
    for event_id in event_ids:
        if await _publish_one(event_id):
            published += 1
    return published


async def _publish_one(event_id) -> bool:
    async with async_session_factory() as session, session.begin():
        event = await session.get(
            OutboxEvent, event_id, with_for_update={"skip_locked": True}
        )
        # None — другой инстанс уже забрал строку; не PENDING — уже опубликовано.
        if event is None or event.status != OutboxStatus.PENDING:
            return False

        await broker.publish(
            {
                "event_id": str(event.id),
                "event_type": event.event_type,
                "aggregate_id": event.aggregate_id,
                "payload": event.payload,
            },
            exchange=PAYMENTS_EXCHANGE,
            routing_key=PAYMENTS_NEW_ROUTING_KEY,
            message_id=str(event.id),
            persist=True,
        )
        event.status = OutboxStatus.PUBLISHED
        event.published_at = datetime.now(timezone.utc)
        return True


async def run_relay() -> None:
    logger.info("Outbox relay запущен (интервал %.1f с)", settings.outbox_poll_interval)
    while True:
        try:
            count = await _publish_batch()
            if count:
                logger.info("Опубликовано событий: %d", count)
                continue  # есть backlog — не спим, сразу следующая пачка
        except Exception:
            logger.exception("Ошибка в relay, повтор через интервал")
        await asyncio.sleep(settings.outbox_poll_interval)
