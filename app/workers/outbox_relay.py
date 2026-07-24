"""Outbox relay: polls pending outbox events and publishes them to RabbitMQ.

This is the "publisher" half of the Outbox pattern. It guarantees that every
event written to the outbox table (in the same transaction as the payment) is
eventually delivered to the broker, exactly once from the DB's point of view.

Concurrency-safe: rows are locked with ``FOR UPDATE SKIP LOCKED`` so multiple
relay instances never publish the same event twice.
"""

import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select, update

from app.core.config import settings
from app.core.constants import (
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_ROUTING_KEY,
    OutboxStatus,
)
from app.core.db import async_session_factory
from app.models.outbox import OutboxEvent
from app.workers.broker import broker

logger = logging.getLogger("outbox_relay")


async def _publish_batch() -> int:
    """Publish one batch of pending outbox events. Returns count published."""
    async with async_session_factory() as session:
        async with session.begin():
            result = await session.execute(
                select(OutboxEvent)
                .where(OutboxEvent.status == OutboxStatus.PENDING)
                .order_by(OutboxEvent.created_at)
                .limit(settings.outbox_batch_size)
                .with_for_update(skip_locked=True)
            )
            events = list(result.scalars().all())

            if not events:
                return 0

            published_ids = []
            for event in events:
                message = {
                    "event_id": str(event.id),
                    "event_type": event.event_type,
                    "aggregate_id": event.aggregate_id,
                    "payload": event.payload,
                }
                # message_id lets the consumer deduplicate if needed.
                await broker.publish(
                    message,
                    exchange=PAYMENTS_EXCHANGE,
                    routing_key=PAYMENTS_NEW_ROUTING_KEY,
                    message_id=str(event.id),
                    persist=True,
                )
                published_ids.append(event.id)

            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id.in_(published_ids))
                .values(
                    status=OutboxStatus.PUBLISHED,
                    published_at=datetime.now(timezone.utc),
                )
            )
            # Commit happens on session.begin() context exit — the status update
            # and the (already sent) publish are consistent: rows stay PENDING and
            # get republished if the process dies mid-batch (at-least-once).
            return len(published_ids)


async def run_relay() -> None:
    """Continuously poll and publish pending outbox events."""
    logger.info("Outbox relay started (poll interval=%.1fs)", settings.outbox_poll_interval)
    while True:
        try:
            count = await _publish_batch()
            if count:
                logger.info("Published %d outbox event(s)", count)
                # Drain quickly when there is a backlog.
                continue
        except Exception:  # noqa: BLE001 - relay must never crash the loop
            logger.exception("Outbox relay batch failed; retrying")
        await asyncio.sleep(settings.outbox_poll_interval)
