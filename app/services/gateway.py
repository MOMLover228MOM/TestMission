"""Эмуляция внешнего платёжного шлюза."""

import asyncio
import random

from app.core.config import settings
from app.core.constants import PaymentStatus


async def process_via_gateway() -> PaymentStatus:
    """Изобразить обращение к шлюзу: 2-5 секунд, ~90% успех, ~10% отказ."""
    delay = random.uniform(settings.processing_min_seconds, settings.processing_max_seconds)
    await asyncio.sleep(delay)

    if random.random() < settings.processing_success_rate:
        return PaymentStatus.SUCCEEDED
    return PaymentStatus.FAILED
