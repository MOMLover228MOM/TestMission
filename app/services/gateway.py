"""Emulation of an external payment gateway."""

import asyncio
import secrets

from app.core.config import settings
from app.core.constants import PaymentStatus


async def process_via_gateway() -> PaymentStatus:
    """Emulate calling an external gateway.

    Takes 2-5 seconds and succeeds ~90% of the time (10% -> failed), per spec.
    Uses ``secrets`` for randomness (available without seeding constraints).
    """
    span = settings.processing_max_seconds - settings.processing_min_seconds
    delay = settings.processing_min_seconds + secrets.randbelow(int(span * 1000) + 1) / 1000
    await asyncio.sleep(delay)

    # secrets.randbelow(100) in [0, 99]; success when below the success threshold.
    threshold = int(settings.processing_success_rate * 100)
    if secrets.randbelow(100) < threshold:
        return PaymentStatus.SUCCEEDED
    return PaymentStatus.FAILED
