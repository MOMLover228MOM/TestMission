"""Доставка webhook с экспоненциальным backoff."""

import asyncio
import logging

import httpx

from app.core.config import settings

logger = logging.getLogger("webhook")


class WebhookDeliveryError(Exception):
    """Webhook не доставлен за все попытки."""


async def deliver_webhook(url: str, payload: dict) -> None:
    """POST payload на url. Не доставили за webhook_max_retries — кидаем ошибку,
    и уже consumer решает, слать ли сообщение на брокерный ретрай/в DLQ."""
    last_error: Exception | None = None

    for attempt in range(1, settings.webhook_max_retries + 1):
        try:
            async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
                response = await client.post(url, json=payload)
            response.raise_for_status()
            logger.info("Webhook доставлен на %s (попытка %d)", url, attempt)
            return
        except httpx.HTTPError as exc:
            last_error = exc
            logger.warning(
                "Webhook на %s не прошёл (попытка %d/%d): %s",
                url, attempt, settings.webhook_max_retries, exc,
            )
            if attempt < settings.webhook_max_retries:
                delay = (settings.webhook_retry_base_delay_ms / 1000) * (2 ** (attempt - 1))
                await asyncio.sleep(delay)

    raise WebhookDeliveryError(f"не доставлен на {url}: {last_error}")
