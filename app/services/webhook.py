"""Webhook delivery with in-call exponential-backoff retries."""

import asyncio
import logging

import httpx

from app.core.config import settings

logger = logging.getLogger("webhook")


class WebhookDeliveryError(Exception):
    """Raised when a webhook could not be delivered after all retries."""


async def deliver_webhook(url: str, payload: dict) -> None:
    """POST ``payload`` to ``url``, retrying on failure.

    Retries up to ``webhook_max_retries`` times with exponential backoff.
    Raises ``WebhookDeliveryError`` if every attempt fails so the caller can
    decide to nack the message for broker-level retry / DLQ.
    """
    last_error: Exception | None = None

    for attempt in range(1, settings.webhook_max_retries + 1):
        try:
            async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as client:
                response = await client.post(url, json=payload)
            if 200 <= response.status_code < 300:
                logger.info("Webhook delivered to %s (attempt %d)", url, attempt)
                return
            raise WebhookDeliveryError(
                f"Webhook returned status {response.status_code}"
            )
        except (httpx.HTTPError, WebhookDeliveryError) as exc:
            last_error = exc
            logger.warning(
                "Webhook attempt %d/%d to %s failed: %s",
                attempt,
                settings.webhook_max_retries,
                url,
                exc,
            )
            if attempt < settings.webhook_max_retries:
                delay = (settings.webhook_retry_base_delay_ms / 1000) * (2 ** (attempt - 1))
                await asyncio.sleep(delay)

    raise WebhookDeliveryError(
        f"Webhook to {url} failed after {settings.webhook_max_retries} attempts: {last_error}"
    )
