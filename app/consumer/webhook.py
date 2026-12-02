"""Отправка webhook-уведомления о результате платежа."""
import logging

import httpx

from app.config import settings
from app.models.payment import Payment

logger = logging.getLogger("consumer.webhook")


class WebhookError(RuntimeError):
    """Не удалось доставить webhook (транзитная ошибка, подлежит retry)."""


def build_webhook_payload(payment: Payment) -> dict:
    return {
        "event": f"payment.{payment.status.value}",
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "description": payment.description,
        "metadata": payment.metadata_,
        "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
    }


async def send_webhook(payment: Payment) -> None:
    """Отправляет webhook; при неудаче бросает WebhookError (retry)."""
    payload = build_webhook_payload(payment)
    try:
        async with httpx.AsyncClient(timeout=settings.webhook_timeout) as client:
            response = await client.post(payment.webhook_url, json=payload)
            response.raise_for_status()
    except httpx.HTTPError as exc:
        detail = str(exc).strip() or type(exc).__name__
        logger.warning("Webhook на %s не доставлен: %s", payment.webhook_url, detail)
        raise WebhookError(detail) from exc
    logger.info("Webhook доставлен для платежа %s", payment.id)
