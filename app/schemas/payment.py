"""Схемы запроса/ответа для платежей."""
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, HttpUrl

from app.models.payment import Currency, PaymentStatus


class PaymentCreate(BaseModel):
    """Тело POST /api/v1/payments."""

    amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2, description="Сумма платежа")
    currency: Currency = Field(description="Валюта: RUB, USD или EUR")
    description: str = Field(min_length=1, max_length=500, description="Описание")
    metadata: dict[str, Any] = Field(default_factory=dict, description="Доп. данные (JSON)")
    webhook_url: HttpUrl = Field(
        max_length=2048,
        description="URL для webhook-уведомления о результате",
    )


class PaymentAccepted(BaseModel):
    """Ответ 202 на создание платежа."""

    payment_id: UUID
    status: PaymentStatus
    created_at: datetime


class PaymentRead(BaseModel):
    """Детальная информация о платеже (GET /api/v1/payments/{id})."""

    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None = None
