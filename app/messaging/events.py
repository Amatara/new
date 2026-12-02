"""Модели событий очереди (парсеры FastStream)."""
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class PaymentNewEvent(BaseModel):
    """Событие `payments.new`."""

    model_config = ConfigDict(extra="ignore")

    payment_id: UUID
    amount: Decimal | None = None
    currency: str | None = None
    description: str | None = None
    metadata: dict[str, Any] | None = None
    created_at: datetime | None = None
