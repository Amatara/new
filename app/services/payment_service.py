"""Бизнес-логика платежей: создание (с outbox) и чтение."""
import uuid
from datetime import datetime, timezone

from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.outbox import OutboxEvent
from app.models.payment import Payment, PaymentStatus
from app.schemas.payment import PaymentCreate

EVENT_PAYMENT_NEW = "payments.new"


def build_event_payload(payment: Payment) -> dict:
    """Событие `payments.new` для outbox/очереди."""
    return {
        "payment_id": str(payment.id),
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "description": payment.description,
        "metadata": payment.metadata_,
        "created_at": payment.created_at.isoformat() if payment.created_at else None,
    }


async def create_payment(
    session: AsyncSession, data: PaymentCreate, idempotency_key: str
) -> Payment:
    """Создаёт платёж и записывает событие в outbox в одной транзакции."""
    existing = await session.scalar(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    if existing is not None:
        return existing

    now = datetime.now(timezone.utc)
    payment = Payment(
        id=uuid.uuid4(),
        amount=data.amount,
        currency=data.currency,
        description=data.description,
        metadata_=data.metadata,
        status=PaymentStatus.PENDING,
        idempotency_key=idempotency_key,
        webhook_url=str(data.webhook_url),
        created_at=now,
    )
    event = OutboxEvent(
        event_type=EVENT_PAYMENT_NEW,
        payload=build_event_payload(payment),
        created_at=now,
    )
    session.add(payment)
    session.add(event)
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        existing = await session.scalar(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        if existing is None:
            raise
        return existing

    await session.refresh(payment)
    return payment


async def get_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment:
    payment = await session.get(Payment, payment_id)
    if payment is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    return payment
