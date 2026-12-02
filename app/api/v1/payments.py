"""Эндпоинты платежей."""
from uuid import UUID

from fastapi import APIRouter, Depends, Header, status

from app.api.deps import SessionDep
from app.core.security import verify_api_key
from app.models.payment import Payment
from app.schemas.payment import (
    PaymentAccepted,
    PaymentCreate,
    PaymentRead,
)
from app.services.payment_service import create_payment, get_payment

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])


def to_accepted(payment: Payment) -> PaymentAccepted:
    return PaymentAccepted(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


def to_read(payment: Payment) -> PaymentRead:
    return PaymentRead(
        id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=payment.metadata_,
        status=payment.status,
        idempotency_key=payment.idempotency_key,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )


@router.post(
    "",
    response_model=PaymentAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(verify_api_key)],
    summary="Создать платёж",
)
async def create_payment_endpoint(
    data: PaymentCreate,
    session: SessionDep,
    idempotency_key: str = Header(
        ..., alias="Idempotency-Key", description="Ключ идемпотентности запроса"
    ),
) -> PaymentAccepted:
    """Принимает платёж (202) и ставит событие `payments.new` в очередь на обработку."""
    payment = await create_payment(session, data, idempotency_key)
    return to_accepted(payment)


@router.get(
    "/{payment_id}",
    response_model=PaymentRead,
    dependencies=[Depends(verify_api_key)],
    summary="Получить платёж по id",
)
async def get_payment_endpoint(
    payment_id: UUID,
    session: SessionDep,
) -> PaymentRead:
    payment = await get_payment(session, payment_id)
    return to_read(payment)
