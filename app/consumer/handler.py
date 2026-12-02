"""Consumer `payments.new`: эмуляция, статус, webhook, retry/DLQ."""
import asyncio
import logging
from datetime import datetime, timezone

from faststream import FastStream
from faststream.rabbit import RabbitBroker, RabbitMessage

from app.config import settings
from app.consumer.emulation import emulate_payment
from app.consumer.webhook import send_webhook
from app.db import SessionLocal
from app.messaging.events import PaymentNewEvent
from app.messaging.topology import EXCHANGE, PROCESS_QUEUE, declare_topology
from app.models.payment import Payment, PaymentStatus

logger = logging.getLogger("consumer.handler")

HEADER_ATTEMPT = "x-attempt"
HEADER_LAST_ERROR = "x-last-error"


def _err_text(exc: BaseException) -> str:
    """Диагностичная строка ошибки (str(ConnectError) может быть пустым)."""
    return (str(exc).strip() or type(exc).__name__)[:512]


class PermanentError(RuntimeError):
    """Неизлечимая ошибка (например, платёж не найден) — сразу в DLQ."""


def _attempt(raw: RabbitMessage) -> int:
    try:
        return int(raw.headers.get(HEADER_ATTEMPT, 0))
    except (TypeError, ValueError):
        return 0


async def _process_payment(event: PaymentNewEvent) -> None:
    """Обработка события: эмуляция (если pending) + статус + webhook."""
    async with SessionLocal() as session:
        payment = await session.get(Payment, event.payment_id, with_for_update=True)
        if payment is None:
            raise PermanentError(f"Платёж {event.payment_id} не найден в БД")

        if payment.status == PaymentStatus.PENDING:
            success = await emulate_payment()
            payment.status = PaymentStatus.SUCCEEDED if success else PaymentStatus.FAILED
            payment.processed_at = datetime.now(timezone.utc)
            await session.commit()
            await session.refresh(payment)
        await send_webhook(payment)


def create_app() -> FastStream:
    """Создаёт FastStream-приложение с подписчиком `payments.process`."""
    broker = RabbitBroker(settings.rabbitmq_url)
    app = FastStream(broker)

    @app.after_startup
    async def _declare_topology() -> None:
        await declare_topology(broker)
        logger.info("Топология объявлена; DLQ=%s", settings.dlq_name)

    @broker.subscriber(
        PROCESS_QUEUE,
        EXCHANGE,
    )
    async def on_payment_new(event: PaymentNewEvent, raw: RabbitMessage) -> None:
        attempt = _attempt(raw)
        logger.info(
            "Получено payments.new: payment_id=%s attempt=%s",
            event.payment_id,
            attempt,
        )

        try:
            await _process_payment(event)
            return
        except PermanentError as exc:
            logger.error("Неизлечимая ошибка, в DLQ: %s", exc)
            await _publish_to_dlq(broker, event, raw, attempt, _err_text(exc))
            return
        except Exception as exc:  # noqa: BLE001
            if attempt + 1 < settings.max_attempts:
                delay = settings.retry_base_delay * (2**attempt)
                logger.warning(
                    "Ошибка (попытка %s/%s), повтор через %.0f с: %s",
                    attempt + 1,
                    settings.max_attempts,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)
                try:
                    await broker.publish(
                        event.model_dump(mode="json"),
                        exchange=settings.exchange_name,
                        routing_key=settings.routing_key,
                        headers={
                            **dict(raw.headers),
                            HEADER_ATTEMPT: attempt + 1,
                            HEADER_LAST_ERROR: _err_text(exc),
                        },
                        mandatory=True,
                    )
                except Exception as publish_exc:
                    logger.error(
                        "Не удалось переопубликовать событие (исходное вернётся в очередь): %s",
                        publish_exc,
                    )
                    raise
            else:
                logger.error(
                    "Использованы все %s попыток, в DLQ: %s", settings.max_attempts, exc
                )
                await _publish_to_dlq(broker, event, raw, attempt, _err_text(exc))
            return

    return app


async def _publish_to_dlq(
    broker: RabbitBroker,
    event: PaymentNewEvent,
    raw: RabbitMessage,
    attempt: int,
    error: str,
) -> None:
    """Переопубликовывает сообщение в DLX (очередь `payments.dlq`)."""
    try:
        await broker.publish(
            event.model_dump(mode="json"),
            exchange=settings.dlx_name,
            routing_key=settings.routing_key,
            headers={
                **dict(raw.headers),
                HEADER_ATTEMPT: attempt,
                HEADER_LAST_ERROR: error[:512],
            },
            mandatory=True,
        )
    except Exception as publish_exc:
        logger.error("Не удалось опубликовать событие в DLQ %s: %s", settings.dlx_name, publish_exc)
        raise
    logger.info("Сообщение перемещено в DLQ %s", settings.dlq_name)
