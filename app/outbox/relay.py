"""Outbox relay: публикует события из таблицы `outbox` в RabbitMQ."""
import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select, update

from app.config import settings
from app.db import SessionLocal
from app.models.outbox import OutboxEvent

logger = logging.getLogger("outbox.relay")


class OutboxRelay:
    def __init__(self, broker) -> None:
        self._broker = broker
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop(), name="outbox-relay")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self._process_batch()
            except Exception:  # noqa: BLE001
                logger.exception("Ошибка обработки пачки outbox; повторим позже")
            await asyncio.sleep(settings.outbox_poll_interval)

    async def _process_batch(self) -> None:
        pending: list[tuple[int, str, dict]] = []
        async with SessionLocal() as session:
            async with session.begin():
                rows = (
                    await session.execute(
                        select(OutboxEvent)
                        .where(OutboxEvent.published_at.is_(None))
                        .order_by(OutboxEvent.id)
                        .limit(settings.outbox_batch_size)
                        .with_for_update(skip_locked=True)
                    )
                ).scalars().all()
                pending = [(row.id, row.event_type, row.payload) for row in rows]

        for event_id, event_type, payload in pending:
            await self._broker.publish(
                payload,
                exchange=settings.exchange_name,
                routing_key=event_type,
                headers={"outbox_id": event_id},
                mandatory=True,
            )
            async with SessionLocal() as session:
                async with session.begin():
                    await session.execute(
                        update(OutboxEvent)
                        .where(OutboxEvent.id == event_id)
                        .where(OutboxEvent.published_at.is_(None))
                        .values(published_at=datetime.now(timezone.utc))
                    )
            logger.info("Опубликовано событие id=%s type=%s", event_id, event_type)
