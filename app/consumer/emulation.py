"""Эмуляция процессинга платежа: 2–5 секунд, успех ~90%."""
import asyncio
import logging
import random

from app.config import settings

logger = logging.getLogger("consumer.emulation")


async def emulate_payment() -> bool:
    """Возвращает True при успешном «проведении» платежа."""
    delay = random.uniform(settings.emulate_delay_min, settings.emulate_delay_max)
    await asyncio.sleep(delay)
    success = random.random() < settings.emulate_success_rate
    logger.info(
        "Эмуляция процессинга: %.2f с -> %s", delay, "succeeded" if success else "failed"
    )
    return success
