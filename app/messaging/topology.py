"""Топология RabbitMQ: обменники, очереди, DLQ."""
from faststream.rabbit import ExchangeType, RabbitExchange, RabbitQueue

from app.config import settings

EXCHANGE = RabbitExchange(
    settings.exchange_name, type=ExchangeType.DIRECT, durable=True
)

PROCESS_QUEUE = RabbitQueue(
    settings.queue_name,
    routing_key=settings.routing_key,
    durable=True,
    arguments={
        "x-dead-letter-exchange": settings.dlx_name,
        "x-dead-letter-routing-key": settings.routing_key,
    },
)

DLX = RabbitExchange(settings.dlx_name, type=ExchangeType.DIRECT, durable=True)

DLQ = RabbitQueue(settings.dlq_name, routing_key=settings.routing_key, durable=True)


async def declare_topology(broker) -> None:
    """Объявляет всю топологию (идемпотентно)."""
    await broker.declare_exchange(EXCHANGE)
    await broker.declare_exchange(DLX)
    process_queue = await broker.declare_queue(PROCESS_QUEUE)
    dlq = await broker.declare_queue(DLQ)
    await process_queue.bind(exchange=EXCHANGE.name, routing_key=settings.routing_key)
    await dlq.bind(exchange=DLX.name, routing_key=settings.routing_key)
