"""FastAPI-приложение: API + outbox relay (фоновая задача процесса API)."""
import logging
from contextlib import asynccontextmanager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
)

from fastapi import FastAPI
from faststream import FastStream
from faststream.rabbit import RabbitBroker

from app.api.v1.router import api_router
from app.config import settings
from app.messaging.topology import declare_topology
from app.outbox.relay import OutboxRelay

logger = logging.getLogger("api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    broker = RabbitBroker(settings.rabbitmq_url)
    publisher_app = FastStream(broker)
    await publisher_app.start()
    await declare_topology(broker)
    relay = OutboxRelay(broker)
    await relay.start()
    logger.info("API запущен; outbox relay активен")
    try:
        yield
    finally:
        await relay.stop()
        await publisher_app.stop()
        logger.info("API остановлен")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Async Payment Processing Service",
        version="1.0.0",
        description=(
            "Асинхронный сервис процессинга платежей: "
            "outbox + RabbitMQ + consumer + DLQ."
        ),
        lifespan=lifespan,
    )
    app.include_router(api_router)

    @app.get("/healthz", tags=["health"], summary="Проверка живости")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=True)
