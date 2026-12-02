"""Точка входа consumer-процесса: `python -m app.worker`."""
import asyncio
import logging


async def main() -> None:
    from app.consumer.handler import create_app

    app = create_app()
    await app.run()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    )
    asyncio.run(main())
