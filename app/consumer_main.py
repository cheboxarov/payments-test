import asyncio

from app.bootstrap.consumer import build_consumer_container


async def main() -> None:
    container = build_consumer_container()
    async with container:
        await container.broker.start()
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
