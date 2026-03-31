import asyncio

from app.bootstrap.relay import build_relay_container


async def main() -> None:
    container = build_relay_container()
    async with container:
        await container.runner.run_forever()


if __name__ == "__main__":
    asyncio.run(main())
