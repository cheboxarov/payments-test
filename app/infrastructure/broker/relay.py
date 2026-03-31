import asyncio

from app.application.outbox.use_cases.publish_outbox_batch import PublishOutboxBatchUseCase


class RelayRunner:
    def __init__(
        self,
        publish_outbox_batch: PublishOutboxBatchUseCase,
        poll_interval_seconds: int,
    ) -> None:
        self._publish_outbox_batch = publish_outbox_batch
        self._poll_interval_seconds = poll_interval_seconds

    async def run_once(self) -> int:
        return await self._publish_outbox_batch()

    async def run_forever(self) -> None:
        while True:
            await self.run_once()
            await asyncio.sleep(self._poll_interval_seconds)
