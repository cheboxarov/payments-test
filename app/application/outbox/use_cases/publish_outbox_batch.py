from collections.abc import Callable
from datetime import datetime, timedelta

from app.domain.payments.models import OutboxEvent
from app.domain.payments.ports import OutboxPublisherPort, PaymentsUnitOfWork


class PublishOutboxBatchUseCase:
    def __init__(
        self,
        uow_factory: Callable[[], PaymentsUnitOfWork],
        publisher: OutboxPublisherPort,
        batch_size: int,
        now: Callable[[], datetime],
        lease_duration: timedelta,
    ) -> None:
        self._uow_factory = uow_factory
        self._publisher = publisher
        self._batch_size = batch_size
        self._now = now
        self._lease_duration = lease_duration

    async def __call__(self) -> int:
        events = await self._claim_batch()
        published_count = 0
        for event in events:
            published_count += await self._publish_one(event)
        return published_count

    async def _claim_batch(self) -> list[OutboxEvent]:
        claimed_at = self._now()
        claimed_until = claimed_at + self._lease_duration
        async with self._uow_factory() as uow:
            events = await uow.outbox.claim_batch(
                self._batch_size,
                now=claimed_at,
                claimed_until=claimed_until,
            )
            await uow.commit()
            return events

    async def _publish_one(self, event: OutboxEvent) -> int:
        try:
            await self._publisher.publish(event.routing_key, event.payload)
        except Exception as exc:
            await self._mark_pending(event.id, str(exc))
            return 0

        await self._mark_published(event.id)
        return 1

    async def _mark_published(self, event_id) -> None:
        async with self._uow_factory() as uow:
            await uow.outbox.mark_published(event_id, self._now())
            await uow.commit()

    async def _mark_pending(self, event_id, error_message: str) -> None:
        async with self._uow_factory() as uow:
            await uow.outbox.mark_pending(event_id, self._now(), error_message)
            await uow.commit()
