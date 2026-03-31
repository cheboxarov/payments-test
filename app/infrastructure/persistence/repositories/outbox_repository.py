from datetime import datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payments.models import OutboxEvent
from app.infrastructure.persistence.mappers.outbox_mapper import OutboxMapper
from app.infrastructure.persistence.models.outbox import OutboxModel


class SqlAlchemyOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, event: OutboxEvent) -> None:
        self._session.add(OutboxMapper.to_model(event))

    async def fetch_pending_batch(self, limit: int) -> list[OutboxEvent]:
        result = await self._session.execute(
            select(OutboxModel)
            .where(OutboxModel.status == "pending")
            .order_by(OutboxModel.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return [OutboxMapper.to_domain(model) for model in result.scalars().all()]

    async def claim_batch(
        self,
        limit: int,
        now: datetime,
        claimed_until: datetime,
    ) -> list[OutboxEvent]:
        result = await self._session.execute(
            select(OutboxModel)
            .where(OutboxModel.status.in_(("pending", "publishing")))
            .where(OutboxModel.available_at <= now)
            .order_by(OutboxModel.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        models = result.scalars().all()
        for model in models:
            model.status = "publishing"
            model.attempts += 1
            model.available_at = claimed_until
        return [OutboxMapper.to_domain(model) for model in models]

    async def mark_published(self, event_id: UUID, published_at: datetime) -> None:
        model = await self._session.get(OutboxModel, event_id)
        if model is None:
            return
        model.status = "published"
        model.last_error = None
        model.published_at = published_at

    async def mark_pending(
        self,
        event_id: UUID,
        available_at: datetime,
        error_message: str,
    ) -> None:
        model = await self._session.get(OutboxModel, event_id)
        if model is None:
            return
        model.status = "pending"
        model.available_at = available_at
        model.last_error = error_message
