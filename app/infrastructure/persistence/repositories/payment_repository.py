from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payments.errors import PaymentNotFoundError
from app.domain.payments.models import Payment
from app.infrastructure.persistence.mappers.payment_mapper import PaymentMapper
from app.infrastructure.persistence.models.payment import PaymentModel


class SqlAlchemyPaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        model = await self._session.get(PaymentModel, payment_id)
        if model is None:
            return None
        return PaymentMapper.to_domain(model)

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        from sqlalchemy import select

        result = await self._session.execute(
            select(PaymentModel).where(PaymentModel.idempotency_key == key)
        )
        model = result.scalar_one_or_none()
        if model is None:
            return None
        return PaymentMapper.to_domain(model)

    async def add(self, payment: Payment) -> None:
        self._session.add(PaymentMapper.to_model(payment))

    async def update(self, payment: Payment) -> None:
        model = await self._session.get(PaymentModel, payment.id)
        if model is None:
            raise PaymentNotFoundError(payment.id)
        PaymentMapper.apply_to_model(payment, model)
