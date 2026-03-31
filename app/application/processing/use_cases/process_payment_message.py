from collections.abc import Callable
from datetime import datetime
from uuid import UUID

from app.domain.payments.enums import PaymentStatus
from app.domain.payments.errors import PaymentNotFoundError
from app.domain.payments.models import Payment
from app.domain.payments.ports import PaymentGatewayPort, PaymentsUnitOfWork


class ProcessPaymentMessageUseCase:
    def __init__(
        self,
        uow_factory: Callable[[], PaymentsUnitOfWork],
        gateway: PaymentGatewayPort,
        now: Callable[[], datetime],
    ) -> None:
        self._uow_factory = uow_factory
        self._gateway = gateway
        self._now = now

    async def __call__(self, payment_id: UUID) -> Payment:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get_by_id(payment_id)
            if payment is None:
                raise PaymentNotFoundError(payment_id)
            if payment.status in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}:
                return payment
            payment.gateway_attempted_at = self._now()
            payment.status = await self._gateway.process(payment)
            payment.processed_at = self._now()
            payment.updated_at = payment.processed_at
            await uow.payments.update(payment)
            await uow.commit()
            return payment
