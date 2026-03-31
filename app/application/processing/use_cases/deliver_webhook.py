from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from app.domain.payments.errors import PaymentNotFoundError
from app.domain.payments.ports import PaymentsUnitOfWork, WebhookSenderPort


@dataclass(frozen=True)
class WebhookDeliveryResult:
    delivery_state: str
    attempts: int


class DeliverWebhookUseCase:
    def __init__(
        self,
        uow_factory: Callable[[], PaymentsUnitOfWork],
        webhook_sender: WebhookSenderPort,
        now: Callable[[], datetime],
    ) -> None:
        self._uow_factory = uow_factory
        self._webhook_sender = webhook_sender
        self._now = now

    async def __call__(self, payment_id: UUID) -> WebhookDeliveryResult:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get_by_id(payment_id)
            if payment is None:
                raise PaymentNotFoundError(payment_id)
            payment.webhook_attempts += 1
            payment.updated_at = self._now()
            try:
                await self._webhook_sender.send_payment_result(payment)
            except Exception as exc:
                payment.webhook_status = "failed"
                payment.webhook_last_error = str(exc)
                await uow.payments.update(payment)
                await uow.commit()
                return WebhookDeliveryResult("failed", payment.webhook_attempts)

            payment.webhook_status = "delivered"
            payment.webhook_delivered_at = self._now()
            payment.webhook_last_error = None
            await uow.payments.update(payment)
            await uow.commit()
            return WebhookDeliveryResult("delivered", payment.webhook_attempts)
