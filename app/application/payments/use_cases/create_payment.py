import hashlib
import json
from typing import Callable

from app.application.payments.commands import CreatePaymentCommand
from app.application.payments.dtos import PaymentView
from app.application.payments.mappers.payment_view_mapper import PaymentViewMapper
from app.domain.common.clock import ClockPort
from app.domain.common.ids import IdGeneratorPort
from app.domain.payments.errors import IdempotencyConflictError
from app.domain.payments.models import OutboxEvent, Payment
from app.domain.payments.ports import PaymentsUnitOfWork


def _fingerprint(command: CreatePaymentCommand) -> str:
    payload = {
        "amount": str(command.amount),
        "currency": command.currency.value,
        "description": command.description,
        "metadata": command.metadata,
        "webhook_url": command.webhook_url,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


class CreatePaymentUseCase:
    def __init__(
        self,
        uow_factory: Callable[[], PaymentsUnitOfWork],
        clock: ClockPort,
        ids: IdGeneratorPort,
    ) -> None:
        self._uow_factory = uow_factory
        self._clock = clock
        self._ids = ids

    async def __call__(self, command: CreatePaymentCommand) -> PaymentView:
        fingerprint = _fingerprint(command)

        async with self._uow_factory() as uow:
            existing = await uow.payments.get_by_idempotency_key(command.idempotency_key)
            if existing is not None:
                if existing.request_fingerprint != fingerprint:
                    raise IdempotencyConflictError(command.idempotency_key)
                return PaymentViewMapper.to_dto(existing)

            now = self._clock.now()
            payment = Payment.create_pending(
                payment_id=self._ids.next(),
                amount=command.amount,
                currency=command.currency,
                description=command.description,
                metadata=dict(command.metadata),
                idempotency_key=command.idempotency_key,
                request_fingerprint=fingerprint,
                webhook_url=command.webhook_url,
                created_at=now,
            )
            event = OutboxEvent(
                id=self._ids.next(),
                aggregate_id=payment.id,
                aggregate_type="payment",
                event_type="payment.created",
                routing_key="payments.new",
                payload={"payment_id": str(payment.id)},
                status="pending",
                attempts=0,
                available_at=now,
                created_at=now,
            )
            await uow.payments.add(payment)
            await uow.outbox.add(event)
            await uow.commit()
            return PaymentViewMapper.to_dto(payment)
