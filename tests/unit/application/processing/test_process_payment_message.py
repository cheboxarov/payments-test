from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.application.processing.use_cases.process_payment_message import ProcessPaymentMessageUseCase
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import Payment


@dataclass
class FakeGateway:
    next_status: PaymentStatus

    async def process(self, payment: Payment) -> PaymentStatus:
        return self.next_status


class FakePayments:
    def __init__(self, payment: Payment) -> None:
        self.payment = payment

    async def get_by_id(self, payment_id):
        return self.payment if self.payment.id == payment_id else None

    async def update(self, payment: Payment) -> None:
        self.payment = payment


class FakeUoW:
    def __init__(self, payment: Payment) -> None:
        self.payments = FakePayments(payment)
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def commit(self):
        self.committed = True


def _payment() -> Payment:
    return Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("50.00"),
        currency=Currency.USD,
        description="process-order",
        metadata={},
        idempotency_key="idem-process",
        request_fingerprint="process-fingerprint",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 16, 0, tzinfo=UTC),
    )


@pytest.mark.asyncio
async def test_process_message_marks_payment_succeeded() -> None:
    payment = _payment()
    use_case = ProcessPaymentMessageUseCase(
        uow_factory=lambda: FakeUoW(payment),
        gateway=FakeGateway(PaymentStatus.SUCCEEDED),
        now=lambda: datetime(2026, 3, 30, 16, 5, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.status is PaymentStatus.SUCCEEDED
    assert result.processed_at is not None


@pytest.mark.asyncio
async def test_process_message_is_idempotent_for_finalized_payment() -> None:
    payment = _payment()
    payment.status = PaymentStatus.FAILED
    use_case = ProcessPaymentMessageUseCase(
        uow_factory=lambda: FakeUoW(payment),
        gateway=FakeGateway(PaymentStatus.SUCCEEDED),
        now=lambda: datetime(2026, 3, 30, 16, 5, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.status is PaymentStatus.FAILED
