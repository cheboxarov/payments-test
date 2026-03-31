from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.application.processing.use_cases.deliver_webhook import DeliverWebhookUseCase
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import Payment


@dataclass
class FakeWebhookSender:
    should_fail: bool = False
    sent: list[dict] = field(default_factory=list)

    async def send_payment_result(self, payment: Payment) -> None:
        if self.should_fail:
            raise RuntimeError("webhook failed")
        self.sent.append({"payment_id": str(payment.id), "status": payment.status.value})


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


def _finalized_payment() -> Payment:
    payment = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("20.00"),
        currency=Currency.USD,
        description="webhook-order",
        metadata={},
        idempotency_key="idem-webhook",
        request_fingerprint="webhook-fingerprint",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 17, 0, tzinfo=UTC),
    )
    payment.status = PaymentStatus.SUCCEEDED
    payment.processed_at = datetime(2026, 3, 30, 17, 1, tzinfo=UTC)
    return payment


@pytest.mark.asyncio
async def test_deliver_webhook_marks_success() -> None:
    payment = _finalized_payment()
    sender = FakeWebhookSender()
    use_case = DeliverWebhookUseCase(
        uow_factory=lambda: FakeUoW(payment),
        webhook_sender=sender,
        now=lambda: datetime(2026, 3, 30, 17, 2, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.delivery_state == "delivered"
    assert sender.sent[0]["payment_id"] == str(payment.id)


@pytest.mark.asyncio
async def test_deliver_webhook_updates_attempts_and_error_on_failure() -> None:
    payment = _finalized_payment()
    use_case = DeliverWebhookUseCase(
        uow_factory=lambda: FakeUoW(payment),
        webhook_sender=FakeWebhookSender(should_fail=True),
        now=lambda: datetime(2026, 3, 30, 17, 2, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.delivery_state == "failed"
    assert result.attempts == 1
