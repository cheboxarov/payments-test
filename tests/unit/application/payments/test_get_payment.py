from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.application.payments.queries import GetPaymentQuery
from app.application.payments.use_cases.get_payment import GetPaymentUseCase
from app.domain.payments.enums import Currency
from app.domain.payments.errors import PaymentNotFoundError
from app.domain.payments.models import Payment


@dataclass
class FakePayments:
    stored: Payment | None

    async def get_by_id(self, payment_id):
        if self.stored and self.stored.id == payment_id:
            return self.stored
        return None


class FakeUoW:
    def __init__(self, payment: Payment | None) -> None:
        self.payments = FakePayments(payment)

    async def __aenter__(self) -> "FakeUoW":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


@pytest.mark.asyncio
async def test_get_payment_returns_snapshot() -> None:
    payment = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("10.00"),
        currency=Currency.RUB,
        description="order",
        metadata={"a": 1},
        idempotency_key="idem",
        request_fingerprint="fingerprint",
        webhook_url="https://example.com/webhook",
        created_at=datetime(2026, 3, 30, 9, 0, tzinfo=UTC),
    )
    use_case = GetPaymentUseCase(lambda: FakeUoW(payment))

    result = await use_case(GetPaymentQuery(payment_id=payment.id))

    assert result.payment_id == payment.id
    assert result.amount == Decimal("10.00")


@pytest.mark.asyncio
async def test_get_payment_raises_not_found() -> None:
    use_case = GetPaymentUseCase(lambda: FakeUoW(None))

    with pytest.raises(PaymentNotFoundError):
        await use_case(GetPaymentQuery(payment_id=uuid4()))
