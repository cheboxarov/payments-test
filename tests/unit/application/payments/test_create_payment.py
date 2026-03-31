from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.application.payments.commands import CreatePaymentCommand
from app.application.payments.use_cases.create_payment import CreatePaymentUseCase
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.errors import IdempotencyConflictError
from app.domain.payments.models import OutboxEvent, Payment


@dataclass
class FakeClock:
    now_value: datetime

    def now(self) -> datetime:
        return self.now_value


@dataclass
class FakeIds:
    values: list[UUID]

    def next(self) -> UUID:
        return self.values.pop(0)


@dataclass
class FakePayments:
    by_idempotency_key: dict[str, Payment] = field(default_factory=dict)
    added: list[Payment] = field(default_factory=list)

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        return self.by_idempotency_key.get(key)

    async def add(self, payment: Payment) -> None:
        self.by_idempotency_key[payment.idempotency_key] = payment
        self.added.append(payment)


@dataclass
class FakeOutbox:
    added: list[OutboxEvent] = field(default_factory=list)

    async def add(self, event: OutboxEvent) -> None:
        self.added.append(event)


class FakeUoW:
    def __init__(self, payments: FakePayments, outbox: FakeOutbox) -> None:
        self.payments = payments
        self.outbox = outbox
        self.committed = False

    async def __aenter__(self) -> "FakeUoW":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


def _command() -> CreatePaymentCommand:
    return CreatePaymentCommand(
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "42"},
        webhook_url="https://example.com/webhooks/payments",
        idempotency_key="idem-42",
    )


@pytest.mark.asyncio
async def test_create_payment_persists_payment_and_outbox() -> None:
    payments = FakePayments()
    outbox = FakeOutbox()
    use_case = CreatePaymentUseCase(
        uow_factory=lambda: FakeUoW(payments, outbox),
        clock=FakeClock(datetime(2026, 3, 30, 10, 0, tzinfo=UTC)),
        ids=FakeIds([uuid4(), uuid4()]),
    )

    result = await use_case(_command())

    assert result.status is PaymentStatus.PENDING
    assert payments.added[0].id == result.payment_id
    assert outbox.added[0].routing_key == "payments.new"


@pytest.mark.asyncio
async def test_create_payment_returns_existing_payment_for_matching_replay() -> None:
    existing = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "42"},
        idempotency_key="idem-42",
        request_fingerprint="d43196700b1d338ef019cd8a7ddfaa0e3cd597488661852972adab3422a6ba44",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 10, 0, tzinfo=UTC),
    )
    payments = FakePayments(by_idempotency_key={"idem-42": existing})
    use_case = CreatePaymentUseCase(
        uow_factory=lambda: FakeUoW(payments, FakeOutbox()),
        clock=FakeClock(datetime(2026, 3, 30, 10, 1, tzinfo=UTC)),
        ids=FakeIds([uuid4(), uuid4()]),
    )

    result = await use_case(_command())

    assert result.payment_id == existing.id


@pytest.mark.asyncio
async def test_create_payment_raises_conflict_for_same_key_different_payload() -> None:
    existing = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "41"},
        idempotency_key="idem-42",
        request_fingerprint="other",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 10, 0, tzinfo=UTC),
    )
    payments = FakePayments(by_idempotency_key={"idem-42": existing})
    use_case = CreatePaymentUseCase(
        uow_factory=lambda: FakeUoW(payments, FakeOutbox()),
        clock=FakeClock(datetime(2026, 3, 30, 10, 1, tzinfo=UTC)),
        ids=FakeIds([uuid4(), uuid4()]),
    )

    with pytest.raises(IdempotencyConflictError):
        await use_case(_command())
