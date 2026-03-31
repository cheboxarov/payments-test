from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.domain.payments.enums import Currency
from app.domain.payments.models import OutboxEvent, Payment
from app.infrastructure.persistence.models.outbox import OutboxModel
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork


@pytest.mark.asyncio
async def test_commit_persists_payment_and_outbox_in_one_transaction(
    test_session_factory,
) -> None:
    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        now = datetime(2026, 3, 30, 12, 0, tzinfo=UTC)
        payment = Payment.create_pending(
            payment_id=uuid4(),
            amount=Decimal("99.99"),
            currency=Currency.EUR,
            description="integration-order",
            metadata={"order_id": "99"},
            idempotency_key="idem-99",
            request_fingerprint="fingerprint-99",
            webhook_url="https://example.com/webhooks/payments",
            created_at=now,
        )
        event = OutboxEvent(
            id=uuid4(),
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

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        persisted = await uow.payments.get_by_id(payment.id)
        pending = await uow.outbox.fetch_pending_batch(limit=10)

    assert persisted is not None
    assert [item.id for item in pending] == [event.id]


@pytest.mark.asyncio
async def test_uncommitted_changes_are_not_visible(test_session_factory) -> None:
    payment_id = uuid4()
    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        now = datetime(2026, 3, 30, 12, 5, tzinfo=UTC)
        payment = Payment.create_pending(
            payment_id=payment_id,
            amount=Decimal("15.00"),
            currency=Currency.RUB,
            description="rollback-order",
            metadata={},
            idempotency_key="idem-rollback",
            request_fingerprint="rollback",
            webhook_url="https://example.com/webhooks/payments",
            created_at=now,
        )
        await uow.payments.add(payment)

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        persisted = await uow.payments.get_by_id(payment_id)

    assert persisted is None


@pytest.mark.asyncio
async def test_claim_batch_marks_event_as_publishing_and_reclaims_after_lease(
    test_session_factory,
) -> None:
    now = datetime(2026, 3, 31, 9, 0, tzinfo=UTC)
    claimed_until = datetime(2026, 3, 31, 9, 0, 30, tzinfo=UTC)
    event = OutboxEvent(
        id=uuid4(),
        aggregate_id=uuid4(),
        aggregate_type="payment",
        event_type="payment.created",
        routing_key="payments.new",
        payload={"payment_id": str(uuid4())},
        status="pending",
        attempts=0,
        available_at=now,
        created_at=now,
    )
    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        await uow.outbox.add(event)
        await uow.commit()

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        claimed = await uow.outbox.claim_batch(
            limit=10,
            now=now,
            claimed_until=claimed_until,
        )
        await uow.commit()

    assert [item.id for item in claimed] == [event.id]

    async with test_session_factory() as session:
        persisted = await session.get(OutboxModel, event.id)

    assert persisted is not None
    assert persisted.status == "publishing"
    assert persisted.attempts == 1
    assert persisted.available_at == claimed_until

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        immediate_retry = await uow.outbox.claim_batch(
            limit=10,
            now=now,
            claimed_until=datetime(2026, 3, 31, 9, 1, 0, tzinfo=UTC),
        )
        await uow.commit()

    assert immediate_retry == []

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        reclaimed = await uow.outbox.claim_batch(
            limit=10,
            now=datetime(2026, 3, 31, 9, 0, 31, tzinfo=UTC),
            claimed_until=datetime(2026, 3, 31, 9, 1, 1, tzinfo=UTC),
        )
        await uow.commit()

    assert [item.id for item in reclaimed] == [event.id]
