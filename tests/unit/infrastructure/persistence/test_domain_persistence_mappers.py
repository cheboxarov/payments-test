from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import OutboxEvent, Payment
from app.infrastructure.persistence.mappers.outbox_mapper import OutboxMapper
from app.infrastructure.persistence.mappers.payment_mapper import PaymentMapper
from app.infrastructure.persistence.models.outbox import OutboxModel
from app.infrastructure.persistence.models.payment import PaymentModel


def test_payment_mapper_round_trips_between_domain_and_model() -> None:
    payment = Payment(
        id=uuid4(),
        amount=Decimal("99.99"),
        currency=Currency.EUR,
        description="invoice-99",
        metadata={"invoice_id": "99"},
        status=PaymentStatus.FAILED,
        idempotency_key="idem-99",
        request_fingerprint="fp-99",
        webhook_url="https://example.com/payments/webhook",
        created_at=datetime(2026, 3, 30, 12, 0, tzinfo=UTC),
        updated_at=datetime(2026, 3, 30, 12, 1, tzinfo=UTC),
        gateway_attempted_at=datetime(2026, 3, 30, 12, 2, tzinfo=UTC),
        processed_at=datetime(2026, 3, 30, 12, 3, tzinfo=UTC),
        webhook_status="failed",
        webhook_attempts=3,
        webhook_delivered_at=None,
        webhook_last_error="boom",
    )

    model = PaymentMapper.to_model(payment)
    restored = PaymentMapper.to_domain(model)

    assert isinstance(model, PaymentModel)
    assert model.metadata_json == {"invoice_id": "99"}
    assert model.currency == "EUR"
    assert restored == payment


def test_payment_mapper_applies_domain_state_to_existing_model() -> None:
    payment = Payment(
        id=uuid4(),
        amount=Decimal("55.00"),
        currency=Currency.USD,
        description="invoice-55",
        metadata={"invoice_id": "55"},
        status=PaymentStatus.SUCCEEDED,
        idempotency_key="idem-55",
        request_fingerprint="fp-55",
        webhook_url="https://example.com/payments/webhook",
        created_at=datetime(2026, 3, 30, 12, 0, tzinfo=UTC),
        updated_at=datetime(2026, 3, 30, 12, 5, tzinfo=UTC),
        gateway_attempted_at=datetime(2026, 3, 30, 12, 1, tzinfo=UTC),
        processed_at=datetime(2026, 3, 30, 12, 2, tzinfo=UTC),
        webhook_status="delivered",
        webhook_attempts=2,
        webhook_delivered_at=datetime(2026, 3, 30, 12, 3, tzinfo=UTC),
        webhook_last_error=None,
    )
    model = PaymentModel(
        id=payment.id,
        amount=Decimal("1.00"),
        currency="RUB",
        description="stale",
        metadata_json={"stale": True},
        status="pending",
        idempotency_key="stale-idem",
        request_fingerprint="stale-fp",
        webhook_url="https://stale.example.com",
        gateway_attempted_at=None,
        processed_at=None,
        webhook_status=None,
        webhook_attempts=0,
        webhook_delivered_at=None,
        webhook_last_error="stale error",
        created_at=datetime(2026, 3, 30, 11, 0, tzinfo=UTC),
        updated_at=datetime(2026, 3, 30, 11, 1, tzinfo=UTC),
    )

    PaymentMapper.apply_to_model(payment, model)

    assert model.amount == Decimal("55.00")
    assert model.currency == "USD"
    assert model.description == "invoice-55"
    assert model.metadata_json == {"invoice_id": "55"}
    assert model.status == "succeeded"
    assert model.idempotency_key == "idem-55"
    assert model.request_fingerprint == "fp-55"
    assert model.webhook_status == "delivered"
    assert model.webhook_attempts == 2
    assert model.updated_at == datetime(2026, 3, 30, 12, 5, tzinfo=UTC)


def test_outbox_mapper_round_trips_between_domain_and_model() -> None:
    event = OutboxEvent(
        id=uuid4(),
        aggregate_id=uuid4(),
        aggregate_type="payment",
        event_type="payment.created",
        routing_key="payments.new",
        payload={"payment_id": "42"},
        status="pending",
        attempts=1,
        available_at=datetime(2026, 3, 30, 12, 0, tzinfo=UTC),
        created_at=datetime(2026, 3, 30, 12, 0, tzinfo=UTC),
        published_at=None,
        last_error="temporary",
    )

    model = OutboxMapper.to_model(event)
    restored = OutboxMapper.to_domain(model)

    assert isinstance(model, OutboxModel)
    assert model.payload == {"payment_id": "42"}
    assert restored == event
