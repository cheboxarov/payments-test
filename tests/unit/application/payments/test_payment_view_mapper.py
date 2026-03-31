from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from app.application.payments.dtos import PaymentView
from app.application.payments.mappers.payment_view_mapper import PaymentViewMapper
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import Payment


def test_payment_view_mapper_builds_snapshot_from_domain_payment() -> None:
    payment = Payment(
        id=uuid4(),
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "42"},
        status=PaymentStatus.SUCCEEDED,
        idempotency_key="idem-42",
        request_fingerprint="fp-42",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 10, 0, tzinfo=UTC),
        updated_at=datetime(2026, 3, 30, 10, 1, tzinfo=UTC),
        processed_at=datetime(2026, 3, 30, 10, 2, tzinfo=UTC),
    )

    result = PaymentViewMapper.to_dto(payment)

    assert result == PaymentView(
        payment_id=payment.id,
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "42"},
        status=PaymentStatus.SUCCEEDED,
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 10, 0, tzinfo=UTC),
        processed_at=datetime(2026, 3, 30, 10, 2, tzinfo=UTC),
    )
