from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from app.domain.payments.enums import Currency, PaymentStatus


@dataclass
class Payment:
    id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    request_fingerprint: str
    webhook_url: str
    created_at: datetime
    updated_at: datetime
    gateway_attempted_at: datetime | None = None
    processed_at: datetime | None = None
    webhook_status: str | None = None
    webhook_attempts: int = 0
    webhook_delivered_at: datetime | None = None
    webhook_last_error: str | None = None

    @classmethod
    def create_pending(
        cls,
        payment_id: UUID,
        amount: Decimal,
        currency: Currency,
        description: str,
        metadata: dict[str, Any],
        idempotency_key: str,
        request_fingerprint: str,
        webhook_url: str,
        created_at: datetime,
    ) -> "Payment":
        return cls(
            id=payment_id,
            amount=amount,
            currency=currency,
            description=description,
            metadata=metadata,
            status=PaymentStatus.PENDING,
            idempotency_key=idempotency_key,
            request_fingerprint=request_fingerprint,
            webhook_url=webhook_url,
            created_at=created_at,
            updated_at=created_at,
        )


@dataclass
class OutboxEvent:
    id: UUID
    aggregate_id: UUID
    aggregate_type: str
    event_type: str
    routing_key: str
    payload: dict[str, Any]
    status: str
    attempts: int
    available_at: datetime
    created_at: datetime
    published_at: datetime | None = None
    last_error: str | None = None
