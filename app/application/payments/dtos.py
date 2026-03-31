from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.domain.payments.enums import Currency, PaymentStatus


@dataclass(frozen=True)
class PaymentView:
    payment_id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    status: PaymentStatus
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None
