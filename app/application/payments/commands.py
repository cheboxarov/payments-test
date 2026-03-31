from dataclasses import dataclass
from decimal import Decimal

from app.domain.payments.enums import Currency


@dataclass(frozen=True)
class CreatePaymentCommand:
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, object]
    webhook_url: str
    idempotency_key: str
