from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class GetPaymentQuery:
    payment_id: UUID
