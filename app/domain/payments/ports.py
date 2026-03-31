from __future__ import annotations

from datetime import datetime
from types import TracebackType
from typing import Protocol
from uuid import UUID

from app.domain.payments.models import OutboxEvent, Payment
from app.domain.payments.enums import PaymentStatus


class PaymentRepository(Protocol):
    async def get_by_id(self, payment_id: UUID) -> Payment | None: ...

    async def get_by_idempotency_key(self, key: str) -> Payment | None: ...

    async def add(self, payment: Payment) -> None: ...

    async def update(self, payment: Payment) -> None: ...


class OutboxRepository(Protocol):
    async def add(self, event: OutboxEvent) -> None: ...

    async def fetch_pending_batch(self, limit: int) -> list[OutboxEvent]: ...

    async def claim_batch(
        self,
        limit: int,
        now: datetime,
        claimed_until: datetime,
    ) -> list[OutboxEvent]: ...

    async def mark_published(self, event_id: UUID, published_at: datetime) -> None: ...

    async def mark_pending(
        self,
        event_id: UUID,
        available_at: datetime,
        error_message: str,
    ) -> None: ...


class PaymentsUnitOfWork(Protocol):
    payments: PaymentRepository
    outbox: OutboxRepository

    async def __aenter__(self) -> "PaymentsUnitOfWork": ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...

    async def commit(self) -> None: ...


class OutboxPublisherPort(Protocol):
    async def publish(self, routing_key: str, payload: dict[str, object]) -> None: ...


class PaymentGatewayPort(Protocol):
    async def process(self, payment: Payment) -> PaymentStatus: ...


class WebhookSenderPort(Protocol):
    async def send_payment_result(self, payment: Payment) -> None: ...
