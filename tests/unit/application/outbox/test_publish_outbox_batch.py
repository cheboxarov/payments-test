from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from app.application.outbox.use_cases.publish_outbox_batch import PublishOutboxBatchUseCase
from app.domain.payments.models import OutboxEvent


@dataclass
class FakeOutboxStore:
    events: dict[UUID, OutboxEvent]
    commit_count: int = 0
    publish_commit_counts: list[int] = None  # type: ignore[assignment]
    published_marks: list[tuple[UUID, datetime]] = None  # type: ignore[assignment]
    pending_marks: list[tuple[UUID, datetime, str]] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        self.publish_commit_counts = []
        self.published_marks = []
        self.pending_marks = []


class FakeOutbox:
    def __init__(self, store: FakeOutboxStore) -> None:
        self._store = store

    async def claim_batch(
        self,
        limit: int,
        now: datetime,
        claimed_until: datetime,
    ) -> list[OutboxEvent]:
        claimable = [
            event
            for event in self._store.events.values()
            if event.status in {"pending", "publishing"} and event.available_at <= now
        ][:limit]
        for event in claimable:
            event.status = "publishing"
            event.attempts += 1
            event.available_at = claimed_until
        return claimable

    async def mark_published(self, event_id: UUID, published_at: datetime) -> None:
        event = self._store.events[event_id]
        event.status = "published"
        event.published_at = published_at
        event.last_error = None
        self._store.published_marks.append((event_id, published_at))

    async def mark_pending(
        self,
        event_id: UUID,
        available_at: datetime,
        error_message: str,
    ) -> None:
        event = self._store.events[event_id]
        event.status = "pending"
        event.available_at = available_at
        event.last_error = error_message
        self._store.pending_marks.append((event_id, available_at, error_message))


@dataclass
class FakePublisher:
    store: FakeOutboxStore
    fail_for_event_id: UUID | None = None
    published: list[tuple[str, dict[str, object]]] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        self.published = []

    async def publish(self, routing_key: str, payload: dict[str, object]) -> None:
        self.store.publish_commit_counts.append(self.store.commit_count)
        if self.fail_for_event_id is not None and payload.get("payment_id") == str(self.fail_for_event_id):
            raise RuntimeError("rabbit unavailable")
        self.published.append((routing_key, payload))


class FakeUoW:
    def __init__(self, store: FakeOutboxStore) -> None:
        self.outbox = FakeOutbox(store)
        self._store = store

    async def __aenter__(self) -> "FakeUoW":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    async def commit(self) -> None:
        self._store.commit_count += 1


def make_event(*, payment_id: UUID, available_at: datetime) -> OutboxEvent:
    return OutboxEvent(
        id=uuid4(),
        aggregate_id=payment_id,
        aggregate_type="payment",
        event_type="payment.created",
        routing_key="payments.new",
        payload={"payment_id": str(payment_id)},
        status="pending",
        attempts=0,
        available_at=available_at,
        created_at=available_at,
    )


@pytest.mark.asyncio
async def test_publish_outbox_batch_commits_claim_before_first_publish_and_marks_success() -> None:
    now = datetime(2026, 3, 31, 12, 0, tzinfo=UTC)
    payment_id = uuid4()
    event = make_event(payment_id=payment_id, available_at=now)
    store = FakeOutboxStore(events={event.id: event})
    publisher = FakePublisher(store=store)
    use_case = PublishOutboxBatchUseCase(
        uow_factory=lambda: FakeUoW(store),
        publisher=publisher,
        batch_size=100,
        now=lambda: now,
        lease_duration=timedelta(seconds=30),
    )

    published_count = await use_case()

    assert published_count == 1
    assert publisher.published == [("payments.new", {"payment_id": str(payment_id)})]
    assert store.publish_commit_counts == [1]
    assert store.commit_count == 2
    assert store.events[event.id].status == "published"
    assert store.events[event.id].attempts == 1


@pytest.mark.asyncio
async def test_publish_outbox_batch_returns_failed_publish_back_to_pending() -> None:
    now = datetime(2026, 3, 31, 12, 5, tzinfo=UTC)
    payment_id = uuid4()
    event = make_event(payment_id=payment_id, available_at=now)
    store = FakeOutboxStore(events={event.id: event})
    publisher = FakePublisher(store=store, fail_for_event_id=payment_id)
    use_case = PublishOutboxBatchUseCase(
        uow_factory=lambda: FakeUoW(store),
        publisher=publisher,
        batch_size=100,
        now=lambda: now,
        lease_duration=timedelta(seconds=30),
    )

    published_count = await use_case()

    assert published_count == 0
    assert store.publish_commit_counts == [1]
    assert store.commit_count == 2
    assert store.events[event.id].status == "pending"
    assert store.events[event.id].attempts == 1
    assert store.events[event.id].last_error == "rabbit unavailable"
    assert store.pending_marks == [(event.id, now, "rabbit unavailable")]
