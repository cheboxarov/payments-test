import os
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import OutboxEvent, Payment
from app.infrastructure.persistence.db import create_engine, create_session_factory
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork


@pytest.fixture
def test_database_url() -> str:
    return os.environ.get(
        "APP_DATABASE_URL",
        "postgresql+asyncpg://payments:payments@localhost:5433/payments",
    )


@pytest.fixture
def rabbit_url() -> str:
    return os.environ.get("APP_RABBIT_URL", "amqp://guest:guest@localhost:5672/")


@pytest.fixture
def test_engine(test_database_url: str):
    return create_engine(test_database_url)


@pytest.fixture
def test_session_factory(test_engine) -> async_sessionmaker:
    return create_session_factory(test_engine)


@pytest_asyncio.fixture(autouse=True)
async def clean_database(test_engine) -> None:
    async with test_engine.begin() as connection:
        await connection.execute(text("TRUNCATE TABLE outbox, payments RESTART IDENTITY CASCADE"))
    yield


@pytest_asyncio.fixture
async def rabbit_connection(rabbit_url: str):
    connection = await aio_pika.connect_robust(rabbit_url)
    try:
        yield connection
    finally:
        await connection.close()


@dataclass
class RabbitTestProbe:
    connection: aio_pika.abc.AbstractRobustConnection

    async def purge(self) -> None:
        channel = await self.connection.channel()
        exchange = await channel.declare_exchange(
            "payments",
            aio_pika.ExchangeType.DIRECT,
            durable=True,
        )
        for queue_name, routing_key in (
            ("payments.new", "payments.new"),
            ("payments.new.retry.1", "payments.new.retry.1"),
            ("payments.new.retry.2", "payments.new.retry.2"),
            ("payments.new.retry.3", "payments.new.retry.3"),
            ("payments.new.dlq", "payments.new.dlq"),
        ):
            queue = await channel.declare_queue(queue_name, durable=True)
            await queue.bind(exchange, routing_key=routing_key)
            await queue.purge()
        await channel.close()

    async def get(self, queue_name: str) -> dict[str, object]:
        channel = await self.connection.channel()
        queue = await channel.declare_queue(queue_name, durable=True)
        message = await queue.get(timeout=5)
        payload = json.loads(message.body.decode())
        await message.ack()
        await channel.close()
        return payload


@pytest_asyncio.fixture
async def rabbit_test_probe(rabbit_connection) -> RabbitTestProbe:
    probe = RabbitTestProbe(rabbit_connection)
    await probe.purge()
    return probe


@pytest_asyncio.fixture
async def seeded_outbox_event(test_session_factory):
    now = datetime(2026, 3, 30, 18, 0, tzinfo=UTC)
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
    return event


@pytest_asyncio.fixture
async def finalized_payment_factory(test_session_factory):
    async def factory() -> str:
        now = datetime(2026, 3, 30, 19, 0, tzinfo=UTC)
        payment = Payment.create_pending(
            payment_id=uuid4(),
            amount=Decimal("44.00"),
            currency=Currency.USD,
            description="finalized-payment",
            metadata={},
            idempotency_key=f"idem-{uuid4()}",
            request_fingerprint=f"fingerprint-{uuid4()}",
            webhook_url="https://example.com/webhooks/payments",
            created_at=now,
        )
        payment.status = PaymentStatus.SUCCEEDED
        payment.processed_at = now
        payment.updated_at = now
        async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
            await uow.payments.add(payment)
            await uow.commit()
        return str(payment.id)

    return factory
