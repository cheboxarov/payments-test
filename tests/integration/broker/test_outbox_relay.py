import json
from uuid import uuid4

import aio_pika
import pytest

from app.bootstrap.relay import build_relay_container
from app.infrastructure.persistence.models.outbox import OutboxModel


@pytest.mark.asyncio
async def test_relay_publishes_pending_outbox_event(
    monkeypatch: pytest.MonkeyPatch,
    rabbit_test_probe,
    seeded_outbox_event,
    test_session_factory,
) -> None:
    monkeypatch.setenv(
        "APP_DATABASE_URL",
        "postgresql+asyncpg://payments:payments@localhost:5433/payments",
    )
    monkeypatch.setenv("APP_RABBIT_URL", "amqp://guest:guest@localhost:5672/")
    monkeypatch.setenv("APP_API_KEY", "dev-secret")

    channel = await rabbit_test_probe.connection.channel()
    exchange = await channel.declare_exchange(
        "payments",
        aio_pika.ExchangeType.DIRECT,
        durable=True,
    )
    probe_queue = await channel.declare_queue(
        f"relay-probe-{uuid4()}",
        durable=False,
        auto_delete=True,
    )
    await probe_queue.bind(exchange, routing_key="payments.new")

    container = build_relay_container()
    try:
        async with container:
            await container.runner.run_once()

        message = await probe_queue.get(timeout=5)
        payload = json.loads(message.body.decode())
        await message.ack()

        async with test_session_factory() as session:
            persisted = await session.get(OutboxModel, seeded_outbox_event.id)
    finally:
        await channel.close()

    assert payload["payment_id"] == seeded_outbox_event.payload["payment_id"]
    assert persisted is not None
    assert persisted.status == "published"
    assert persisted.attempts == 1
    assert persisted.published_at is not None
