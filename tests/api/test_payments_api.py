from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from app.application.payments.dtos import PaymentView
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.errors import IdempotencyConflictError, PaymentNotFoundError
from app.main import create_app
from app.presentation.api.dependencies import (
    get_create_payment_use_case,
    get_get_payment_use_case,
)


def _set_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_API_KEY", "dev-secret")
    monkeypatch.setenv(
        "APP_DATABASE_URL",
        "postgresql+asyncpg://payments:payments@localhost:5433/payments",
    )
    monkeypatch.setenv("APP_RABBIT_URL", "amqp://guest:guest@localhost:5672/")


@pytest.mark.asyncio
async def test_post_payments_returns_202_with_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)

    async def success_use_case(command) -> PaymentView:
        return PaymentView(
            payment_id=uuid4(),
            amount=Decimal("10.00"),
            currency=Currency.USD,
            description=command.description,
            metadata=command.metadata,
            status=PaymentStatus.PENDING,
            webhook_url=command.webhook_url,
            created_at=datetime(2026, 3, 30, 14, 0, tzinfo=UTC),
            processed_at=None,
        )

    app = create_app()
    app.dependency_overrides[get_create_payment_use_case] = lambda: success_use_case

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "dev-secret", "Idempotency-Key": "idem-1"},
            json={
                "amount": "10.00",
                "currency": "USD",
                "description": "order",
                "metadata": {"order_id": "1"},
                "webhook_url": "https://example.com/webhooks/payments",
            },
        )

    assert response.status_code == 202
    assert response.json()["status"] == "pending"


@pytest.mark.asyncio
async def test_post_payments_returns_409_for_idempotency_conflict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_env(monkeypatch)

    async def conflict_use_case(command):
        raise IdempotencyConflictError(command.idempotency_key)

    app = create_app()
    app.dependency_overrides[get_create_payment_use_case] = lambda: conflict_use_case

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "dev-secret", "Idempotency-Key": "idem-1"},
            json={
                "amount": "10.00",
                "currency": "USD",
                "description": "order",
                "metadata": {"order_id": "1"},
                "webhook_url": "https://example.com/webhooks/payments",
            },
        )

    assert response.status_code == 409


@pytest.mark.asyncio
async def test_get_payment_returns_404_for_unknown_payment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_env(monkeypatch)

    async def missing_use_case(query):
        raise PaymentNotFoundError(query.payment_id)

    app = create_app()
    app.dependency_overrides[get_get_payment_use_case] = lambda: missing_use_case

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(
            f"/api/v1/payments/{uuid4()}",
            headers={"X-API-Key": "dev-secret"},
        )

    assert response.status_code == 404
