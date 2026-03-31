# Async Payments Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Построить асинхронный микросервис обработки платежей на FastAPI + PostgreSQL + RabbitMQ с идемпотентным `POST /api/v1/payments`, `GET /api/v1/payments/{payment_id}`, transactional outbox, relay, consumer, webhook retry и DLQ.

**Architecture:** Greenfield-проект строится в Clean Architecture с четырьмя слоями: `presentation`, `application`, `domain`, `infrastructure`. Конкретные зависимости создаются только в трёх composition roots: `api`, `relay`, `consumer`; бизнес-логика живёт в явных use cases, а `outbox`, broker, webhook и persistence разделены по ответственности.

**Tech Stack:** Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2.0 async, asyncpg, Alembic, FastStream RabbitMQ, httpx, pytest, pytest-asyncio, Ruff, MyPy, Docker, Docker Compose

---

## Scope Check

Spec покрывает один связанный subsystem: HTTP API + async processing + outbox + webhook delivery. Декомпозировать на отдельные планы не нужно, но внутри реализации обязательны checkpoint’ы:

- после `domain/application` слоя;
- после persistence + migration;
- после relay + consumer wiring;
- перед финальным heavy smoke.

## Verification Strategy

Перед реализацией зафиксировать cheapest sufficient verification для каждого блока:

- `cheap`: unit tests, layer-boundary tests, route tests с override-зависимостями, lint, typecheck;
- `medium`: таргетные интеграции с PostgreSQL и RabbitMQ;
- `heavy`: Docker Compose smoke на полном стеке.

Правило выполнения:

- `cheap` гонять в red/green сразу;
- `medium` гонять после завершения логического блока persistence / relay / consumer;
- `heavy` гонять только на финальном checkpoint перед заявлением “готово”.

## Planned File Structure

### Root and tooling

- Create: `pyproject.toml` — зависимости, dev extras, Ruff, MyPy, pytest config.
- Create: `.env.example` — переменные окружения для локального запуска.
- Create: `.dockerignore` — убрать мусор из build context.
- Create: `docker-compose.yml` — `postgres`, `rabbitmq`, затем `api`, `relay`, `consumer`, опционально `webhook-mock`.
- Create: `Dockerfile` — единый image для `api`, `relay`, `consumer`.
- Create: `README.md` — запуск, миграции, curl-примеры, smoke flow.

### Domain

- Create: `app/domain/payments/enums.py`
- Create: `app/domain/payments/errors.py`
- Create: `app/domain/payments/models.py`
- Create: `app/domain/payments/ports.py`
- Create: `app/domain/common/clock.py`
- Create: `app/domain/common/ids.py`

### Application

- Create: `app/application/payments/commands.py`
- Create: `app/application/payments/queries.py`
- Create: `app/application/payments/dtos.py`
- Create: `app/application/payments/use_cases/create_payment.py`
- Create: `app/application/payments/use_cases/get_payment.py`
- Create: `app/application/outbox/use_cases/publish_outbox_batch.py`
- Create: `app/application/processing/use_cases/process_payment_message.py`
- Create: `app/application/processing/use_cases/deliver_webhook.py`

### Infrastructure

- Create: `app/infrastructure/config/settings.py`
- Create: `app/infrastructure/persistence/db.py`
- Create: `app/infrastructure/persistence/models/payment.py`
- Create: `app/infrastructure/persistence/models/outbox.py`
- Create: `app/infrastructure/persistence/repositories/payment_repository.py`
- Create: `app/infrastructure/persistence/repositories/outbox_repository.py`
- Create: `app/infrastructure/persistence/unit_of_work.py`
- Create: `app/infrastructure/time/system_clock.py`
- Create: `app/infrastructure/ids/uuid_generator.py`
- Create: `app/infrastructure/broker/topology.py`
- Create: `app/infrastructure/broker/publisher.py`
- Create: `app/infrastructure/broker/relay.py`
- Create: `app/infrastructure/broker/consumer.py`
- Create: `app/infrastructure/gateways/emulated_payment_gateway.py`
- Create: `app/infrastructure/http/webhook_client.py`

### Presentation and bootstrap

- Create: `app/presentation/api/auth.py`
- Create: `app/presentation/api/dependencies.py`
- Create: `app/presentation/api/error_mapping.py`
- Create: `app/presentation/api/routes/payments.py`
- Create: `app/presentation/api/schemas/payments.py`
- Create: `app/bootstrap/api.py`
- Create: `app/bootstrap/relay.py`
- Create: `app/bootstrap/consumer.py`
- Create: `app/main.py`
- Create: `app/relay_main.py`
- Create: `app/consumer_main.py`

### Alembic

- Create: `alembic.ini`
- Create: `alembic/env.py`
- Create: `alembic/script.py.mako`
- Create: `alembic/versions/20260330_0001_init_payments.py`

### Tests

- Create: `tests/unit/architecture/test_layer_boundaries.py`
- Create: `tests/unit/application/payments/test_create_payment.py`
- Create: `tests/unit/application/payments/test_get_payment.py`
- Create: `tests/unit/application/outbox/test_publish_outbox_batch.py`
- Create: `tests/unit/application/processing/test_process_payment_message.py`
- Create: `tests/unit/application/processing/test_deliver_webhook.py`
- Create: `tests/integration/conftest.py`
- Create: `tests/integration/persistence/test_payment_outbox_atomicity.py`
- Create: `tests/integration/broker/test_outbox_relay.py`
- Create: `tests/integration/broker/test_webhook_retry_and_dlq.py`
- Create: `tests/api/test_payments_api.py`
- Create: `tools/mock_webhook_server.py`
- Create: `tools/smoke_payment_flow.py`

## Task 1: Bootstrap Tooling and Architecture Guardrails

**Files:**
- Create: `pyproject.toml`
- Create: `.env.example`
- Create: `docker-compose.yml`
- Create: `app/__init__.py`
- Create: `app/domain/__init__.py`
- Create: `app/application/__init__.py`
- Create: `app/infrastructure/__init__.py`
- Create: `app/presentation/__init__.py`
- Create: `tests/unit/architecture/test_layer_boundaries.py`

- [ ] **Step 1: Write bootstrap config**

```toml
# pyproject.toml
[build-system]
requires = ["setuptools>=69", "wheel"]
build-backend = "setuptools.build_meta"

[project]
name = "async-payments-service"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
  "fastapi>=0.115,<1.0",
  "pydantic>=2.8,<3.0",
  "pydantic-settings>=2.4,<3.0",
  "sqlalchemy>=2.0.32,<3.0",
  "asyncpg>=0.29,<1.0",
  "alembic>=1.13,<2.0",
  "faststream[rabbit]>=0.5.18,<1.0",
  "httpx>=0.27,<1.0",
  "uvicorn>=0.30,<1.0",
]

[project.optional-dependencies]
dev = [
  "pytest>=8.3,<9.0",
  "pytest-asyncio>=0.24,<1.0",
  "ruff>=0.6,<1.0",
  "mypy>=1.11,<2.0",
]

[tool.setuptools.packages.find]
include = ["app*"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]

[tool.ruff]
line-length = 100
target-version = "py312"

[tool.mypy]
python_version = "3.12"
packages = ["app"]
strict = true
```

```env
# .env.example
APP_API_KEY=dev-secret
APP_DATABASE_URL=postgresql+asyncpg://payments:payments@localhost:5432/payments
APP_RABBIT_URL=amqp://guest:guest@localhost:5672/
APP_OUTBOX_BATCH_SIZE=100
APP_RELAY_POLL_INTERVAL_SECONDS=1
APP_WEBHOOK_TIMEOUT_SECONDS=5
```

```yaml
# docker-compose.yml
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: payments
      POSTGRES_USER: payments
      POSTGRES_PASSWORD: payments
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U payments -d payments"]
      interval: 5s
      timeout: 3s
      retries: 10

  rabbitmq:
    image: rabbitmq:3.13-management-alpine
    ports:
      - "5672:5672"
      - "15672:15672"
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "ping"]
      interval: 5s
      timeout: 5s
      retries: 10
```

- [ ] **Step 2: Write the failing boundary test**

```python
# tests/unit/architecture/test_layer_boundaries.py
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
TARGET_DIRS = [
    ROOT / "app" / "domain",
    ROOT / "app" / "application",
]
BANNED_PREFIXES = ("fastapi", "sqlalchemy", "faststream", "httpx")


def _imports_for(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def test_domain_and_application_layers_do_not_import_frameworks() -> None:
    violations: dict[str, list[str]] = {}

    for target_dir in TARGET_DIRS:
        for path in sorted(target_dir.rglob("*.py")):
            banned = sorted(
                imported
                for imported in _imports_for(path)
                if imported.startswith(BANNED_PREFIXES)
            )
            if banned:
                violations[str(path.relative_to(ROOT))] = banned

    assert violations == {}
```

- [ ] **Step 3: Run the boundary test to confirm the environment is wired**

Run:

```bash
python -m venv .venv
./.venv/bin/pip install -U pip
./.venv/bin/pip install -e ".[dev]"
./.venv/bin/python -m pytest tests/unit/architecture/test_layer_boundaries.py -q
```

Expected: `PASS`

- [ ] **Step 4: Commit the bootstrap**

```bash
git add pyproject.toml .env.example docker-compose.yml app tests/unit/architecture/test_layer_boundaries.py
git commit -m "chore: bootstrap async payments project"
```

## Task 2: Build Domain Model and Core Create/Get Use Cases

**Files:**
- Create: `app/domain/payments/enums.py`
- Create: `app/domain/payments/errors.py`
- Create: `app/domain/payments/models.py`
- Create: `app/domain/payments/ports.py`
- Create: `app/domain/common/clock.py`
- Create: `app/domain/common/ids.py`
- Create: `app/application/payments/commands.py`
- Create: `app/application/payments/queries.py`
- Create: `app/application/payments/dtos.py`
- Create: `app/application/payments/use_cases/create_payment.py`
- Create: `app/application/payments/use_cases/get_payment.py`
- Create: `tests/unit/application/payments/test_create_payment.py`
- Create: `tests/unit/application/payments/test_get_payment.py`

- [ ] **Step 1: Write the failing create/get tests**

```python
# tests/unit/application/payments/test_create_payment.py
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from app.application.payments.commands import CreatePaymentCommand
from app.application.payments.use_cases.create_payment import CreatePaymentUseCase
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.errors import IdempotencyConflictError
from app.domain.payments.models import OutboxEvent, Payment


@dataclass
class FakeClock:
    now_value: datetime

    def now(self) -> datetime:
        return self.now_value


@dataclass
class FakeIds:
    values: list[UUID]

    def next(self) -> UUID:
        return self.values.pop(0)


@dataclass
class FakePayments:
    by_idempotency_key: dict[str, Payment] = field(default_factory=dict)
    added: list[Payment] = field(default_factory=list)

    async def get_by_idempotency_key(self, key: str) -> Payment | None:
        return self.by_idempotency_key.get(key)

    async def add(self, payment: Payment) -> None:
        self.by_idempotency_key[payment.idempotency_key] = payment
        self.added.append(payment)


@dataclass
class FakeOutbox:
    added: list[OutboxEvent] = field(default_factory=list)

    async def add(self, event: OutboxEvent) -> None:
        self.added.append(event)


class FakeUoW:
    def __init__(self, payments: FakePayments, outbox: FakeOutbox) -> None:
        self.payments = payments
        self.outbox = outbox
        self.committed = False

    async def __aenter__(self) -> "FakeUoW":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True


def _command() -> CreatePaymentCommand:
    return CreatePaymentCommand(
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "42"},
        webhook_url="https://example.com/webhooks/payments",
        idempotency_key="idem-42",
    )


@pytest.mark.asyncio
async def test_create_payment_persists_payment_and_outbox() -> None:
    payments = FakePayments()
    outbox = FakeOutbox()
    use_case = CreatePaymentUseCase(
        uow_factory=lambda: FakeUoW(payments, outbox),
        clock=FakeClock(datetime(2026, 3, 30, 10, 0, tzinfo=UTC)),
        ids=FakeIds([uuid4(), uuid4()]),
    )

    result = await use_case(_command())

    assert result.status is PaymentStatus.PENDING
    assert payments.added[0].id == result.payment_id
    assert outbox.added[0].routing_key == "payments.new"


@pytest.mark.asyncio
async def test_create_payment_returns_existing_payment_for_matching_replay() -> None:
    existing = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "42"},
        idempotency_key="idem-42",
        request_fingerprint="same",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 10, 0, tzinfo=UTC),
    )
    payments = FakePayments(by_idempotency_key={"idem-42": existing})
    use_case = CreatePaymentUseCase(
        uow_factory=lambda: FakeUoW(payments, FakeOutbox()),
        clock=FakeClock(datetime(2026, 3, 30, 10, 1, tzinfo=UTC)),
        ids=FakeIds([uuid4(), uuid4()]),
    )

    result = await use_case(_command())

    assert result.payment_id == existing.id


@pytest.mark.asyncio
async def test_create_payment_raises_conflict_for_same_key_different_payload() -> None:
    existing = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("125.50"),
        currency=Currency.USD,
        description="order-42",
        metadata={"order_id": "41"},
        idempotency_key="idem-42",
        request_fingerprint="other",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 10, 0, tzinfo=UTC),
    )
    payments = FakePayments(by_idempotency_key={"idem-42": existing})
    use_case = CreatePaymentUseCase(
        uow_factory=lambda: FakeUoW(payments, FakeOutbox()),
        clock=FakeClock(datetime(2026, 3, 30, 10, 1, tzinfo=UTC)),
        ids=FakeIds([uuid4(), uuid4()]),
    )

    with pytest.raises(IdempotencyConflictError):
        await use_case(_command())
```

```python
# tests/unit/application/payments/test_get_payment.py
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.application.payments.queries import GetPaymentQuery
from app.application.payments.use_cases.get_payment import GetPaymentUseCase
from app.domain.payments.enums import Currency
from app.domain.payments.errors import PaymentNotFoundError
from app.domain.payments.models import Payment


@dataclass
class FakePayments:
    stored: Payment | None

    async def get_by_id(self, payment_id):
        if self.stored and self.stored.id == payment_id:
            return self.stored
        return None


class FakeUoW:
    def __init__(self, payment: Payment | None) -> None:
        self.payments = FakePayments(payment)

    async def __aenter__(self) -> "FakeUoW":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


@pytest.mark.asyncio
async def test_get_payment_returns_snapshot() -> None:
    payment = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("10.00"),
        currency=Currency.RUB,
        description="order",
        metadata={"a": 1},
        idempotency_key="idem",
        request_fingerprint="fingerprint",
        webhook_url="https://example.com/webhook",
        created_at=datetime(2026, 3, 30, 9, 0, tzinfo=UTC),
    )
    use_case = GetPaymentUseCase(lambda: FakeUoW(payment))

    result = await use_case(GetPaymentQuery(payment_id=payment.id))

    assert result.payment_id == payment.id
    assert result.amount == Decimal("10.00")


@pytest.mark.asyncio
async def test_get_payment_raises_not_found() -> None:
    use_case = GetPaymentUseCase(lambda: FakeUoW(None))

    with pytest.raises(PaymentNotFoundError):
        await use_case(GetPaymentQuery(payment_id=uuid4()))
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run:

```bash
./.venv/bin/python -m pytest \
  tests/unit/application/payments/test_create_payment.py \
  tests/unit/application/payments/test_get_payment.py \
  -q
```

Expected: `FAIL` with `ModuleNotFoundError` for `app.domain.payments` / `app.application.payments`.

- [ ] **Step 3: Write the minimal domain and use-case implementation**

```python
# app/domain/payments/enums.py
from enum import StrEnum


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
```

```python
# app/domain/payments/errors.py
class PaymentNotFoundError(Exception):
    pass


class IdempotencyConflictError(Exception):
    pass
```

```python
# app/domain/common/clock.py
from datetime import datetime
from typing import Protocol


class ClockPort(Protocol):
    def now(self) -> datetime: ...
```

```python
# app/domain/common/ids.py
from typing import Protocol
from uuid import UUID


class IdGeneratorPort(Protocol):
    def next(self) -> UUID: ...
```

```python
# app/domain/payments/models.py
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
```

```python
# app/domain/payments/ports.py
from __future__ import annotations

from typing import Protocol
from uuid import UUID

from app.domain.payments.models import OutboxEvent, Payment


class PaymentRepository(Protocol):
    async def get_by_id(self, payment_id: UUID) -> Payment | None: ...
    async def get_by_idempotency_key(self, key: str) -> Payment | None: ...
    async def add(self, payment: Payment) -> None: ...
    async def update(self, payment: Payment) -> None: ...


class OutboxRepository(Protocol):
    async def add(self, event: OutboxEvent) -> None: ...
    async def fetch_pending_batch(self, limit: int): ...
    async def mark_published(self, event_id: UUID, published_at): ...


class PaymentsUnitOfWork(Protocol):
    payments: PaymentRepository
    outbox: OutboxRepository

    async def __aenter__(self) -> "PaymentsUnitOfWork": ...
    async def __aexit__(self, exc_type, exc, tb) -> None: ...
    async def commit(self) -> None: ...


class OutboxPublisherPort(Protocol):
    async def publish(self, routing_key: str, payload: dict) -> None: ...
```

```python
# app/application/payments/commands.py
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
```

```python
# app/application/payments/queries.py
from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class GetPaymentQuery:
    payment_id: UUID
```

```python
# app/application/payments/dtos.py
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
```

```python
# app/application/payments/use_cases/create_payment.py
import hashlib
import json

from app.application.payments.commands import CreatePaymentCommand
from app.application.payments.dtos import PaymentView
from app.domain.common.clock import ClockPort
from app.domain.common.ids import IdGeneratorPort
from app.domain.payments.errors import IdempotencyConflictError
from app.domain.payments.models import OutboxEvent, Payment
from app.domain.payments.ports import PaymentsUnitOfWork


def _fingerprint(command: CreatePaymentCommand) -> str:
    payload = {
        "amount": str(command.amount),
        "currency": command.currency.value,
        "description": command.description,
        "metadata": command.metadata,
        "webhook_url": command.webhook_url,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


class CreatePaymentUseCase:
    def __init__(self, uow_factory, clock: ClockPort, ids: IdGeneratorPort) -> None:
        self._uow_factory = uow_factory
        self._clock = clock
        self._ids = ids

    async def __call__(self, command: CreatePaymentCommand) -> PaymentView:
        fingerprint = _fingerprint(command)
        async with self._uow_factory() as uow:
            existing = await uow.payments.get_by_idempotency_key(command.idempotency_key)
            if existing is not None:
                if existing.request_fingerprint != fingerprint:
                    raise IdempotencyConflictError(command.idempotency_key)
                return PaymentView(
                    payment_id=existing.id,
                    amount=existing.amount,
                    currency=existing.currency,
                    description=existing.description,
                    metadata=existing.metadata,
                    status=existing.status,
                    webhook_url=existing.webhook_url,
                    created_at=existing.created_at,
                    processed_at=existing.processed_at,
                )

            now = self._clock.now()
            payment = Payment.create_pending(
                payment_id=self._ids.next(),
                amount=command.amount,
                currency=command.currency,
                description=command.description,
                metadata=dict(command.metadata),
                idempotency_key=command.idempotency_key,
                request_fingerprint=fingerprint,
                webhook_url=command.webhook_url,
                created_at=now,
            )
            event = OutboxEvent(
                id=self._ids.next(),
                aggregate_id=payment.id,
                aggregate_type="payment",
                event_type="payment.created",
                routing_key="payments.new",
                payload={"payment_id": str(payment.id)},
                status="pending",
                attempts=0,
                available_at=now,
                created_at=now,
            )
            await uow.payments.add(payment)
            await uow.outbox.add(event)
            await uow.commit()
            return PaymentView(
                payment_id=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                status=payment.status,
                webhook_url=payment.webhook_url,
                created_at=payment.created_at,
                processed_at=payment.processed_at,
            )
```

```python
# app/application/payments/use_cases/get_payment.py
from app.application.payments.dtos import PaymentView
from app.application.payments.queries import GetPaymentQuery
from app.domain.payments.errors import PaymentNotFoundError


class GetPaymentUseCase:
    def __init__(self, uow_factory) -> None:
        self._uow_factory = uow_factory

    async def __call__(self, query: GetPaymentQuery) -> PaymentView:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get_by_id(query.payment_id)
            if payment is None:
                raise PaymentNotFoundError(query.payment_id)
            return PaymentView(
                payment_id=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.metadata,
                status=payment.status,
                webhook_url=payment.webhook_url,
                created_at=payment.created_at,
                processed_at=payment.processed_at,
            )
```

- [ ] **Step 4: Run the cheap tests and a fast quality checkpoint**

Run:

```bash
./.venv/bin/python -m pytest \
  tests/unit/architecture/test_layer_boundaries.py \
  tests/unit/application/payments/test_create_payment.py \
  tests/unit/application/payments/test_get_payment.py \
  -q
./.venv/bin/python -m ruff check app tests
./.venv/bin/python -m mypy app
```

Expected: all commands pass.

- [ ] **Step 5: Commit**

```bash
git add app tests
git commit -m "feat: add payment create and get use cases"
```

## Task 3: Add Async Persistence, Unit of Work, and Initial Migration

**Files:**
- Create: `app/infrastructure/config/settings.py`
- Create: `app/infrastructure/persistence/db.py`
- Create: `app/infrastructure/persistence/models/payment.py`
- Create: `app/infrastructure/persistence/models/outbox.py`
- Create: `app/infrastructure/persistence/repositories/payment_repository.py`
- Create: `app/infrastructure/persistence/repositories/outbox_repository.py`
- Create: `app/infrastructure/persistence/unit_of_work.py`
- Create: `app/infrastructure/time/system_clock.py`
- Create: `app/infrastructure/ids/uuid_generator.py`
- Create: `alembic.ini`
- Create: `alembic/env.py`
- Create: `alembic/script.py.mako`
- Create: `alembic/versions/20260330_0001_init_payments.py`
- Create: `tests/integration/conftest.py`
- Create: `tests/integration/persistence/test_payment_outbox_atomicity.py`

- [ ] **Step 1: Write the failing PostgreSQL integration tests**

```python
# tests/integration/persistence/test_payment_outbox_atomicity.py
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.domain.payments.enums import Currency
from app.domain.payments.models import OutboxEvent, Payment
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork


@pytest.mark.asyncio
async def test_commit_persists_payment_and_outbox_in_one_transaction(test_session_factory) -> None:
    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        now = datetime(2026, 3, 30, 12, 0, tzinfo=UTC)
        payment = Payment.create_pending(
            payment_id=uuid4(),
            amount=Decimal("99.99"),
            currency=Currency.EUR,
            description="integration-order",
            metadata={"order_id": "99"},
            idempotency_key="idem-99",
            request_fingerprint="fingerprint-99",
            webhook_url="https://example.com/webhooks/payments",
            created_at=now,
        )
        event = OutboxEvent(
            id=uuid4(),
            aggregate_id=payment.id,
            aggregate_type="payment",
            event_type="payment.created",
            routing_key="payments.new",
            payload={"payment_id": str(payment.id)},
            status="pending",
            attempts=0,
            available_at=now,
            created_at=now,
        )
        await uow.payments.add(payment)
        await uow.outbox.add(event)
        await uow.commit()

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        persisted = await uow.payments.get_by_id(payment.id)
        pending = await uow.outbox.fetch_pending_batch(limit=10)

    assert persisted is not None
    assert [item.id for item in pending] == [event.id]


@pytest.mark.asyncio
async def test_uncommitted_changes_are_not_visible(test_session_factory) -> None:
    payment_id = uuid4()
    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        now = datetime(2026, 3, 30, 12, 5, tzinfo=UTC)
        payment = Payment.create_pending(
            payment_id=payment_id,
            amount=Decimal("15.00"),
            currency=Currency.RUB,
            description="rollback-order",
            metadata={},
            idempotency_key="idem-rollback",
            request_fingerprint="rollback",
            webhook_url="https://example.com/webhooks/payments",
            created_at=now,
        )
        await uow.payments.add(payment)

    async with SqlAlchemyUnitOfWork(test_session_factory) as uow:
        persisted = await uow.payments.get_by_id(payment_id)

    assert persisted is None
```

- [ ] **Step 2: Run the integration tests and confirm they fail**

Run:

```bash
docker compose up -d postgres
./.venv/bin/python -m pytest tests/integration/persistence/test_payment_outbox_atomicity.py -q
```

Expected: `FAIL` with import errors for persistence modules or missing tables.

- [ ] **Step 3: Implement async DB layer and migration**

```python
# tests/integration/conftest.py
import os

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.infrastructure.persistence.db import create_engine, create_session_factory


@pytest.fixture
def test_database_url() -> str:
    return os.environ.get(
        "APP_DATABASE_URL",
        "postgresql+asyncpg://payments:payments@localhost:5432/payments",
    )


@pytest.fixture
def test_engine(test_database_url):
    return create_engine(test_database_url)


@pytest.fixture
def test_session_factory(test_engine) -> async_sessionmaker:
    return create_session_factory(test_engine)
```

```python
# app/infrastructure/config/settings.py
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="APP_", env_file=".env", extra="ignore")

    api_key: str
    database_url: str
    rabbit_url: str
    outbox_batch_size: int = 100
    relay_poll_interval_seconds: int = 1
    webhook_timeout_seconds: int = 5
```

```python
# app/infrastructure/persistence/db.py
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine


def create_engine(database_url: str) -> AsyncEngine:
    return create_async_engine(database_url, future=True, pool_pre_ping=True)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
```

```python
# app/infrastructure/persistence/models/payment.py
from sqlalchemy import JSON, DateTime, Numeric, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class PaymentModel(Base):
    __tablename__ = "payments"

    id: Mapped[str] = mapped_column(UUID(as_uuid=True), primary_key=True)
    amount: Mapped[object] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    description: Mapped[str] = mapped_column(Text(), nullable=False)
    metadata_json: Mapped[dict] = mapped_column("metadata", JSON, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    webhook_url: Mapped[str] = mapped_column(Text(), nullable=False)
    gateway_attempted_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=True)
    processed_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=True)
    webhook_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    webhook_attempts: Mapped[int] = mapped_column(nullable=False, default=0)
    webhook_delivered_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=True)
    webhook_last_error: Mapped[str | None] = mapped_column(Text(), nullable=True)
    created_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=False)
```

```python
# app/infrastructure/persistence/models/outbox.py
from sqlalchemy import JSON, DateTime, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.persistence.models.payment import Base


class OutboxModel(Base):
    __tablename__ = "outbox"

    id: Mapped[str] = mapped_column(UUID(as_uuid=True), primary_key=True)
    aggregate_type: Mapped[str] = mapped_column(String(64), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(UUID(as_uuid=True), nullable=False, index=True)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    routing_key: Mapped[str] = mapped_column(String(128), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=False)
    last_error: Mapped[str | None] = mapped_column(Text(), nullable=True)
    created_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=False)
    published_at: Mapped[object] = mapped_column(DateTime(timezone=True), nullable=True)
```

```python
# app/infrastructure/persistence/repositories/payment_repository.py
from sqlalchemy import select

from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import Payment
from app.infrastructure.persistence.models.payment import PaymentModel


class SqlAlchemyPaymentRepository:
    def __init__(self, session) -> None:
        self._session = session

    async def get_by_id(self, payment_id):
        model = await self._session.get(PaymentModel, payment_id)
        return self._to_domain(model) if model is not None else None

    async def get_by_idempotency_key(self, key: str):
        result = await self._session.execute(
            select(PaymentModel).where(PaymentModel.idempotency_key == key)
        )
        model = result.scalar_one_or_none()
        return self._to_domain(model) if model is not None else None

    async def add(self, payment: Payment) -> None:
        self._session.add(self._to_model(payment))

    async def update(self, payment: Payment) -> None:
        model = await self._session.get(PaymentModel, payment.id)
        model.status = payment.status.value
        model.gateway_attempted_at = payment.gateway_attempted_at
        model.processed_at = payment.processed_at
        model.webhook_status = payment.webhook_status
        model.webhook_attempts = payment.webhook_attempts
        model.webhook_delivered_at = payment.webhook_delivered_at
        model.webhook_last_error = payment.webhook_last_error
        model.updated_at = payment.updated_at

    def _to_domain(self, model: PaymentModel) -> Payment:
        return Payment(
            id=model.id,
            amount=model.amount,
            currency=Currency(model.currency),
            description=model.description,
            metadata=model.metadata_json,
            status=PaymentStatus(model.status),
            idempotency_key=model.idempotency_key,
            request_fingerprint=model.request_fingerprint,
            webhook_url=model.webhook_url,
            created_at=model.created_at,
            updated_at=model.updated_at,
            gateway_attempted_at=model.gateway_attempted_at,
            processed_at=model.processed_at,
            webhook_status=model.webhook_status,
            webhook_attempts=model.webhook_attempts,
            webhook_delivered_at=model.webhook_delivered_at,
            webhook_last_error=model.webhook_last_error,
        )

    def _to_model(self, payment: Payment) -> PaymentModel:
        return PaymentModel(
            id=payment.id,
            amount=payment.amount,
            currency=payment.currency.value,
            description=payment.description,
            metadata_json=payment.metadata,
            status=payment.status.value,
            idempotency_key=payment.idempotency_key,
            request_fingerprint=payment.request_fingerprint,
            webhook_url=payment.webhook_url,
            gateway_attempted_at=payment.gateway_attempted_at,
            processed_at=payment.processed_at,
            webhook_status=payment.webhook_status,
            webhook_attempts=payment.webhook_attempts,
            webhook_delivered_at=payment.webhook_delivered_at,
            webhook_last_error=payment.webhook_last_error,
            created_at=payment.created_at,
            updated_at=payment.updated_at,
        )
```

```python
# app/infrastructure/persistence/repositories/outbox_repository.py
from sqlalchemy import select

from app.domain.payments.models import OutboxEvent
from app.infrastructure.persistence.models.outbox import OutboxModel


class SqlAlchemyOutboxRepository:
    def __init__(self, session) -> None:
        self._session = session

    async def add(self, event: OutboxEvent) -> None:
        self._session.add(
            OutboxModel(
                id=event.id,
                aggregate_type=event.aggregate_type,
                aggregate_id=event.aggregate_id,
                event_type=event.event_type,
                routing_key=event.routing_key,
                payload=event.payload,
                status=event.status,
                attempts=event.attempts,
                available_at=event.available_at,
                last_error=event.last_error,
                created_at=event.created_at,
                published_at=event.published_at,
            )
        )

    async def fetch_pending_batch(self, limit: int):
        result = await self._session.execute(
            select(OutboxModel)
            .where(OutboxModel.status == "pending")
            .order_by(OutboxModel.created_at)
            .limit(limit)
        )
        return [
            OutboxEvent(
                id=model.id,
                aggregate_id=model.aggregate_id,
                aggregate_type=model.aggregate_type,
                event_type=model.event_type,
                routing_key=model.routing_key,
                payload=model.payload,
                status=model.status,
                attempts=model.attempts,
                available_at=model.available_at,
                created_at=model.created_at,
                published_at=model.published_at,
                last_error=model.last_error,
            )
            for model in result.scalars().all()
        ]

    async def mark_published(self, event_id, published_at) -> None:
        model = await self._session.get(OutboxModel, event_id)
        model.status = "published"
        model.published_at = published_at
```

```python
# app/infrastructure/persistence/unit_of_work.py
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.infrastructure.persistence.repositories.outbox_repository import SqlAlchemyOutboxRepository
from app.infrastructure.persistence.repositories.payment_repository import SqlAlchemyPaymentRepository


class SqlAlchemyUnitOfWork:
    def __init__(self, session_factory: async_sessionmaker) -> None:
        self._session_factory = session_factory

    async def __aenter__(self) -> "SqlAlchemyUnitOfWork":
        self.session = self._session_factory()
        self.payments = SqlAlchemyPaymentRepository(self.session)
        self.outbox = SqlAlchemyOutboxRepository(self.session)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if exc_type is not None:
            await self.session.rollback()
        await self.session.close()

    async def commit(self) -> None:
        await self.session.commit()
```

```python
# alembic/versions/20260330_0001_init_payments.py
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20260330_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "payments",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("amount", sa.Numeric(18, 2), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("metadata", sa.JSON(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False, unique=True),
        sa.Column("request_fingerprint", sa.String(length=64), nullable=False),
        sa.Column("webhook_url", sa.Text(), nullable=False),
        sa.Column("gateway_attempted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("webhook_status", sa.String(length=32), nullable=True),
        sa.Column("webhook_attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("webhook_delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("webhook_last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "outbox",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("aggregate_type", sa.String(length=64), nullable=False),
        sa.Column("aggregate_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("routing_key", sa.String(length=128), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_outbox_aggregate_id", "outbox", ["aggregate_id"])


def downgrade() -> None:
    op.drop_index("ix_outbox_aggregate_id", table_name="outbox")
    op.drop_table("outbox")
    op.drop_table("payments")
```

- [ ] **Step 4: Run migration and medium persistence checkpoint**

Run:

```bash
cp .env.example .env
./.venv/bin/alembic upgrade head
./.venv/bin/python -m pytest tests/integration/persistence/test_payment_outbox_atomicity.py -q
```

Expected: tests pass.

- [ ] **Step 5: Commit**

```bash
git add app alembic alembic.ini tests/integration .env.example
git commit -m "feat: add postgres persistence and migrations"
```

## Task 4: Expose HTTP API with Auth and Error Mapping

**Files:**
- Create: `app/presentation/api/auth.py`
- Create: `app/presentation/api/dependencies.py`
- Create: `app/presentation/api/error_mapping.py`
- Create: `app/presentation/api/routes/payments.py`
- Create: `app/presentation/api/schemas/payments.py`
- Create: `app/bootstrap/api.py`
- Create: `app/main.py`
- Create: `tests/api/test_payments_api.py`

- [ ] **Step 1: Write failing API tests with dependency overrides**

```python
# tests/api/test_payments_api.py
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from app.application.payments.dtos import PaymentView
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.errors import IdempotencyConflictError, PaymentNotFoundError
from app.presentation.api.dependencies import (
    get_create_payment_use_case,
    get_get_payment_use_case,
)
from app.main import create_app


def _set_env(monkeypatch) -> None:
    monkeypatch.setenv("APP_API_KEY", "dev-secret")
    monkeypatch.setenv(
        "APP_DATABASE_URL",
        "postgresql+asyncpg://payments:payments@localhost:5432/payments",
    )
    monkeypatch.setenv("APP_RABBIT_URL", "amqp://guest:guest@localhost:5672/")


@pytest.mark.asyncio
async def test_post_payments_returns_202_with_api_key(monkeypatch) -> None:
    _set_env(monkeypatch)
    app = create_app()
    app.dependency_overrides[get_create_payment_use_case] = lambda: (
        lambda command: PaymentView(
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
    )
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
async def test_post_payments_returns_409_for_idempotency_conflict(monkeypatch) -> None:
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
async def test_get_payment_returns_404_for_unknown_payment(monkeypatch) -> None:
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
```

- [ ] **Step 2: Run the API tests and confirm they fail**

Run:

```bash
./.venv/bin/python -m pytest tests/api/test_payments_api.py -q
```

Expected: `FAIL` because `create_app` and API modules do not exist.

- [ ] **Step 3: Implement API schemas, auth, wiring, and routes**

```python
# app/presentation/api/schemas/payments.py
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class CreatePaymentRequest(BaseModel):
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, object]
    webhook_url: str


class PaymentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    payment_id: UUID
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, object]
    status: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None
```

```python
# app/presentation/api/auth.py
from fastapi import Header, HTTPException, status

from app.infrastructure.config.settings import Settings


def require_api_key(settings: Settings, x_api_key: str = Header(..., alias="X-API-Key")) -> None:
    if x_api_key != settings.api_key:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid API key")
```

```python
# app/presentation/api/error_mapping.py
from fastapi import HTTPException, status

from app.domain.payments.errors import IdempotencyConflictError, PaymentNotFoundError


def map_payment_error(exc: Exception) -> HTTPException:
    if isinstance(exc, PaymentNotFoundError):
        return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    if isinstance(exc, IdempotencyConflictError):
        return HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Idempotency conflict")
    raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal error")
```

```python
# app/main.py
from fastapi import FastAPI

from app.bootstrap.api import build_api_container
from app.presentation.api.routes.payments import router as payments_router


def create_app() -> FastAPI:
    app = FastAPI(title="Async Payments Service")
    container = build_api_container()
    app.state.container = container
    app.include_router(payments_router, prefix="/api/v1")
    return app
```

```python
# app/presentation/api/dependencies.py
from fastapi import Depends, Header, Request

from app.infrastructure.config.settings import Settings
from app.presentation.api.auth import require_api_key


def get_container(request: Request):
    return request.app.state.container


def get_settings(container=Depends(get_container)) -> Settings:
    return container.settings


def ensure_api_key(
    settings: Settings = Depends(get_settings),
    x_api_key: str = Header(..., alias="X-API-Key"),
) -> None:
    require_api_key(settings, x_api_key)


def get_create_payment_use_case(container=Depends(get_container)):
    return container.create_payment


def get_get_payment_use_case(container=Depends(get_container)):
    return container.get_payment
```

```python
# app/bootstrap/api.py
from dataclasses import dataclass

from app.application.payments.use_cases.create_payment import CreatePaymentUseCase
from app.application.payments.use_cases.get_payment import GetPaymentUseCase
from app.infrastructure.config.settings import Settings
from app.infrastructure.ids.uuid_generator import UuidGenerator
from app.infrastructure.persistence.db import create_engine, create_session_factory
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.time.system_clock import SystemClock


@dataclass(frozen=True)
class ApiContainer:
    settings: Settings
    create_payment: CreatePaymentUseCase
    get_payment: GetPaymentUseCase


def build_api_container() -> ApiContainer:
    settings = Settings()
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    uow_factory = lambda: SqlAlchemyUnitOfWork(session_factory)
    clock = SystemClock()
    ids = UuidGenerator()
    return ApiContainer(
        settings=settings,
        create_payment=CreatePaymentUseCase(uow_factory=uow_factory, clock=clock, ids=ids),
        get_payment=GetPaymentUseCase(uow_factory=uow_factory),
    )
```

```python
# app/presentation/api/routes/payments.py
from uuid import UUID

from fastapi import APIRouter, Depends, Header
from fastapi.responses import JSONResponse

from app.application.payments.commands import CreatePaymentCommand
from app.application.payments.queries import GetPaymentQuery
from app.domain.payments.enums import Currency
from app.presentation.api.dependencies import (
    ensure_api_key,
    get_create_payment_use_case,
    get_get_payment_use_case,
)
from app.presentation.api.error_mapping import map_payment_error
from app.presentation.api.schemas.payments import CreatePaymentRequest

router = APIRouter(tags=["payments"], dependencies=[Depends(ensure_api_key)])


@router.post("/payments", status_code=202)
async def create_payment(
    payload: CreatePaymentRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    use_case=Depends(get_create_payment_use_case),
):
    try:
        result = await use_case(
            CreatePaymentCommand(
                amount=payload.amount,
                currency=Currency(payload.currency),
                description=payload.description,
                metadata=payload.metadata,
                webhook_url=payload.webhook_url,
                idempotency_key=idempotency_key,
            )
        )
    except Exception as exc:
        raise map_payment_error(exc) from exc
    return JSONResponse(
        status_code=202,
        content={
            "payment_id": str(result.payment_id),
            "amount": str(result.amount),
            "currency": result.currency.value,
            "description": result.description,
            "metadata": result.metadata,
            "status": result.status.value,
            "webhook_url": result.webhook_url,
            "created_at": result.created_at.isoformat(),
            "processed_at": result.processed_at.isoformat() if result.processed_at else None,
        },
    )


@router.get("/payments/{payment_id}")
async def get_payment(
    payment_id: UUID,
    use_case=Depends(get_get_payment_use_case),
):
    try:
        result = await use_case(GetPaymentQuery(payment_id=payment_id))
    except Exception as exc:
        raise map_payment_error(exc) from exc
    return {
        "payment_id": str(result.payment_id),
        "amount": str(result.amount),
        "currency": result.currency.value,
        "description": result.description,
        "metadata": result.metadata,
        "status": result.status.value,
        "webhook_url": result.webhook_url,
        "created_at": result.created_at.isoformat(),
        "processed_at": result.processed_at.isoformat() if result.processed_at else None,
    }
```

- [ ] **Step 4: Run cheap API checkpoint**

Run:

```bash
./.venv/bin/python -m pytest tests/api/test_payments_api.py -q
./.venv/bin/python -m ruff check app tests
./.venv/bin/python -m mypy app
```

Expected: all commands pass.

- [ ] **Step 5: Commit**

```bash
git add app tests/api
git commit -m "feat: expose payments http api"
```

## Task 5: Implement Outbox Relay and RabbitMQ Publication

**Files:**
- Create: `app/application/outbox/use_cases/publish_outbox_batch.py`
- Create: `app/infrastructure/broker/topology.py`
- Create: `app/infrastructure/broker/publisher.py`
- Create: `app/infrastructure/broker/relay.py`
- Create: `app/bootstrap/relay.py`
- Create: `app/relay_main.py`
- Create: `tests/unit/application/outbox/test_publish_outbox_batch.py`
- Create: `tests/integration/broker/test_outbox_relay.py`

- [ ] **Step 1: Write failing unit and integration tests**

```python
# tests/unit/application/outbox/test_publish_outbox_batch.py
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.application.outbox.use_cases.publish_outbox_batch import PublishOutboxBatchUseCase
from app.domain.payments.models import OutboxEvent


@dataclass
class FakeOutbox:
    events: list[OutboxEvent]
    marked: list[tuple] = field(default_factory=list)

    async def fetch_pending_batch(self, limit: int):
        return self.events[:limit]

    async def mark_published(self, event_id, published_at):
        self.marked.append((event_id, published_at))


@dataclass
class FakePublisher:
    published: list[tuple[str, dict]] = field(default_factory=list)

    async def publish(self, routing_key: str, payload: dict) -> None:
        self.published.append((routing_key, payload))


class FakeUoW:
    def __init__(self, events):
        self.outbox = FakeOutbox(events)
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def commit(self):
        self.committed = True


@pytest.mark.asyncio
async def test_publish_outbox_batch_publishes_and_marks_rows() -> None:
    event = OutboxEvent(
        id=uuid4(),
        aggregate_id=uuid4(),
        aggregate_type="payment",
        event_type="payment.created",
        routing_key="payments.new",
        payload={"payment_id": "abc"},
        status="pending",
        attempts=0,
        available_at=datetime(2026, 3, 30, 15, 0, tzinfo=UTC),
        created_at=datetime(2026, 3, 30, 15, 0, tzinfo=UTC),
    )
    publisher = FakePublisher()
    use_case = PublishOutboxBatchUseCase(
        uow_factory=lambda: FakeUoW([event]),
        publisher=publisher,
        batch_size=100,
        now=lambda: datetime(2026, 3, 30, 15, 0, tzinfo=UTC),
    )

    published_count = await use_case()

    assert published_count == 1
    assert publisher.published == [("payments.new", {"payment_id": "abc"})]
```

```python
# tests/integration/broker/test_outbox_relay.py
import pytest


@pytest.mark.asyncio
async def test_relay_publishes_pending_outbox_event(rabbit_test_probe, seeded_outbox_event, relay_runner):
    await relay_runner.run_once()
    message = await rabbit_test_probe.get("payments.new")
    assert message["payment_id"] == str(seeded_outbox_event.aggregate_id)
```

- [ ] **Step 2: Run the relay tests and confirm they fail**

Run:

```bash
docker compose up -d rabbitmq postgres
./.venv/bin/python -m pytest \
  tests/unit/application/outbox/test_publish_outbox_batch.py \
  tests/integration/broker/test_outbox_relay.py \
  -q
```

Expected: `FAIL` because relay modules and Rabbit topology do not exist.

- [ ] **Step 3: Implement the relay use case and runtime**

```python
# app/application/outbox/use_cases/publish_outbox_batch.py
class PublishOutboxBatchUseCase:
    def __init__(self, uow_factory, publisher, batch_size: int, now) -> None:
        self._uow_factory = uow_factory
        self._publisher = publisher
        self._batch_size = batch_size
        self._now = now

    async def __call__(self) -> int:
        async with self._uow_factory() as uow:
            events = await uow.outbox.fetch_pending_batch(self._batch_size)
            for event in events:
                await self._publisher.publish(event.routing_key, event.payload)
                await uow.outbox.mark_published(event.id, self._now())
            await uow.commit()
            return len(events)
```

```python
# app/infrastructure/broker/topology.py
from faststream.rabbit import ExchangeType, RabbitExchange, RabbitQueue

PAYMENTS_EXCHANGE = RabbitExchange("payments", type=ExchangeType.DIRECT)
PAYMENTS_NEW_QUEUE = RabbitQueue("payments.new", durable=True)
PAYMENTS_RETRY_1_QUEUE = RabbitQueue("payments.new.retry.1", durable=True, arguments={"x-message-ttl": 1000})
PAYMENTS_RETRY_2_QUEUE = RabbitQueue("payments.new.retry.2", durable=True, arguments={"x-message-ttl": 2000})
PAYMENTS_RETRY_3_QUEUE = RabbitQueue("payments.new.retry.3", durable=True, arguments={"x-message-ttl": 4000})
PAYMENTS_DLQ = RabbitQueue("payments.new.dlq", durable=True)
```

```python
# app/infrastructure/broker/relay.py
import asyncio


class RelayRunner:
    def __init__(self, publish_outbox_batch, poll_interval_seconds: int) -> None:
        self._publish_outbox_batch = publish_outbox_batch
        self._poll_interval_seconds = poll_interval_seconds

    async def run_once(self) -> int:
        return await self._publish_outbox_batch()

    async def run_forever(self) -> None:
        while True:
            await self.run_once()
            await asyncio.sleep(self._poll_interval_seconds)
```

```python
# app/infrastructure/broker/publisher.py
class BrokerPublisher:
    def __init__(self, broker, exchange) -> None:
        self._broker = broker
        self._exchange = exchange

    async def publish(self, routing_key: str, payload: dict) -> None:
        await self._broker.publish(payload, queue=routing_key, exchange=self._exchange)
```

```python
# app/bootstrap/relay.py
from dataclasses import dataclass

from faststream.rabbit import RabbitBroker

from app.application.outbox.use_cases.publish_outbox_batch import PublishOutboxBatchUseCase
from app.infrastructure.broker.publisher import BrokerPublisher
from app.infrastructure.broker.relay import RelayRunner
from app.infrastructure.broker.topology import PAYMENTS_EXCHANGE
from app.infrastructure.config.settings import Settings
from app.infrastructure.persistence.db import create_engine, create_session_factory
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.time.system_clock import SystemClock


@dataclass(frozen=True)
class RelayContainer:
    broker: RabbitBroker
    runner: RelayRunner


def build_relay_container() -> RelayContainer:
    settings = Settings()
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    broker = RabbitBroker(settings.rabbit_url)
    publisher = BrokerPublisher(broker=broker, exchange=PAYMENTS_EXCHANGE)
    use_case = PublishOutboxBatchUseCase(
        uow_factory=lambda: SqlAlchemyUnitOfWork(session_factory),
        publisher=publisher,
        batch_size=settings.outbox_batch_size,
        now=SystemClock().now,
    )
    return RelayContainer(
        broker=broker,
        runner=RelayRunner(use_case, settings.relay_poll_interval_seconds),
    )
```

```python
# app/relay_main.py
import asyncio

from app.bootstrap.relay import build_relay_container


async def main() -> None:
    container = build_relay_container()
    async with container.broker:
        await container.runner.run_forever()


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 4: Run relay checkpoint**

Run:

```bash
./.venv/bin/python -m pytest \
  tests/unit/application/outbox/test_publish_outbox_batch.py \
  tests/integration/broker/test_outbox_relay.py \
  -q
```

Expected: tests pass.

- [ ] **Step 5: Commit**

```bash
git add app tests/integration/broker tests/unit/application/outbox
git commit -m "feat: add outbox relay"
```

## Task 6: Implement Payment Processing Consumer

**Files:**
- Create: `app/application/processing/use_cases/process_payment_message.py`
- Create: `app/infrastructure/gateways/emulated_payment_gateway.py`
- Modify: `app/bootstrap/consumer.py`
- Create: `tests/unit/application/processing/test_process_payment_message.py`

- [ ] **Step 1: Write the failing process-message tests**

```python
# tests/unit/application/processing/test_process_payment_message.py
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.application.processing.use_cases.process_payment_message import ProcessPaymentMessageUseCase
from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import Payment


@dataclass
class FakeGateway:
    next_status: PaymentStatus

    async def process(self, payment: Payment) -> PaymentStatus:
        return self.next_status


class FakePayments:
    def __init__(self, payment: Payment) -> None:
        self.payment = payment

    async def get_by_id(self, payment_id):
        return self.payment if self.payment.id == payment_id else None

    async def update(self, payment: Payment) -> None:
        self.payment = payment


class FakeUoW:
    def __init__(self, payment: Payment) -> None:
        self.payments = FakePayments(payment)
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def commit(self):
        self.committed = True


def _payment() -> Payment:
    return Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("50.00"),
        currency=Currency.USD,
        description="process-order",
        metadata={},
        idempotency_key="idem-process",
        request_fingerprint="process-fingerprint",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 16, 0, tzinfo=UTC),
    )


@pytest.mark.asyncio
async def test_process_message_marks_payment_succeeded() -> None:
    payment = _payment()
    use_case = ProcessPaymentMessageUseCase(
        uow_factory=lambda: FakeUoW(payment),
        gateway=FakeGateway(PaymentStatus.SUCCEEDED),
        now=lambda: datetime(2026, 3, 30, 16, 5, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.status is PaymentStatus.SUCCEEDED
    assert result.processed_at is not None


@pytest.mark.asyncio
async def test_process_message_is_idempotent_for_finalized_payment() -> None:
    payment = _payment()
    payment.status = PaymentStatus.FAILED
    use_case = ProcessPaymentMessageUseCase(
        uow_factory=lambda: FakeUoW(payment),
        gateway=FakeGateway(PaymentStatus.SUCCEEDED),
        now=lambda: datetime(2026, 3, 30, 16, 5, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.status is PaymentStatus.FAILED
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run:

```bash
./.venv/bin/python -m pytest tests/unit/application/processing/test_process_payment_message.py -q
```

Expected: `FAIL` because the use case and gateway do not exist.

- [ ] **Step 3: Implement processing use case and emulator**

```python
# app/application/processing/use_cases/process_payment_message.py
from app.domain.payments.enums import PaymentStatus
from app.domain.payments.errors import PaymentNotFoundError


class ProcessPaymentMessageUseCase:
    def __init__(self, uow_factory, gateway, now) -> None:
        self._uow_factory = uow_factory
        self._gateway = gateway
        self._now = now

    async def __call__(self, payment_id):
        async with self._uow_factory() as uow:
            payment = await uow.payments.get_by_id(payment_id)
            if payment is None:
                raise PaymentNotFoundError(payment_id)
            if payment.status in {PaymentStatus.SUCCEEDED, PaymentStatus.FAILED}:
                return payment
            payment.gateway_attempted_at = self._now()
            payment.status = await self._gateway.process(payment)
            payment.processed_at = self._now()
            payment.updated_at = payment.processed_at
            await uow.payments.update(payment)
            await uow.commit()
            return payment
```

```python
# app/infrastructure/gateways/emulated_payment_gateway.py
import asyncio
import random

from app.domain.payments.enums import PaymentStatus


class EmulatedPaymentGateway:
    def __init__(self, random_source: random.Random, min_delay: int = 2, max_delay: int = 5) -> None:
        self._random = random_source
        self._min_delay = min_delay
        self._max_delay = max_delay

    async def process(self, payment) -> PaymentStatus:
        await asyncio.sleep(self._random.randint(self._min_delay, self._max_delay))
        return PaymentStatus.SUCCEEDED if self._random.random() < 0.9 else PaymentStatus.FAILED
```

Implementation note for this step:

- `build_consumer_container()` пока собирает gateway + `ProcessPaymentMessageUseCase`, без webhook routing;
- не смешивать retry logic webhook с финализацией платежа на этом этапе.

- [ ] **Step 4: Run cheap processing checkpoint**

Run:

```bash
./.venv/bin/python -m pytest tests/unit/application/processing/test_process_payment_message.py -q
./.venv/bin/python -m ruff check app tests
./.venv/bin/python -m mypy app
```

Expected: all commands pass.

- [ ] **Step 5: Commit**

```bash
git add app tests/unit/application/processing
git commit -m "feat: add payment processing consumer logic"
```

## Task 7: Add Webhook Delivery, Retry Routing, and DLQ

**Files:**
- Create: `app/application/processing/use_cases/deliver_webhook.py`
- Create: `app/infrastructure/http/webhook_client.py`
- Modify: `app/infrastructure/broker/topology.py`
- Modify: `app/infrastructure/broker/consumer.py`
- Modify: `app/bootstrap/consumer.py`
- Create: `tests/unit/application/processing/test_deliver_webhook.py`
- Create: `tests/integration/broker/test_webhook_retry_and_dlq.py`

- [ ] **Step 1: Write failing webhook delivery tests**

```python
# tests/unit/application/processing/test_deliver_webhook.py
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest

from app.application.processing.use_cases.deliver_webhook import DeliverWebhookUseCase
from app.domain.payments.enums import Currency
from app.domain.payments.models import Payment


@dataclass
class FakeWebhookSender:
    should_fail: bool = False
    sent: list[dict] = field(default_factory=list)

    async def send_payment_result(self, payment: Payment) -> None:
        if self.should_fail:
            raise RuntimeError("webhook failed")
        self.sent.append({"payment_id": str(payment.id), "status": payment.status.value})


class FakePayments:
    def __init__(self, payment: Payment) -> None:
        self.payment = payment

    async def get_by_id(self, payment_id):
        return self.payment if self.payment.id == payment_id else None

    async def update(self, payment: Payment) -> None:
        self.payment = payment


class FakeUoW:
    def __init__(self, payment: Payment) -> None:
        self.payments = FakePayments(payment)
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def commit(self):
        self.committed = True


def _finalized_payment() -> Payment:
    payment = Payment.create_pending(
        payment_id=uuid4(),
        amount=Decimal("20.00"),
        currency=Currency.USD,
        description="webhook-order",
        metadata={},
        idempotency_key="idem-webhook",
        request_fingerprint="webhook-fingerprint",
        webhook_url="https://example.com/webhooks/payments",
        created_at=datetime(2026, 3, 30, 17, 0, tzinfo=UTC),
    )
    payment.status = payment.status.SUCCEEDED
    payment.processed_at = datetime(2026, 3, 30, 17, 1, tzinfo=UTC)
    return payment


@pytest.mark.asyncio
async def test_deliver_webhook_marks_success() -> None:
    payment = _finalized_payment()
    sender = FakeWebhookSender()
    use_case = DeliverWebhookUseCase(
        uow_factory=lambda: FakeUoW(payment),
        webhook_sender=sender,
        now=lambda: datetime(2026, 3, 30, 17, 2, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.delivery_state == "delivered"
    assert sender.sent[0]["payment_id"] == str(payment.id)


@pytest.mark.asyncio
async def test_deliver_webhook_updates_attempts_and_error_on_failure() -> None:
    payment = _finalized_payment()
    use_case = DeliverWebhookUseCase(
        uow_factory=lambda: FakeUoW(payment),
        webhook_sender=FakeWebhookSender(should_fail=True),
        now=lambda: datetime(2026, 3, 30, 17, 2, tzinfo=UTC),
    )

    result = await use_case(payment.id)

    assert result.delivery_state == "failed"
    assert result.attempts == 1
```

```python
# tests/integration/broker/test_webhook_retry_and_dlq.py
import pytest


@pytest.mark.asyncio
async def test_failed_webhook_is_routed_to_dlq_after_three_retries(
    rabbit_test_probe,
    finalized_payment_factory,
    failing_webhook_consumer,
):
    payment_id = await finalized_payment_factory()
    await failing_webhook_consumer.publish_payment_created(payment_id)
    message = await rabbit_test_probe.get("payments.new.dlq")
    assert message["payment_id"] == str(payment_id)
    assert message["delivery_attempt"] == 3
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run:

```bash
docker compose up -d rabbitmq postgres
./.venv/bin/python -m pytest \
  tests/unit/application/processing/test_deliver_webhook.py \
  tests/integration/broker/test_webhook_retry_and_dlq.py \
  -q
```

Expected: `FAIL` because webhook sender and retry-aware consumer are not implemented.

- [ ] **Step 3: Implement webhook delivery and retry-aware consumer**

```python
# app/application/processing/use_cases/deliver_webhook.py
from dataclasses import dataclass

from app.domain.payments.errors import PaymentNotFoundError


@dataclass(frozen=True)
class WebhookDeliveryResult:
    delivery_state: str
    attempts: int


class DeliverWebhookUseCase:
    def __init__(self, uow_factory, webhook_sender, now) -> None:
        self._uow_factory = uow_factory
        self._webhook_sender = webhook_sender
        self._now = now

    async def __call__(self, payment_id) -> WebhookDeliveryResult:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get_by_id(payment_id)
            if payment is None:
                raise PaymentNotFoundError(payment_id)
            payment.webhook_attempts += 1
            try:
                await self._webhook_sender.send_payment_result(payment)
            except Exception as exc:
                payment.webhook_status = "failed"
                payment.webhook_last_error = str(exc)
                await uow.payments.update(payment)
                await uow.commit()
                return WebhookDeliveryResult("failed", payment.webhook_attempts)
            payment.webhook_status = "delivered"
            payment.webhook_delivered_at = self._now()
            payment.webhook_last_error = None
            await uow.payments.update(payment)
            await uow.commit()
            return WebhookDeliveryResult("delivered", payment.webhook_attempts)
```

```python
# app/infrastructure/http/webhook_client.py
import httpx


class HttpxWebhookSender:
    def __init__(self, timeout_seconds: int) -> None:
        self._timeout_seconds = timeout_seconds

    async def send_payment_result(self, payment) -> None:
        async with httpx.AsyncClient(timeout=self._timeout_seconds) as client:
            response = await client.post(
                payment.webhook_url,
                json={
                    "payment_id": str(payment.id),
                    "status": payment.status.value,
                    "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
                },
            )
            response.raise_for_status()
```

```python
# app/infrastructure/broker/consumer.py
class PaymentConsumerHandler:
    def __init__(self, process_payment, deliver_webhook, retry_publisher) -> None:
        self._process_payment = process_payment
        self._deliver_webhook = deliver_webhook
        self._retry_publisher = retry_publisher

    async def handle(self, payload: dict) -> None:
        payment_id = payload["payment_id"]
        attempt = int(payload.get("delivery_attempt", 0))
        await self._process_payment(payment_id)
        result = await self._deliver_webhook(payment_id)
        if result.delivery_state == "delivered":
            return
        if attempt >= 3:
            await self._retry_publisher.publish("payments.new.dlq", {"payment_id": payment_id, "delivery_attempt": attempt})
            return
        await self._retry_publisher.publish(
            f"payments.new.retry.{attempt + 1}",
            {"payment_id": payment_id, "delivery_attempt": attempt + 1},
        )
```

Implementation note for this step:

- topology must bind retry queues back into the main `payments.new` flow through DLX/DLK configuration;
- keep `delivery_attempt` in the message payload for deterministic tests;
- do not re-run gateway processing for finalized payments: `ProcessPaymentMessageUseCase` already short-circuits that path.

- [ ] **Step 4: Run webhook checkpoint**

Run:

```bash
./.venv/bin/python -m pytest \
  tests/unit/application/processing/test_deliver_webhook.py \
  tests/integration/broker/test_webhook_retry_and_dlq.py \
  -q
```

Expected: tests pass.

- [ ] **Step 5: Commit**

```bash
git add app tests/unit/application/processing tests/integration/broker
git commit -m "feat: add webhook delivery retry and dlq"
```

## Task 8: Finish Docker Runtime, README, and Heavy Smoke Verification

**Files:**
- Create: `.dockerignore`
- Create: `Dockerfile`
- Modify: `docker-compose.yml`
- Create: `app/consumer_main.py`
- Create: `tools/mock_webhook_server.py`
- Create: `tools/smoke_payment_flow.py`
- Create: `README.md`

- [ ] **Step 1: Write the failing heavy smoke script**

```python
# tools/smoke_payment_flow.py
import asyncio
from uuid import UUID

import httpx


async def main() -> None:
    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000") as client:
        create_response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "dev-secret", "Idempotency-Key": "smoke-1"},
            json={
                "amount": "11.00",
                "currency": "USD",
                "description": "smoke-order",
                "metadata": {"scope": "smoke"},
                "webhook_url": "http://127.0.0.1:18080/webhooks/payments",
            },
        )
        create_response.raise_for_status()
        payment_id = UUID(create_response.json()["payment_id"])

        for _ in range(20):
            details = await client.get(
                f"/api/v1/payments/{payment_id}",
                headers={"X-API-Key": "dev-secret"},
            )
            details.raise_for_status()
            payload = details.json()
            if payload["status"] in {"succeeded", "failed"}:
                print(payload)
                return
            await asyncio.sleep(1)

        raise RuntimeError("payment did not reach a final state in time")


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 2: Run the heavy smoke and confirm it fails before Docker runtime is complete**

Run:

```bash
./.venv/bin/python tools/smoke_payment_flow.py
```

Expected: `FAIL` with connection errors because `api`, `relay`, `consumer`, and webhook mock are not running yet.

- [ ] **Step 3: Implement Docker runtime and docs**

```dockerfile
# Dockerfile
FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml /app/pyproject.toml
COPY app /app/app
COPY alembic /app/alembic
COPY alembic.ini /app/alembic.ini
COPY README.md /app/README.md

RUN pip install --no-cache-dir -U pip && pip install --no-cache-dir .

CMD ["python", "-m", "app.main"]
```

```yaml
# docker-compose.yml
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: payments
      POSTGRES_USER: payments
      POSTGRES_PASSWORD: payments
    ports: ["5432:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U payments -d payments"]
      interval: 5s
      timeout: 3s
      retries: 10

  rabbitmq:
    image: rabbitmq:3.13-management-alpine
    ports: ["5672:5672", "15672:15672"]
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "ping"]
      interval: 5s
      timeout: 5s
      retries: 10

  api:
    build: .
    env_file: .env
    command: ["uvicorn", "app.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
    depends_on:
      postgres:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy
    ports: ["8000:8000"]

  relay:
    build: .
    env_file: .env
    command: ["python", "-m", "app.relay_main"]
    depends_on:
      postgres:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy

  consumer:
    build: .
    env_file: .env
    command: ["python", "-m", "app.consumer_main"]
    depends_on:
      postgres:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy

  webhook-mock:
    build: .
    command: ["uvicorn", "tools.mock_webhook_server:app", "--host", "0.0.0.0", "--port", "18080"]
    ports: ["18080:18080"]
    profiles: ["smoke"]
```

```python
# tools/mock_webhook_server.py
from fastapi import FastAPI

app = FastAPI()
received: list[dict] = []


@app.post("/webhooks/payments")
async def receive(payload: dict) -> dict:
    received.append(payload)
    return {"ok": True}
```

```markdown
# README.md

## Run locally

1. `python -m venv .venv`
2. `./.venv/bin/pip install -U pip`
3. `./.venv/bin/pip install -e ".[dev]"`
4. `cp .env.example .env`
5. `docker compose up -d postgres rabbitmq`
6. `./.venv/bin/alembic upgrade head`
7. `docker compose up -d --build api relay consumer`

## Run tests

- Cheap: `./.venv/bin/python -m pytest tests/unit tests/api -q`
- Medium persistence: `./.venv/bin/python -m pytest tests/integration/persistence -q`
- Medium broker: `./.venv/bin/python -m pytest tests/integration/broker -q`
- Quality: `./.venv/bin/python -m ruff check app tests && ./.venv/bin/python -m mypy app`

## Smoke flow

1. `docker compose --profile smoke up -d --build`
2. `./.venv/bin/alembic upgrade head`
3. `./.venv/bin/python tools/smoke_payment_flow.py`
```

- [ ] **Step 4: Run the final heavy checkpoint**

Run:

```bash
docker compose --profile smoke up -d --build
./.venv/bin/alembic upgrade head
./.venv/bin/python -m pytest tests/unit tests/api tests/integration -q
./.venv/bin/python tools/smoke_payment_flow.py
docker compose logs api relay consumer --tail=200
```

Expected:

- all cheap and medium tests pass;
- smoke script prints a final payment payload;
- logs show relay publication and consumer processing without unhandled exceptions.

- [ ] **Step 5: Commit**

```bash
git add Dockerfile docker-compose.yml .dockerignore README.md tools app
git commit -m "feat: finish docker runtime and docs"
```

## Self-Review Checklist

Before implementation starts, validate this plan against the spec:

- `POST /api/v1/payments` and `GET /api/v1/payments/{payment_id}` are covered by Tasks 2 and 4.
- `payments` and `outbox` tables + migration are covered by Task 3.
- `Outbox pattern` is covered by Tasks 2, 3, and 5.
- `Consumer` payment processing is covered by Tasks 6 and 7.
- `Retry + DLQ` are covered by Task 7.
- `Docker + docker-compose` and `README` are covered by Task 8.

Placeholder scan result:

- no `TODO` / `TBD` markers;
- no “write tests later” hand-waving;
- every task has explicit verification commands.
