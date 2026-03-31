# Async Payments Service

Асинхронный сервис обработки платежей на `FastAPI`, `PostgreSQL` и `RabbitMQ`.

Сервис принимает запрос на создание платежа, сохраняет платеж и outbox-событие в одной транзакции, публикует сообщение через relay-worker, обрабатывает платеж в consumer-worker и отправляет webhook с retry-механикой и `DLQ`.

## Возможности

- `POST /api/v1/payments` с `Idempotency-Key`
- `GET /api/v1/payments/{payment_id}`
- статическая авторизация через `X-API-Key`
- transactional outbox
- relay для публикации `payments.new`
- consumer для обработки платежа и доставки webhook
- retry через очереди `payments.new.retry.1/2/3`
- `DLQ` после исчерпания попыток
- Alembic migration
- Docker Compose runtime

## Архитектура

### Runtime Topology

![Async Payments Runtime Topology](docs/diagrams/async-payments-topology.png)

Исходник диаграммы: [async-payments-topology.puml](docs/diagrams/async-payments-topology.puml)

### Payment Flow

![Async Payments Payment Flow](docs/diagrams/async-payments-payment-flow.png)

Исходник диаграммы: [async-payments-payment-flow.puml](docs/diagrams/async-payments-payment-flow.puml)

## Как работает сервис

1. Клиент отправляет `POST /api/v1/payments`.
2. API проверяет `X-API-Key`, `Idempotency-Key` и сохраняет `payment` и `outbox` в одной транзакции.
3. Relay worker вычитывает pending-записи из `outbox` и публикует событие в `RabbitMQ`.
4. Consumer worker получает сообщение, эмулирует обработку платежа и обновляет состояние в `PostgreSQL`.
5. Consumer отправляет webhook во внешнюю систему.
6. Если webhook не доставлен, сообщение отправляется в retry-очереди с TTL и затем повторно возвращается в `payments.new`.
7. После исчерпания попыток сообщение уходит в `payments.new.dlq`.
8. Клиент может опрашивать текущее состояние через `GET /api/v1/payments/{payment_id}`.

## Технологии

- `Python 3.12`
- `FastAPI`
- `SQLAlchemy 2` + `asyncpg`
- `FastStream` для RabbitMQ
- `PostgreSQL 16`
- `Alembic`
- `Docker Compose`
- `pytest`, `ruff`, `mypy`

## Структура проекта

- `app/presentation` — HTTP-слой, роуты, схемы, auth и error mapping
- `app/application` — use case'ы создания платежа, relay и consumer processing
- `app/domain` — доменные модели, enums, ошибки и порты
- `app/infrastructure` — persistence, broker, gateway, HTTP client, config, ids, time
- `app/bootstrap` — composition root для API, relay и consumer
- `tests` — unit, API и integration-проверки
- `docs/diagrams` — PlantUML-исходники и PNG-диаграммы для README

## Конфигурация

Минимальная конфигурация задаётся через `.env`:

```env
APP_API_KEY=dev-secret
APP_DATABASE_URL=postgresql+asyncpg://payments:payments@localhost:5433/payments
APP_RABBIT_URL=amqp://guest:guest@localhost:5672/
APP_OUTBOX_BATCH_SIZE=100
APP_OUTBOX_CLAIM_TTL_SECONDS=30
APP_RELAY_POLL_INTERVAL_SECONDS=1
APP_WEBHOOK_TIMEOUT_SECONDS=5
```

Быстрый способ подготовить окружение:

```bash
cp .env.example .env
```

## Локальный запуск

1. Создать виртуальное окружение и установить зависимости:

```bash
uv venv --seed --python 3.12 .venv
./.venv/bin/pip install -e ".[dev]"
```

2. Подготовить переменные окружения:

```bash
cp .env.example .env
```

3. Поднять инфраструктуру:

```bash
docker compose up -d postgres rabbitmq
```

4. Применить миграции:

```bash
./.venv/bin/alembic upgrade head
```

5. Запустить API:

```bash
./.venv/bin/uvicorn app.main:create_app --factory --host 0.0.0.0 --port 8000
```

6. В отдельных терминалах запустить relay и consumer:

```bash
./.venv/bin/python -m app.relay_main
./.venv/bin/python -m app.consumer_main
```

Если нужен локальный webhook receiver для ручной проверки:

```bash
./.venv/bin/uvicorn tools.mock_webhook_server:app --host 0.0.0.0 --port 18080
```

## Compose runtime

`docker-compose.yml` поднимает:

- `postgres`
- `rabbitmq`
- `api`
- `relay`
- `consumer`
- `webhook-mock` в профиле `smoke`

## API

### Создание платежа

```bash
curl -X POST http://127.0.0.1:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret" \
  -H "Idempotency-Key: order-42" \
  -d '{
    "amount": "125.50",
    "currency": "USD",
    "description": "order-42",
    "metadata": {"order_id": "42"},
    "webhook_url": "http://127.0.0.1:18080/webhooks/payments"
  }'
```

### Получение состояния платежа

```bash
curl http://127.0.0.1:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: dev-secret"
```

## Проверки

### Cheap

```bash
./.venv/bin/python -m pytest tests/unit tests/api -q
./.venv/bin/python -m ruff check app tests
./.venv/bin/python -m mypy app
```

### Medium

```bash
./.venv/bin/python -m pytest tests/integration -q
```

### Heavy smoke

```bash
docker compose --profile smoke up -d --build
./.venv/bin/alembic upgrade head
./.venv/bin/python tools/smoke_payment_flow.py
```

В `smoke`-сценарии `webhook_url` указывает на `http://webhook-mock:18080/...`, потому что запрос уходит из контейнера `consumer` внутри compose-сети.

## Postman E2E

Файлы для импорта:

- `postman/async-payments-service.postman_collection.json`
- `postman/async-payments-local.postman_environment.json`

Рекомендуемый порядок:

1. Поднять стек:

```bash
docker compose --profile smoke up -d --build
./.venv/bin/alembic upgrade head
```

2. Импортировать collection и environment в Postman.

3. Выполнить запросы в таком порядке:

- `Reset Webhook Mock`
- `Create Payment`
- `Get Payment` повторять раз в 1-2 секунды, пока статус не станет `succeeded` или `failed`
- `Replay Create With Same Idempotency Key`
- `Create With Same Key But Different Payload`
- `Get Received Webhooks` повторять при необходимости, пока не появится webhook для текущего `payment_id`

Ожидаемый результат:

- `Create Payment` возвращает `202` и сохраняет `payment_id`
- `Get Payment` показывает финальный статус
- `Replay Create With Same Idempotency Key` возвращает тот же `payment_id`
- `Create With Same Key But Different Payload` возвращает `409`
- `Get Received Webhooks` содержит событие для сохранённого `payment_id`
