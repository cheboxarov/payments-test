# Async Payments Service Design

## Context

This project is a greenfield payment-processing microservice for the test assignment. The service must:

- accept payment creation requests over HTTP;
- protect creation with idempotency;
- persist payment state in PostgreSQL;
- publish payment-created events through transactional outbox semantics;
- process payments asynchronously through RabbitMQ;
- emulate an external payment gateway;
- notify clients via webhook with retry and DLQ support.

The agreed architectural baseline is Clean Architecture with four layers:

- `presentation`
- `application`
- `domain`
- `infrastructure`

The agreed implementation target is balance production-grade correctness with test-assignment scope discipline. The design intentionally avoids enterprise-only abstractions that do not improve correctness, explainability, or testability for this assignment.

## Goals

- Preserve a clean separation between HTTP, business logic, messaging, and persistence.
- Provide explicit delivery guarantees without pretending to have exactly-once semantics.
- Keep the system small enough to implement and explain under test-assignment constraints.
- Make failure handling and verification strategy explicit before implementation begins.

## Non-Goals

- Multi-tenant billing rules or account balance management.
- Real payment-provider integration.
- Horizontal scaling strategy beyond idempotent consumers and DB locking.
- Audit/event history beyond the required outbox and payment state.

## Recommended Process Topology

Recommended runtime topology:

- `postgres`
- `rabbitmq`
- `api`
- `relay`
- `consumer`

Why this topology is recommended:

- `api` remains responsible only for request handling and atomic persistence of `payment + outbox`.
- `relay` owns publication of pending outbox rows to RabbitMQ.
- `consumer` owns payment processing, webhook delivery, retry routing, and final DLQ handling.

This is cleaner than embedding relay logic into the API process. It also demonstrates the outbox pattern honestly instead of simulating it with in-process shortcuts.

## Alternative Approaches Considered

### 1. Recommended: API + relay + consumer

Pros:

- clear responsibilities;
- honest transactional outbox;
- explicit transaction boundaries;
- easier to test and defend technically.

Cons:

- one more process to run in Docker Compose.

### 2. API with embedded relay + consumer

Pros:

- fewer processes.

Cons:

- web lifecycle and background publication become coupled;
- weaker operational clarity;
- more pressure on one process to do unrelated work.

### 3. Polling-only worker without dedicated relay

Pros:

- smallest code footprint.

Cons:

- weaker messaging story;
- less faithful RabbitMQ usage;
- worse demonstration of microservice event flow.

## Architecture Overview

### Presentation Layer

Responsibilities:

- FastAPI routes;
- auth via static `X-API-Key`;
- request/response schemas via Pydantic v2;
- mapping application/domain errors to HTTP responses.

Rules:

- no SQLAlchemy session creation in routes or dependencies;
- no broker clients, HTTP clients, or payment gateway logic in this layer.

### Application Layer

Responsibilities:

- orchestrate use cases;
- define command/query models;
- coordinate ports and transaction boundaries.

Planned use cases:

- `CreatePayment`
- `GetPayment`
- `PublishOutboxBatch`
- `ProcessPaymentMessage`
- `DeliverWebhook`

Rules:

- no FastAPI imports;
- no ORM models;
- no broker-framework details;
- no direct `httpx` or SQLAlchemy usage.

### Domain Layer

Responsibilities:

- represent payment state and invariants;
- define contracts required by business logic;
- define domain errors and value objects.

Planned domain concepts:

- `Payment`
- `PaymentStatus`
- `Currency`
- `Money`
- `IdempotencyKey`
- `WebhookUrl`
- `PaymentId`

Planned domain ports:

- `PaymentRepository`
- `OutboxRepository`
- `PaymentGatewayPort`
- `WebhookSenderPort`
- `ClockPort`

Rules:

- no framework imports;
- no persistence details;
- no web or messaging framework awareness.

### Infrastructure Layer

Responsibilities:

- async SQLAlchemy models and repositories;
- Unit of Work;
- RabbitMQ topology and broker adapters;
- relay runtime;
- consumer runtime;
- webhook HTTP client;
- payment gateway emulator;
- settings and wiring helpers.

## Composition Roots

Three separate composition roots are required:

- `api` bootstrap
- `relay` bootstrap
- `consumer` bootstrap

Only composition roots may create concrete dependencies such as:

- async database engine;
- async session factory;
- repository implementations;
- broker objects;
- webhook HTTP client;
- payment gateway emulator;
- use case instances.

The composition root must remain a thin assembly layer. It must not absorb business logic.

## API Contract

### POST `/api/v1/payments`

Headers:

- `X-API-Key` required
- `Idempotency-Key` required

Body:

- `amount`
- `currency`
- `description`
- `metadata`
- `webhook_url`

Response:

- `202 Accepted`
- `payment_id`
- `status`
- `created_at`

Idempotency behavior:

- same `Idempotency-Key` with the same normalized payload returns the original payment;
- same `Idempotency-Key` with a different normalized payload returns `409 Conflict`.

### GET `/api/v1/payments/{payment_id}`

Headers:

- `X-API-Key` required

Response:

- full payment details including current processing state.

## Idempotency Design

`Idempotency-Key` must be stored in the `payments` table under a unique constraint.

To distinguish replay from conflict, the service also stores a deterministic `request_fingerprint` built from the normalized request body. This avoids weak comparisons against raw JSON ordering or formatting.

Behavior:

- first request creates a payment;
- repeated request with same fingerprint returns the existing payment identity and status;
- repeated request with different fingerprint fails with `409 Conflict`.

This is the minimum acceptable behavior for a payment-facing create endpoint. Silently accepting mismatched duplicates would be a contract bug.

## Persistence Model

### `payments` table

Columns:

- `id` UUID primary key
- `amount` NUMERIC
- `currency` VARCHAR
- `description` TEXT
- `metadata` JSONB
- `status` VARCHAR
- `idempotency_key` VARCHAR unique
- `request_fingerprint` VARCHAR
- `webhook_url` TEXT
- `gateway_attempted_at` TIMESTAMPTZ nullable
- `processed_at` TIMESTAMPTZ nullable
- `webhook_status` VARCHAR nullable
- `webhook_attempts` INT not null default `0`
- `webhook_delivered_at` TIMESTAMPTZ nullable
- `webhook_last_error` TEXT nullable
- `created_at` TIMESTAMPTZ not null
- `updated_at` TIMESTAMPTZ not null

### `outbox` table

Columns:

- `id` UUID primary key
- `aggregate_type` VARCHAR
- `aggregate_id` UUID
- `event_type` VARCHAR
- `routing_key` VARCHAR
- `payload` JSONB
- `status` VARCHAR
- `attempts` INT not null default `0`
- `available_at` TIMESTAMPTZ not null
- `last_error` TEXT nullable
- `created_at` TIMESTAMPTZ not null
- `published_at` TIMESTAMPTZ nullable

### Why webhook state stays in `payments`

For this assignment, webhook delivery state is kept in `payments` instead of a separate `webhook_deliveries` table.

Reasoning:

- fewer moving parts and migrations;
- enough state to support retries, observability, and GET responses;
- no loss of correctness for the scoped feature set.

This is a deliberate scope tradeoff, not an architectural accident. If webhook delivery evolves into a richer subsystem, extracting it is a separate follow-up refactoring step.

## Transaction Boundaries

### `CreatePayment`

Single database transaction:

1. insert payment row;
2. insert outbox row with `payment.created` / `payments.new`;
3. commit.

If the transaction fails, neither payment nor event is considered created.

### `GetPayment`

Read-only database access with no hidden side effects.

### `PublishOutboxBatch`

Single batch transaction:

1. select pending outbox rows with locking such as `FOR UPDATE SKIP LOCKED`;
2. publish each event to RabbitMQ;
3. mark successfully published rows as `published`;
4. commit the batch.

Important constraint:

There is no distributed transaction between PostgreSQL and RabbitMQ. Therefore duplicate publication is possible if the process crashes after broker publish but before DB update. This is acceptable only because downstream processing is designed to be idempotent.

### `ProcessPaymentMessage`

Single processing transaction:

1. load payment by ID;
2. if payment is already final, exit idempotently;
3. call payment-gateway emulator;
4. update payment status and timestamps;
5. commit.

### `DeliverWebhook`

Separate transaction from payment-finalization:

1. send webhook;
2. update webhook delivery fields;
3. commit delivery state.

Webhook failure must not revert or invalidate the already finalized payment result.

## Messaging and Delivery Semantics

This design does not claim exactly-once processing. The real guarantee model is:

- atomic DB write for `payment + outbox`;
- at-least-once event publication from relay to broker;
- at-least-once message consumption;
- at-least-once webhook delivery.

Correctness therefore depends on idempotency at repeated boundaries.

Expected repeated-message behavior:

- duplicate HTTP create request does not create a second payment;
- duplicate broker delivery does not reprocess an already finalized payment;
- duplicate webhook delivery is possible in edge failures, so webhook payload must include stable identifiers such as `payment_id` and event identity.

## RabbitMQ Topology

Recommended topology:

- exchange: `payments`
- main queue: `payments.new`
- retry queue: `payments.new.retry.1` with TTL `1000ms`
- retry queue: `payments.new.retry.2` with TTL `2000ms`
- retry queue: `payments.new.retry.3` with TTL `4000ms`
- dead-letter queue: `payments.new.dlq`

Flow:

- relay publishes `payments.new` to the `payments` exchange;
- consumer processes the message;
- if webhook delivery fails, the consumer republishes to the appropriate retry queue with incremented attempt count;
- after the final allowed attempt, the message is routed to `payments.new.dlq`.

This is preferred over sleeping inside the consumer because TTL-based retries survive process restarts and do not waste handler execution time.

## Consumer Behavior

The main business consumer listens to `payments.new`.

For each message:

1. load payment;
2. if status is `pending`, emulate gateway processing for `2-5` seconds with `90%` success and `10%` failure;
3. persist final payment status;
4. attempt webhook delivery;
5. on webhook failure, route the message into retry flow;
6. after retry exhaustion, route to DLQ.

Critical rule:

Webhook retry must not re-run payment processing once the payment already has a final status. Retried messages may re-enter the consumer, but payment processing must short-circuit based on persisted state.

## Authentication

All HTTP endpoints require a static API key in `X-API-Key`.

This is intentionally simple because the assignment asks for static API-key auth. The design should keep auth logic isolated in presentation/bootstrap code so it can be replaced in a dedicated auth-focused change without touching application logic.

## Async Persistence Strategy

The persistence layer must use the actual async stack:

- SQLAlchemy 2.0 async engine;
- `async_sessionmaker`;
- `AsyncSession`;
- async repositories;
- async Unit of Work.

A sync persistence layer would be an unjustified downgrade here because PostgreSQL and SQLAlchemy already support the required async model cleanly.

## Source of Time

Time must be abstracted through a clock dependency rather than pulled ad hoc from random modules.

Recommended design:

- `ClockPort` in the domain layer;
- `SystemClock` implementation in infrastructure.

This makes timestamp behavior testable and avoids hidden time coupling inside repositories or routes.

## Error Handling

### HTTP Errors

- invalid or missing `X-API-Key` -> authentication error
- invalid request schema -> validation error
- payment not found -> `404`
- idempotency conflict -> `409`

### Processing Errors

- broker publication failure -> outbox row remains pending and is retried on a subsequent relay run;
- payment gateway emulator failure -> payment becomes `failed`;
- webhook delivery failure -> retry flow;
- retry exhaustion -> message routed to DLQ and delivery error state persisted.

## Testing Strategy

Testing follows a cost-aware TDD approach.

### Cheap

- unit tests for `CreatePayment`, `GetPayment`, `ProcessPaymentMessage`, `DeliverWebhook`;
- idempotency replay and idempotency conflict tests;
- layer-boundary import guards to ensure `domain/application` do not import FastAPI, SQLAlchemy ORM, FastStream, or `httpx`;
- lint and typecheck.

Cheap tests must run immediately in red/green loops during implementation.

### Medium

- PostgreSQL integration tests for atomic `payment + outbox` persistence;
- relay integration tests for pending row pickup and publish marking;
- consumer integration tests for payment finalization and webhook-state updates;
- RabbitMQ integration smoke for retry and DLQ routing.

Medium tests must run at logical checkpoints when the corresponding module or integration is touched.

### Heavy

- Docker Compose end-to-end smoke with `postgres`, `rabbitmq`, `api`, `relay`, `consumer`;
- create payment through HTTP;
- observe final payment state;
- verify webhook success path;
- verify webhook failure path reaches DLQ.

Heavy tests should not run after every micro-change, but they are mandatory before claiming the service is complete.

## Minimum Acceptance Scenarios

The service is not considered complete until the following scenarios are verified:

- `POST /api/v1/payments` returns `202 Accepted`;
- repeated `POST` with same idempotency key and same payload does not create a duplicate payment;
- repeated `POST` with same idempotency key and different payload returns `409 Conflict`;
- `payment` and `outbox` rows are persisted atomically;
- relay publishes pending outbox rows;
- consumer finalizes payment as `succeeded` or `failed`;
- `GET /api/v1/payments/{payment_id}` returns current state;
- successful webhook delivery updates delivery state;
- failing webhook is retried three times with exponential delay;
- exhausted webhook delivery attempts route the message to DLQ;
- repeated broker delivery does not re-run gateway processing for already finalized payments.

## Risks and Mitigations

### Risk: duplicate publication after broker success but before outbox status update

Mitigation:

- accept at-least-once semantics explicitly;
- make consumer idempotent against finalized payments.

### Risk: webhook retries accidentally reprocess payment logic

Mitigation:

- persist payment final state independently;
- short-circuit payment processing when status is already final;
- treat webhook delivery as a separate concern.

### Risk: architecture drift into framework-coupled services

Mitigation:

- keep explicit use cases;
- keep ports in domain;
- keep concrete dependency creation only in composition roots;
- add import-boundary tests.

## Implementation Boundaries

The implementation must stay within the assignment scope:

- no generic infrastructure framework for future features;
- no custom DI container beyond simple bootstrap factories;
- no extra storage tables without demonstrated need;
- no hidden background threads inside the API process for outbox publication.

This preserves YAGNI while still delivering a defensible production-grade core.
