import pytest

from app.application.processing.use_cases.deliver_webhook import DeliverWebhookUseCase
from app.application.processing.use_cases.process_payment_message import ProcessPaymentMessageUseCase
from app.infrastructure.broker.consumer import PaymentConsumerHandler
from app.infrastructure.broker.publisher import BrokerPublisher
from app.infrastructure.broker.topology import PAYMENTS_EXCHANGE
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.time.system_clock import SystemClock
from faststream.rabbit import RabbitBroker


class NoopGateway:
    async def process(self, payment):
        return payment.status


class FailingWebhookSender:
    async def send_payment_result(self, payment) -> None:
        raise RuntimeError("webhook failed")


@pytest.mark.asyncio
async def test_failed_webhook_is_routed_to_retry_queue_before_limit(
    rabbit_test_probe,
    finalized_payment_factory,
    test_session_factory,
) -> None:
    payment_id = await finalized_payment_factory()
    broker = RabbitBroker("amqp://guest:guest@localhost:5672/")
    retry_publisher = BrokerPublisher("amqp://guest:guest@localhost:5672/", PAYMENTS_EXCHANGE)
    handler = PaymentConsumerHandler(
        process_payment=ProcessPaymentMessageUseCase(
            uow_factory=lambda: SqlAlchemyUnitOfWork(test_session_factory),
            gateway=NoopGateway(),
            now=SystemClock().now,
        ),
        deliver_webhook=DeliverWebhookUseCase(
            uow_factory=lambda: SqlAlchemyUnitOfWork(test_session_factory),
            webhook_sender=FailingWebhookSender(),
            now=SystemClock().now,
        ),
        retry_publisher=retry_publisher,
    )
    try:
        async with broker:
            await handler.handle({"payment_id": payment_id, "delivery_attempt": 0})
    finally:
        await retry_publisher.close()

    message = await rabbit_test_probe.get("payments.new.retry.1")

    assert message["payment_id"] == payment_id
    assert message["delivery_attempt"] == 1


@pytest.mark.asyncio
async def test_failed_webhook_is_routed_to_dlq_after_three_retries(
    rabbit_test_probe,
    finalized_payment_factory,
    test_session_factory,
) -> None:
    payment_id = await finalized_payment_factory()
    broker = RabbitBroker("amqp://guest:guest@localhost:5672/")
    retry_publisher = BrokerPublisher("amqp://guest:guest@localhost:5672/", PAYMENTS_EXCHANGE)
    handler = PaymentConsumerHandler(
        process_payment=ProcessPaymentMessageUseCase(
            uow_factory=lambda: SqlAlchemyUnitOfWork(test_session_factory),
            gateway=NoopGateway(),
            now=SystemClock().now,
        ),
        deliver_webhook=DeliverWebhookUseCase(
            uow_factory=lambda: SqlAlchemyUnitOfWork(test_session_factory),
            webhook_sender=FailingWebhookSender(),
            now=SystemClock().now,
        ),
        retry_publisher=retry_publisher,
    )
    try:
        async with broker:
            await handler.handle({"payment_id": payment_id, "delivery_attempt": 3})
    finally:
        await retry_publisher.close()

    message = await rabbit_test_probe.get("payments.new.dlq")

    assert message["payment_id"] == payment_id
    assert message["delivery_attempt"] == 3
