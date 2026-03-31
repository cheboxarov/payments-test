import random
from dataclasses import dataclass

from faststream.rabbit import RabbitBroker

from app.application.processing.use_cases.deliver_webhook import DeliverWebhookUseCase
from app.application.processing.use_cases.process_payment_message import (
    ProcessPaymentMessageUseCase,
)
from app.domain.payments.ports import PaymentsUnitOfWork
from app.infrastructure.broker.consumer import (
    PaymentConsumerHandler,
    register_payment_consumer,
)
from app.infrastructure.broker.publisher import BrokerPublisher
from app.infrastructure.broker.topology import PAYMENTS_EXCHANGE
from app.infrastructure.config.settings import Settings
from app.infrastructure.gateways.emulated_payment_gateway import EmulatedPaymentGateway
from app.infrastructure.http.webhook_client import HttpxWebhookSender
from app.infrastructure.persistence.db import create_engine, create_session_factory
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.time.system_clock import SystemClock


@dataclass(frozen=True)
class ConsumerContainer:
    broker: RabbitBroker
    retry_publisher: BrokerPublisher
    handler: PaymentConsumerHandler

    async def __aenter__(self) -> "ConsumerContainer":
        await self.broker.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.retry_publisher.close()
        await self.broker.__aexit__(exc_type, exc, tb)


def build_consumer_container() -> ConsumerContainer:
    settings = Settings.from_env()
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    broker = RabbitBroker(settings.rabbit_url)
    retry_publisher = BrokerPublisher(settings.rabbit_url, PAYMENTS_EXCHANGE)
    clock = SystemClock()

    def uow_factory() -> PaymentsUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)

    process_payment = ProcessPaymentMessageUseCase(
        uow_factory=uow_factory,
        gateway=EmulatedPaymentGateway(random.Random()),
        now=clock.now,
    )
    deliver_webhook = DeliverWebhookUseCase(
        uow_factory=uow_factory,
        webhook_sender=HttpxWebhookSender(settings.webhook_timeout_seconds),
        now=clock.now,
    )
    handler = PaymentConsumerHandler(
        process_payment=process_payment,
        deliver_webhook=deliver_webhook,
        retry_publisher=retry_publisher,
    )
    register_payment_consumer(broker, handler)
    return ConsumerContainer(
        broker=broker,
        retry_publisher=retry_publisher,
        handler=handler,
    )
