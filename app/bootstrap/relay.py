from dataclasses import dataclass
from datetime import timedelta

from faststream.rabbit import RabbitBroker

from app.application.outbox.use_cases.publish_outbox_batch import PublishOutboxBatchUseCase
from app.domain.payments.ports import PaymentsUnitOfWork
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
    publisher: BrokerPublisher
    runner: RelayRunner

    async def __aenter__(self) -> "RelayContainer":
        await self.broker.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.publisher.close()
        await self.broker.__aexit__(exc_type, exc, tb)


def build_relay_container() -> RelayContainer:
    settings = Settings.from_env()
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    broker = RabbitBroker(settings.rabbit_url)
    publisher = BrokerPublisher(rabbit_url=settings.rabbit_url, exchange=PAYMENTS_EXCHANGE)

    def uow_factory() -> PaymentsUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)

    use_case = PublishOutboxBatchUseCase(
        uow_factory=uow_factory,
        publisher=publisher,
        batch_size=settings.outbox_batch_size,
        now=SystemClock().now,
        lease_duration=timedelta(seconds=settings.outbox_claim_ttl_seconds),
    )
    return RelayContainer(
        broker=broker,
        publisher=publisher,
        runner=RelayRunner(use_case, settings.relay_poll_interval_seconds),
    )
