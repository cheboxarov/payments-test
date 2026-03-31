from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncEngine

from app.application.payments.use_cases.create_payment import CreatePaymentUseCase
from app.application.payments.use_cases.get_payment import GetPaymentUseCase
from app.domain.payments.ports import PaymentsUnitOfWork
from app.infrastructure.config.settings import Settings
from app.infrastructure.ids.uuid_generator import UuidGenerator
from app.infrastructure.persistence.db import create_engine, create_session_factory
from app.infrastructure.persistence.unit_of_work import SqlAlchemyUnitOfWork
from app.infrastructure.time.system_clock import SystemClock


@dataclass(frozen=True)
class ApiContainer:
    settings: Settings
    engine: AsyncEngine
    create_payment: CreatePaymentUseCase
    get_payment: GetPaymentUseCase


def build_api_container() -> ApiContainer:
    settings = Settings.from_env()
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)

    def uow_factory() -> PaymentsUnitOfWork:
        return SqlAlchemyUnitOfWork(session_factory)

    clock = SystemClock()
    ids = UuidGenerator()
    return ApiContainer(
        settings=settings,
        engine=engine,
        create_payment=CreatePaymentUseCase(uow_factory=uow_factory, clock=clock, ids=ids),
        get_payment=GetPaymentUseCase(uow_factory=uow_factory),
    )
