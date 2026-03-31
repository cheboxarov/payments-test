from typing import Callable

from app.application.payments.dtos import PaymentView
from app.application.payments.mappers.payment_view_mapper import PaymentViewMapper
from app.application.payments.queries import GetPaymentQuery
from app.domain.payments.errors import PaymentNotFoundError
from app.domain.payments.ports import PaymentsUnitOfWork


class GetPaymentUseCase:
    def __init__(self, uow_factory: Callable[[], PaymentsUnitOfWork]) -> None:
        self._uow_factory = uow_factory

    async def __call__(self, query: GetPaymentQuery) -> PaymentView:
        async with self._uow_factory() as uow:
            payment = await uow.payments.get_by_id(query.payment_id)
            if payment is None:
                raise PaymentNotFoundError(query.payment_id)
            return PaymentViewMapper.to_dto(payment)
