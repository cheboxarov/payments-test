from uuid import UUID

from fastapi import APIRouter, Depends, Header

from app.application.payments.commands import CreatePaymentCommand
from app.application.payments.queries import GetPaymentQuery
from app.application.payments.use_cases.create_payment import CreatePaymentUseCase
from app.application.payments.use_cases.get_payment import GetPaymentUseCase
from app.domain.payments.enums import Currency
from app.presentation.api.dependencies import (
    ensure_api_key,
    get_create_payment_use_case,
    get_get_payment_use_case,
)
from app.presentation.api.error_mapping import map_payment_error
from app.presentation.api.schemas.payments import CreatePaymentRequest, PaymentResponse


router = APIRouter(tags=["payments"], dependencies=[Depends(ensure_api_key)])


@router.post("/payments", response_model=PaymentResponse, status_code=202)
async def create_payment(
    payload: CreatePaymentRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    use_case: CreatePaymentUseCase = Depends(get_create_payment_use_case),
) -> PaymentResponse:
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
    return PaymentResponse.model_validate(result)


@router.get("/payments/{payment_id}", response_model=PaymentResponse)
async def get_payment(
    payment_id: UUID,
    use_case: GetPaymentUseCase = Depends(get_get_payment_use_case),
) -> PaymentResponse:
    try:
        result = await use_case(GetPaymentQuery(payment_id=payment_id))
    except Exception as exc:
        raise map_payment_error(exc) from exc
    return PaymentResponse.model_validate(result)
