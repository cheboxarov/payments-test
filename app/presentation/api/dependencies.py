from typing import cast

from fastapi import Depends, Header, Request

from app.application.payments.use_cases.create_payment import CreatePaymentUseCase
from app.application.payments.use_cases.get_payment import GetPaymentUseCase
from app.bootstrap.api import ApiContainer
from app.infrastructure.config.settings import Settings
from app.presentation.api.auth import require_api_key


def get_container(request: Request) -> ApiContainer:
    return cast(ApiContainer, request.app.state.container)


def get_settings(container: ApiContainer = Depends(get_container)) -> Settings:
    return container.settings


def ensure_api_key(
    settings: Settings = Depends(get_settings),
    x_api_key: str = Header(..., alias="X-API-Key"),
) -> None:
    require_api_key(settings, x_api_key)


def get_create_payment_use_case(
    container: ApiContainer = Depends(get_container),
) -> CreatePaymentUseCase:
    return container.create_payment


def get_get_payment_use_case(
    container: ApiContainer = Depends(get_container),
) -> GetPaymentUseCase:
    return container.get_payment
