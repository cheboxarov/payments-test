from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI

from app.bootstrap.api import build_api_container
from app.presentation.api.routes.payments import router as payments_router


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    yield
    await app.state.container.engine.dispose()


def create_app() -> FastAPI:
    app = FastAPI(title="Async Payments Service", lifespan=lifespan)
    app.state.container = build_api_container()
    app.include_router(payments_router, prefix="/api/v1")
    return app
