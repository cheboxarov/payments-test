from fastapi import HTTPException, status

from app.infrastructure.config.settings import Settings


def require_api_key(settings: Settings, provided_api_key: str) -> None:
    if provided_api_key != settings.api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid API key",
        )
