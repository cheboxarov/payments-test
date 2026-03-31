import httpx

from app.domain.payments.models import Payment


class HttpxWebhookSender:
    def __init__(self, timeout_seconds: int) -> None:
        self._timeout_seconds = timeout_seconds

    async def send_payment_result(self, payment: Payment) -> None:
        async with httpx.AsyncClient(timeout=self._timeout_seconds) as client:
            response = await client.post(
                payment.webhook_url,
                json={
                    "payment_id": str(payment.id),
                    "status": payment.status.value,
                    "processed_at": (
                        payment.processed_at.isoformat() if payment.processed_at is not None else None
                    ),
                },
            )
            response.raise_for_status()
