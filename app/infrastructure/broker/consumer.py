from uuid import UUID

from faststream.rabbit import RabbitBroker

from app.application.processing.use_cases.deliver_webhook import DeliverWebhookUseCase
from app.application.processing.use_cases.process_payment_message import (
    ProcessPaymentMessageUseCase,
)
from app.infrastructure.broker.publisher import BrokerPublisher
from app.infrastructure.broker.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW_QUEUE


class PaymentConsumerHandler:
    def __init__(
        self,
        process_payment: ProcessPaymentMessageUseCase,
        deliver_webhook: DeliverWebhookUseCase,
        retry_publisher: BrokerPublisher,
    ) -> None:
        self._process_payment = process_payment
        self._deliver_webhook = deliver_webhook
        self._retry_publisher = retry_publisher

    async def handle(self, payload: dict[str, object]) -> None:
        payment_id = UUID(str(payload["payment_id"]))
        attempt = int(str(payload.get("delivery_attempt", 0)))
        await self._process_payment(payment_id)
        result = await self._deliver_webhook(payment_id)
        if result.delivery_state == "delivered":
            return
        if attempt >= 3:
            await self._retry_publisher.publish(
                "payments.new.dlq",
                {"payment_id": str(payment_id), "delivery_attempt": attempt},
            )
            return
        next_attempt = attempt + 1
        await self._retry_publisher.publish(
            f"payments.new.retry.{next_attempt}",
            {"payment_id": str(payment_id), "delivery_attempt": next_attempt},
        )


def register_payment_consumer(broker: RabbitBroker, handler: PaymentConsumerHandler) -> None:
    @broker.subscriber(PAYMENTS_NEW_QUEUE, PAYMENTS_EXCHANGE)
    async def consume_payment_message(payload: dict[str, object]) -> None:
        await handler.handle(payload)
