from app.domain.payments.enums import Currency, PaymentStatus
from app.domain.payments.models import Payment
from app.infrastructure.persistence.models.payment import PaymentModel


class PaymentMapper:
    @staticmethod
    def to_domain(model: PaymentModel) -> Payment:
        return Payment(
            id=model.id,
            amount=model.amount,
            currency=Currency(model.currency),
            description=model.description,
            metadata=dict(model.metadata_json),
            status=PaymentStatus(model.status),
            idempotency_key=model.idempotency_key,
            request_fingerprint=model.request_fingerprint,
            webhook_url=model.webhook_url,
            created_at=model.created_at,
            updated_at=model.updated_at,
            gateway_attempted_at=model.gateway_attempted_at,
            processed_at=model.processed_at,
            webhook_status=model.webhook_status,
            webhook_attempts=model.webhook_attempts,
            webhook_delivered_at=model.webhook_delivered_at,
            webhook_last_error=model.webhook_last_error,
        )

    @staticmethod
    def to_model(payment: Payment) -> PaymentModel:
        return PaymentModel(
            id=payment.id,
            amount=payment.amount,
            currency=payment.currency.value,
            description=payment.description,
            metadata_json=payment.metadata,
            status=payment.status.value,
            idempotency_key=payment.idempotency_key,
            request_fingerprint=payment.request_fingerprint,
            webhook_url=payment.webhook_url,
            gateway_attempted_at=payment.gateway_attempted_at,
            processed_at=payment.processed_at,
            webhook_status=payment.webhook_status,
            webhook_attempts=payment.webhook_attempts,
            webhook_delivered_at=payment.webhook_delivered_at,
            webhook_last_error=payment.webhook_last_error,
            created_at=payment.created_at,
            updated_at=payment.updated_at,
        )

    @staticmethod
    def apply_to_model(payment: Payment, model: PaymentModel) -> None:
        model.amount = payment.amount
        model.currency = payment.currency.value
        model.description = payment.description
        model.metadata_json = payment.metadata
        model.status = payment.status.value
        model.idempotency_key = payment.idempotency_key
        model.request_fingerprint = payment.request_fingerprint
        model.webhook_url = payment.webhook_url
        model.gateway_attempted_at = payment.gateway_attempted_at
        model.processed_at = payment.processed_at
        model.webhook_status = payment.webhook_status
        model.webhook_attempts = payment.webhook_attempts
        model.webhook_delivered_at = payment.webhook_delivered_at
        model.webhook_last_error = payment.webhook_last_error
        model.created_at = payment.created_at
        model.updated_at = payment.updated_at
