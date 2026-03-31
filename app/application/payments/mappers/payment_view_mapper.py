from app.application.payments.dtos import PaymentView
from app.domain.payments.models import Payment


class PaymentViewMapper:
    @staticmethod
    def to_dto(payment: Payment) -> PaymentView:
        return PaymentView(
            payment_id=payment.id,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            status=payment.status,
            webhook_url=payment.webhook_url,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
