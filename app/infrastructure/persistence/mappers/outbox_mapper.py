from app.domain.payments.models import OutboxEvent
from app.infrastructure.persistence.models.outbox import OutboxModel


class OutboxMapper:
    @staticmethod
    def to_model(event: OutboxEvent) -> OutboxModel:
        return OutboxModel(
            id=event.id,
            aggregate_type=event.aggregate_type,
            aggregate_id=event.aggregate_id,
            event_type=event.event_type,
            routing_key=event.routing_key,
            payload=event.payload,
            status=event.status,
            attempts=event.attempts,
            available_at=event.available_at,
            last_error=event.last_error,
            created_at=event.created_at,
            published_at=event.published_at,
        )

    @staticmethod
    def to_domain(model: OutboxModel) -> OutboxEvent:
        return OutboxEvent(
            id=model.id,
            aggregate_id=model.aggregate_id,
            aggregate_type=model.aggregate_type,
            event_type=model.event_type,
            routing_key=model.routing_key,
            payload=dict(model.payload),
            status=model.status,
            attempts=model.attempts,
            available_at=model.available_at,
            created_at=model.created_at,
            published_at=model.published_at,
            last_error=model.last_error,
        )
