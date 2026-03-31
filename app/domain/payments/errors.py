class PaymentNotFoundError(Exception):
    """Raised when a payment cannot be found."""


class IdempotencyConflictError(Exception):
    """Raised when an idempotency key is reused with a different payload."""
