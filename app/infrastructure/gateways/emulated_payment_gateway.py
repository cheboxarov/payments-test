import asyncio
import random

from app.domain.payments.enums import PaymentStatus
from app.domain.payments.models import Payment


class EmulatedPaymentGateway:
    def __init__(
        self,
        random_source: random.Random,
        min_delay: int = 2,
        max_delay: int = 5,
    ) -> None:
        self._random = random_source
        self._min_delay = min_delay
        self._max_delay = max_delay

    async def process(self, payment: Payment) -> PaymentStatus:
        del payment
        await asyncio.sleep(self._random.randint(self._min_delay, self._max_delay))
        if self._random.random() < 0.9:
            return PaymentStatus.SUCCEEDED
        return PaymentStatus.FAILED
