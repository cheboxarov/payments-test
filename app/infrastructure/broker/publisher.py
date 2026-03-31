import asyncio
import json

import aio_pika
from aio_pika.abc import AbstractRobustConnection
from faststream.rabbit import RabbitExchange


class BrokerPublisher:
    def __init__(self, rabbit_url: str, exchange: RabbitExchange) -> None:
        self._rabbit_url = rabbit_url
        self._exchange_name = exchange.name
        self._exchange_type = aio_pika.ExchangeType(exchange.type.value)
        self._exchange_durable = exchange.durable
        self._connection: AbstractRobustConnection | None = None
        self._connection_lock = asyncio.Lock()

    async def publish(self, routing_key: str, payload: dict[str, object]) -> None:
        connection = await self._get_connection()
        channel = await connection.channel(publisher_confirms=True)
        try:
            exchange = await channel.declare_exchange(
                self._exchange_name,
                type=self._exchange_type,
                durable=self._exchange_durable,
            )
            message = aio_pika.Message(
                body=json.dumps(payload).encode(),
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            )
            await exchange.publish(message, routing_key=routing_key, mandatory=True)
        finally:
            await channel.close()

    async def close(self) -> None:
        if self._connection is None or self._connection.is_closed:
            return
        await self._connection.close()
        self._connection = None

    async def _get_connection(self) -> AbstractRobustConnection:
        if self._connection is not None and not self._connection.is_closed:
            return self._connection
        async with self._connection_lock:
            if self._connection is None or self._connection.is_closed:
                self._connection = await aio_pika.connect_robust(self._rabbit_url)
            return self._connection
