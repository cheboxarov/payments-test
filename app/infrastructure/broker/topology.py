from faststream.rabbit import ExchangeType, RabbitExchange, RabbitQueue


PAYMENTS_EXCHANGE = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
PAYMENTS_NEW_QUEUE = RabbitQueue("payments.new", durable=True, routing_key="payments.new")
PAYMENTS_RETRY_1_QUEUE = RabbitQueue(
    "payments.new.retry.1",
    durable=True,
    routing_key="payments.new.retry.1",
    arguments={
        "x-message-ttl": 1000,
        "x-dead-letter-exchange": "payments",
        "x-dead-letter-routing-key": "payments.new",
    },
)
PAYMENTS_RETRY_2_QUEUE = RabbitQueue(
    "payments.new.retry.2",
    durable=True,
    routing_key="payments.new.retry.2",
    arguments={
        "x-message-ttl": 2000,
        "x-dead-letter-exchange": "payments",
        "x-dead-letter-routing-key": "payments.new",
    },
)
PAYMENTS_RETRY_3_QUEUE = RabbitQueue(
    "payments.new.retry.3",
    durable=True,
    routing_key="payments.new.retry.3",
    arguments={
        "x-message-ttl": 4000,
        "x-dead-letter-exchange": "payments",
        "x-dead-letter-routing-key": "payments.new",
    },
)
PAYMENTS_DLQ = RabbitQueue("payments.new.dlq", durable=True, routing_key="payments.new.dlq")
