from faststream.rabbit import Channel, ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.core.config import settings


PAYMENTS_EXCHANGE_NAME = "payments"
PAYMENTS_ROUTING_KEY = "payments.new"
PAYMENTS_QUEUE_NAME = "payments.new"

PAYMENTS_RETRY_EXCHANGE_NAME = "payments.retry"
PAYMENTS_RETRY_ROUTING_KEY = "payments.retry"
PAYMENTS_RETRY_QUEUE_NAME = "payments.retry"

PAYMENTS_DLX_NAME = "payments.dlx"
PAYMENTS_DLQ_ROUTING_KEY = "payments.dlq"
PAYMENTS_DLQ_NAME = "payments.dlq"

RETRY_TTL_MS = 2_000


payments_exchange = RabbitExchange(
    PAYMENTS_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)
retry_exchange = RabbitExchange(
    PAYMENTS_RETRY_EXCHANGE_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)
dlx_exchange = RabbitExchange(
    PAYMENTS_DLX_NAME,
    type=ExchangeType.DIRECT,
    durable=True,
)

payments_queue = RabbitQueue(
    PAYMENTS_QUEUE_NAME,
    routing_key=PAYMENTS_ROUTING_KEY,
    durable=True,
)
# Keep this queue bound so retries scheduled by earlier versions can drain.
retry_queue = RabbitQueue(
    PAYMENTS_RETRY_QUEUE_NAME,
    routing_key=PAYMENTS_RETRY_ROUTING_KEY,
    durable=True,
    arguments={
        "x-message-ttl": RETRY_TTL_MS,
        "x-dead-letter-exchange": PAYMENTS_EXCHANGE_NAME,
        "x-dead-letter-routing-key": PAYMENTS_ROUTING_KEY,
    },
)
dlq_queue = RabbitQueue(
    PAYMENTS_DLQ_NAME,
    routing_key=PAYMENTS_DLQ_ROUTING_KEY,
    durable=True,
)


def create_broker() -> RabbitBroker:
    return RabbitBroker(
        settings.rabbitmq_url,
        default_channel=Channel(publisher_confirms=True, on_return_raises=True),
    )


async def declare_payment_topology(broker: RabbitBroker) -> None:
    declared_payments_exchange = await broker.declare_exchange(payments_exchange)
    declared_retry_exchange = await broker.declare_exchange(retry_exchange)
    declared_dlx_exchange = await broker.declare_exchange(dlx_exchange)

    declared_payments_queue = await broker.declare_queue(payments_queue)
    await declared_payments_queue.bind(
        declared_payments_exchange,
        routing_key=PAYMENTS_ROUTING_KEY,
    )

    declared_retry_queue = await broker.declare_queue(retry_queue)
    await declared_retry_queue.bind(
        declared_retry_exchange,
        routing_key=PAYMENTS_RETRY_ROUTING_KEY,
    )

    declared_dlq_queue = await broker.declare_queue(dlq_queue)
    await declared_dlq_queue.bind(
        declared_dlx_exchange,
        routing_key=PAYMENTS_DLQ_ROUTING_KEY,
    )
