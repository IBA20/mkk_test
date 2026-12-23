"""Топология RabbitMQ, общая для relay и consumer.

payments (direct) -> payments.new -> consumer
consumer --ошибка--> payments.retry.N (TTL) --dead-letter--> payments -> payments.new
consumer --попытки исчерпаны / reject--> payments.dlx -> payments.dlq
"""

from faststream.rabbit import (
    Channel,
    ExchangeType,
    QueueType,
    RabbitBroker,
    RabbitExchange,
    RabbitQueue,
)

from app.config import settings

ROUTING_KEY = 'payments.new'
DLQ_NAME = 'payments.dlq'

exchange = RabbitExchange('payments', type=ExchangeType.DIRECT, durable=True)
dlx = RabbitExchange('payments.dlx', type=ExchangeType.DIRECT, durable=True)

new_queue = RabbitQueue(
    ROUTING_KEY,
    queue_type=QueueType.QUORUM,  # только quorum-очередь считает повторные доставки
    durable=True,
    routing_key=ROUTING_KEY,
    arguments={
        'x-dead-letter-exchange': dlx.name,
        'x-dead-letter-routing-key': DLQ_NAME,
        'x-delivery-limit': settings.delivery_limit,
    },
)
dlq = RabbitQueue(DLQ_NAME, durable=True, routing_key=DLQ_NAME)


def retry_delay_ms(attempt: int) -> int:
    return int(settings.retry_base_delay * 2 ** (attempt - 1) * 1000)


def retry_queue(attempt: int) -> RabbitQueue:
    """Отдельная очередь на каждую задержку: так TTL не блокирует голову очереди.

    Задержка входит в имя намеренно: аргументы существующей очереди изменить нельзя,
    и при фиксированном имени смена задержки вызвала бы PRECONDITION_FAILED.
    Старые очереди после смены настроек удаляются вручную, когда опустеют.
    """
    delay = retry_delay_ms(attempt)
    return RabbitQueue(
        f'payments.retry.{delay}ms',
        durable=True,
        arguments={
            'x-message-ttl': delay,
            'x-dead-letter-exchange': exchange.name,
            'x-dead-letter-routing-key': ROUTING_KEY,
        },
    )


def make_broker() -> RabbitBroker:
    # publisher confirms + on_return_raises: публикация «в никуда» считается ошибкой
    return RabbitBroker(
        settings.rabbitmq_url,
        default_channel=Channel(prefetch_count=10, on_return_raises=True),
        graceful_timeout=20,
    )


async def declare_topology(broker: RabbitBroker) -> None:
    main_exchange = await broker.declare_exchange(exchange)
    dead_exchange = await broker.declare_exchange(dlx)
    await (await broker.declare_queue(new_queue)).bind(main_exchange, ROUTING_KEY)
    await (await broker.declare_queue(dlq)).bind(dead_exchange, DLQ_NAME)
    for attempt in range(1, settings.max_attempts):
        await broker.declare_queue(retry_queue(attempt))
