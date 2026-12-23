import asyncio
import contextlib
import json
import logging
import uuid
from collections.abc import AsyncIterator

import httpx
from faststream import AckPolicy, FastStream
from faststream.rabbit import RabbitMessage

from app.config import settings
from app.db import engine
from app.messaging import (
    DLQ_NAME,
    declare_topology,
    dlx,
    exchange,
    make_broker,
    new_queue,
    retry_queue,
)
from app.processing import process_payment

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
logger = logging.getLogger('consumer')

ATTEMPT_HEADER = 'x-attempt'

broker = make_broker()
http_client = httpx.AsyncClient(timeout=settings.webhook_timeout)


@contextlib.asynccontextmanager
async def lifespan() -> AsyncIterator[None]:
    await broker.connect()
    await declare_topology(broker)
    try:
        yield
    finally:
        await http_client.aclose()
        await engine.dispose()


app = FastStream(broker, lifespan=lifespan)


@broker.subscriber(new_queue, exchange, ack_policy=AckPolicy.MANUAL)
async def handle_payment(message: RabbitMessage) -> None:
    try:
        payment_id = uuid.UUID(json.loads(message.body)['payment_id'])
        attempt = int(message.headers.get(ATTEMPT_HEADER, 1))
    except (ValueError, KeyError, TypeError, AttributeError):
        logger.error('Malformed message, sending to DLQ: %r', message.body[:200])
        await message.reject()  # уйдёт в DLQ через x-dead-letter-exchange
        return

    try:
        await process_payment(payment_id, http_client)
    except Exception as exc:
        logger.warning('Payment %s: attempt %s failed: %r', payment_id, attempt, exc)
        try:
            await reschedule(payment_id, attempt, exc)
        except Exception:
            logger.exception('Cannot reschedule payment %s, requeueing', payment_id)
            await asyncio.sleep(1)  # не сжигать лимит доставок мгновенно
            await message.nack(requeue=True)
            return
    await message.ack()  # только после обработки или надёжной переотправки


async def reschedule(payment_id: uuid.UUID, attempt: int, error: Exception) -> None:
    body = {'payment_id': str(payment_id)}
    if attempt < settings.max_attempts:
        await broker.publish(
            body,
            queue=retry_queue(attempt),
            headers={ATTEMPT_HEADER: attempt + 1},
            persist=True,
            timeout=5,
        )
    else:
        logger.error('Payment %s: attempts exhausted, sending to DLQ', payment_id)
        await broker.publish(
            body,
            exchange=dlx,
            routing_key=DLQ_NAME,
            headers={ATTEMPT_HEADER: attempt, 'x-error': repr(error)[:500]},
            persist=True,
            timeout=5,
        )
