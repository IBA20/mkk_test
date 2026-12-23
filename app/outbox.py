"""Outbox relay: доставка at-least-once из таблицы outbox в RabbitMQ."""

import asyncio
import logging
import uuid
from datetime import timedelta
from typing import Any

from aio_pika.exceptions import ChannelPreconditionFailed, PublishError
from faststream.rabbit import RabbitBroker
from sqlalchemy import func, select, update

from app.config import settings
from app.db import Session
from app.messaging import declare_topology, exchange, make_broker
from app.models import OutboxEvent

logger = logging.getLogger(__name__)


# ошибки самого сообщения; всё остальное считается временным сбоем инфраструктуры
PERMANENT_ERRORS = (TypeError, ValueError, PublishError, ChannelPreconditionFailed)
RETRY_PAUSE = timedelta(seconds=2)


async def claim_batch() -> list[OutboxEvent]:
    """Короткая транзакция: взять события в аренду и освободить соединение."""
    async with Session.begin() as session:
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(
                    OutboxEvent.published_at.is_(None),
                    OutboxEvent.failed_at.is_(None),
                    OutboxEvent.available_at <= func.now(),
                )
                .order_by(OutboxEvent.created_at)
                .limit(settings.outbox_batch_size)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for event in events:
            # если relay упадёт, после окончания аренды событие возьмут снова
            event.available_at = func.now() + timedelta(seconds=settings.outbox_lease)
    return list(events)


async def save_outbox_events(ids: list[uuid.UUID], **values: Any) -> None:
    async with Session.begin() as session:
        await session.execute(update(OutboxEvent).where(OutboxEvent.id.in_(ids)).values(**values))


async def publish_batch(broker: RabbitBroker) -> int:
    events = await claim_batch()
    for index, event in enumerate(events):
        try:
            await broker.publish(
                event.payload,
                exchange=exchange,
                routing_key=event.routing_key,
                message_id=str(event.id),
                persist=True,
                mandatory=True,
                timeout=5,
            )
        except PERMANENT_ERRORS as exc:
            attempts = event.attempts + 1
            exhausted = attempts >= settings.max_attempts
            logger.error('Outbox event %s: attempt %s failed: %r', event.id, attempts, exc)
            await save_outbox_events(
                [event.id],
                attempts=attempts,
                last_error=repr(exc)[:1000],
                failed_at=func.now() if exhausted else None,
                available_at=func.now() + RETRY_PAUSE * 2**attempts,
            )
        except Exception:
            # брокер недоступен: попытки не расходуем, отпускаем остаток пачки
            await save_outbox_events([e.id for e in events[index:]], available_at=func.now() + RETRY_PAUSE)
            raise
        else:
            await save_outbox_events([event.id], published_at=func.now())
    return len(events)


async def run_relay() -> None:
    """Работает в фоне; недоступность RabbitMQ не мешает API принимать платежи."""
    broker = make_broker()
    ready = False
    try:
        while True:
            try:
                if not ready:
                    await broker.connect()
                    await declare_topology(broker)
                    ready = True
                if await publish_batch(broker) == settings.outbox_batch_size:
                    continue
            except Exception:
                logger.exception('Outbox relay error, will retry')
                await asyncio.sleep(2)
            await asyncio.sleep(settings.outbox_poll_interval)
    finally:
        await broker.stop()
