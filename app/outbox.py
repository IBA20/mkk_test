"""Outbox relay: доставка at-least-once из таблицы outbox в RabbitMQ."""

import asyncio
import logging

from faststream.rabbit import RabbitBroker
from sqlalchemy import func, select

from app.config import settings
from app.db import Session
from app.messaging import declare_topology, exchange, make_broker
from app.models import OutboxEvent

logger = logging.getLogger(__name__)


async def publish_batch(broker: RabbitBroker) -> int:
    async with Session.begin() as session:
        # SKIP LOCKED позволяет безопасно запускать несколько экземпляров API
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.created_at)
                .limit(settings.outbox_batch_size)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for event in events:
            await broker.publish(
                event.payload,
                exchange=exchange,
                routing_key=event.routing_key,
                message_id=str(event.id),
                persist=True,
                mandatory=True,
                timeout=5,
            )
            # отметка ставится только после подтверждения брокера
            event.published_at = func.now()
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
