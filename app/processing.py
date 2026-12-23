"""Бизнес-логика обработки платежа. Безопасна при повторной доставке сообщения."""

import asyncio
import random
import uuid

import httpx
from sqlalchemy import func, update

from app.config import settings
from app.db import Session
from app.models import Payment, PaymentStatus


async def call_gateway() -> PaymentStatus:
    """Эмуляция шлюза. Отказ (10%) — это результат платежа, а не технический сбой."""
    await asyncio.sleep(random.uniform(settings.gateway_min_delay, settings.gateway_max_delay))
    ok = random.random() < settings.gateway_success_rate
    return PaymentStatus.SUCCEEDED if ok else PaymentStatus.FAILED


async def process_payment(payment_id: uuid.UUID, http: httpx.AsyncClient) -> None:
    async with Session() as session:
        payment = await session.get(Payment, payment_id)
    if payment is None:
        raise LookupError(f'Payment {payment_id} not found')

    if payment.status == PaymentStatus.PENDING:
        status = await call_gateway()  # транзакция на время вызова не держится
        async with Session.begin() as session:
            # compare-and-set: финальный статус не перезаписывается дублем сообщения
            await session.execute(
                update(Payment)
                .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
                .values(status=status, processed_at=func.now())
            )
        async with Session() as session:
            payment = await session.get_one(Payment, payment_id)

    if payment.webhook_delivered_at is None:
        await send_webhook(payment, http)


async def send_webhook(payment: Payment, http: httpx.AsyncClient) -> None:
    response = await http.post(
        payment.webhook_url,
        json={
            'payment_id': str(payment.id),
            'status': payment.status.value,
            'amount': str(payment.amount),
            'currency': payment.currency.value,
            'metadata': payment.meta,
            'processed_at': payment.processed_at.isoformat(),
        },
    )
    response.raise_for_status()  # любой не-2xx (включая редирект) — повод повторить
    async with Session.begin() as session:
        await session.execute(update(Payment).where(Payment.id == payment.id).values(webhook_delivered_at=func.now()))
