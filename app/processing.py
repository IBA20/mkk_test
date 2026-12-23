"""Бизнес-логика обработки платежа. Безопасна при повторной доставке сообщения."""

import asyncio
import random
import uuid

import httpx
from sqlalchemy import func, update

from app.config import mock_gateway
from app.db import Session
from app.models import Payment, PaymentStatus


class GatewayOutcomeUnknown(Exception):
    """Шлюз уже вызывали (или вызывают прямо сейчас), а результата в БД нет."""


async def call_gateway() -> PaymentStatus:
    """Эмуляция шлюза. Отказ (10%) — это результат платежа, а не технический сбой."""
    await asyncio.sleep(random.uniform(mock_gateway.min_delay, mock_gateway.max_delay))
    ok = random.random() < mock_gateway.success_rate
    return PaymentStatus.SUCCEEDED if ok else PaymentStatus.FAILED


async def process_payment(payment_id: uuid.UUID, http: httpx.AsyncClient) -> None:
    async with Session() as session:
        payment = await session.get(Payment, payment_id)
    if payment is None:
        raise LookupError(f'Payment {payment_id} not found')

    if payment.status == PaymentStatus.PENDING:
        payment = await charge(payment_id)

    if payment.webhook_delivered_at is None:
        await send_webhook(payment, http)


async def charge(payment_id: uuid.UUID) -> Payment:
    """Не более одного вызова шлюза на платёж, независимо от свойств самого шлюза."""
    # отметка фиксируется ДО вызова; из параллельных consumer её получит только один
    async with Session.begin() as session:
        claimed = await session.scalar(
            update(Payment)
            .where(
                Payment.id == payment_id,
                Payment.status == PaymentStatus.PENDING,
                Payment.gateway_started_at.is_(None),
            )
            .values(gateway_started_at=func.now())
            .returning(Payment.id)
        )
    if claimed is None:
        # если вызов ещё идёт, retry увидит результат; если нет — сообщение уйдёт в DLQ
        raise GatewayOutcomeUnknown(f'Payment {payment_id} needs reconciliation')

    # любое исключение здесь оставляет отметку: списание могло пройти
    status = await call_gateway()
    async with Session.begin() as session:
        await session.execute(
            update(Payment)
            .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
            .values(status=status, processed_at=func.now())
        )
    async with Session() as session:
        return await session.get_one(Payment, payment_id)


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
