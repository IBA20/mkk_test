import hashlib
import json
import uuid
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.messaging import ROUTING_KEY
from app.models import OutboxEvent, Payment
from app.schemas import PaymentCreate


class IdempotencyConflict(Exception):
    """Ключ идемпотентности уже использован с другим телом запроса."""


def request_hash(data: PaymentCreate) -> str:
    body = data.model_dump(mode='json')
    body['amount'] = str(data.amount.quantize(Decimal('0.01')))  # 10.5 == 10.50
    canonical = json.dumps(body, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_payment(session: AsyncSession, data: PaymentCreate, key: str) -> Payment:
    """Атомарно создаёт платёж и событие outbox либо возвращает ранее созданный платёж."""
    digest = request_hash(data)
    async with session.begin():
        # ON CONFLICT защищает от гонки параллельных запросов с одним ключом
        payment = await session.scalar(
            insert(Payment)
            .values(
                id=uuid.uuid4(),
                amount=data.amount,
                currency=data.currency,
                description=data.description,
                meta=data.metadata,
                idempotency_key=key,
                request_hash=digest,
                webhook_url=str(data.webhook_url),
            )
            .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
            .returning(Payment)
        )
        if payment is not None:
            session.add(OutboxEvent(routing_key=ROUTING_KEY, payload={'payment_id': str(payment.id)}))
            return payment

        existing = await session.scalar(select(Payment).where(Payment.idempotency_key == key))
        if existing is None:
            raise RuntimeError('Idempotency conflict, but the payment was not found')
        if existing.request_hash != digest:
            raise IdempotencyConflict
        return existing
