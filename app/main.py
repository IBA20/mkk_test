import asyncio
import contextlib
import logging
import secrets
import uuid
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Security
from fastapi.security import APIKeyHeader
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import Session, engine
from app.models import Payment
from app.outbox import run_relay
from app.schemas import PaymentAccepted, PaymentCreate, PaymentDetails
from app.services import IdempotencyConflict, create_payment

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')

api_key_header = APIKeyHeader(name='X-API-Key', auto_error=False)


def require_api_key(key: Annotated[str | None, Security(api_key_header)]) -> None:
    if key is None or not secrets.compare_digest(key.encode(), settings.api_key.get_secret_value().encode()):
        raise HTTPException(401, 'Invalid or missing API key')


async def get_session() -> AsyncIterator[AsyncSession]:
    async with Session() as session:
        yield session


SessionDep = Annotated[AsyncSession, Depends(get_session)]


@contextlib.asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    relay = asyncio.create_task(run_relay())
    yield
    relay.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await relay
    await engine.dispose()


app = FastAPI(
    title='Payment processing service',
    lifespan=lifespan,
)
payments = APIRouter(prefix='/api/v1/payments', dependencies=[Depends(require_api_key)])


@app.get('/health')
async def health() -> dict[str, str]:
    return {'status': 'ok'}


@app.get('/health/ready')
async def ready(session: SessionDep) -> dict[str, str]:
    # RabbitMQ не проверяется намеренно: без него API продолжает принимать платежи
    try:
        await session.execute(text('SELECT 1'))
    except Exception:
        raise HTTPException(503, 'Database unavailable') from None
    return {'status': 'ok'}


@payments.post('', status_code=202, response_model=PaymentAccepted)
async def post_payment(
    data: PaymentCreate,
    session: SessionDep,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
) -> PaymentAccepted:
    try:
        payment = await create_payment(session, data, idempotency_key)
    except IdempotencyConflict:
        raise HTTPException(409, 'Idempotency-Key reused with a different request body') from None
    return PaymentAccepted(payment_id=payment.id, status=payment.status, created_at=payment.created_at)


@payments.get('/{payment_id}', response_model=PaymentDetails)
async def get_payment(payment_id: uuid.UUID, session: SessionDep) -> PaymentDetails:
    payment = await session.get(Payment, payment_id)
    if payment is None:
        raise HTTPException(404, 'Payment not found')
    return PaymentDetails(
        payment_id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=payment.meta,
        status=payment.status,
        idempotency_key=payment.idempotency_key,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
        webhook_delivered_at=payment.webhook_delivered_at,
    )


app.include_router(payments)
