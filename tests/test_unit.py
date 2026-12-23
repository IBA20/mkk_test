import json
import uuid
from unittest.mock import AsyncMock

import pytest

from app import consumer
from app.messaging import retry_delay_ms
from app.schemas import PaymentCreate
from app.services import request_hash

BODY = {'currency': 'RUB', 'description': 'd', 'webhook_url': 'http://example.com/h'}


def test_hash_ignores_decimal_formatting():
    a = PaymentCreate(amount='10.5', **BODY)
    b = PaymentCreate(amount='10.50', **BODY)
    assert request_hash(a) == request_hash(b)


@pytest.mark.parametrize('amount', ['0', '-1', '1.001'])
def test_invalid_amount(amount):
    with pytest.raises(ValueError):
        PaymentCreate(amount=amount, **BODY)


def test_backoff_is_exponential():
    assert [retry_delay_ms(n) for n in (1, 2)] == [2000, 4000]


@pytest.mark.parametrize('attempt, to_dlq', [(1, False), (2, False), (3, True)])
async def test_retry_then_dlq(monkeypatch, attempt, to_dlq):
    publish = AsyncMock()
    monkeypatch.setattr(consumer.broker, 'publish', publish)
    monkeypatch.setattr(consumer, 'process_payment', AsyncMock(side_effect=RuntimeError))
    message = AsyncMock(
        body=json.dumps({'payment_id': str(uuid.uuid4())}).encode(),
        headers={'x-attempt': attempt},
    )

    await consumer.handle_payment(message)

    assert (publish.await_args.kwargs.get('exchange') is consumer.dlx) == to_dlq
    message.ack.assert_awaited_once()
