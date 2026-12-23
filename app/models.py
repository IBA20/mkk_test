import uuid
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, Enum, Index, Numeric, String, Text, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Currency(StrEnum):
    RUB = 'RUB'
    USD = 'USD'
    EUR = 'EUR'


class PaymentStatus(StrEnum):
    PENDING = 'pending'
    SUCCEEDED = 'succeeded'
    FAILED = 'failed'


class Base(DeclarativeBase):
    type_annotation_map = {datetime: DateTime(timezone=True), dict[str, Any]: JSONB}


def _enum(cls: type[StrEnum], name: str) -> Enum:
    return Enum(cls, name=name, values_callable=lambda e: [m.value for m in e])


class Payment(Base):
    __tablename__ = 'payments'
    __table_args__ = (CheckConstraint('amount > 0', name='ck_payments_amount_positive'),)

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2))
    currency: Mapped[Currency] = mapped_column(_enum(Currency, 'currency'))
    description: Mapped[str] = mapped_column(String(1000))
    # имя `metadata` занято SQLAlchemy, поэтому атрибут называется `meta`
    meta: Mapped[dict[str, Any]] = mapped_column('metadata', default=dict, server_default=text("'{}'::jsonb"))
    status: Mapped[PaymentStatus] = mapped_column(_enum(PaymentStatus, 'payment_status'), default=PaymentStatus.PENDING)
    idempotency_key: Mapped[str] = mapped_column(String(255), unique=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    webhook_url: Mapped[str] = mapped_column(String(2083))
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    gateway_started_at: Mapped[datetime | None]
    processed_at: Mapped[datetime | None]
    webhook_delivered_at: Mapped[datetime | None]


class OutboxEvent(Base):
    __tablename__ = 'outbox'
    __table_args__ = (
        Index(
            'ix_outbox_unpublished',
            'available_at',
            postgresql_where=text('published_at IS NULL AND failed_at IS NULL'),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    routing_key: Mapped[str] = mapped_column(String(255))
    payload: Mapped[dict[str, Any]]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    published_at: Mapped[datetime | None]
    # не раньше этого времени событие можно взять: и аренда relay, и backoff
    available_at: Mapped[datetime] = mapped_column(server_default=func.now())
    attempts: Mapped[int] = mapped_column(default=0, server_default=text('0'))
    failed_at: Mapped[datetime | None]
    last_error: Mapped[str | None] = mapped_column(Text)
