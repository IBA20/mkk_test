"""payments and outbox"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = '0001'
down_revision = None


def timestamp(name: str, *, now: bool = False) -> sa.Column:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        nullable=not now,
        server_default=sa.func.now() if now else None,
    )


def upgrade() -> None:
    op.create_table(
        'payments',
        sa.Column('id', sa.Uuid, primary_key=True),
        sa.Column('amount', sa.Numeric(18, 2), nullable=False),
        sa.Column('currency', sa.Enum('RUB', 'USD', 'EUR', name='currency'), nullable=False),
        sa.Column('description', sa.String(1000), nullable=False),
        sa.Column('metadata', postgresql.JSONB, nullable=False),
        sa.Column(
            'status',
            sa.Enum('pending', 'succeeded', 'failed', name='payment_status'),
            nullable=False,
        ),
        sa.Column('idempotency_key', sa.String(255), nullable=False, unique=True),
        sa.Column('request_hash', sa.String(64), nullable=False),
        sa.Column('webhook_url', sa.String(2083), nullable=False),
        timestamp('created_at', now=True),
        timestamp('processed_at'),
        timestamp('webhook_delivered_at'),
        sa.CheckConstraint('amount > 0', name='ck_payments_amount_positive'),
    )
    op.create_table(
        'outbox',
        sa.Column('id', sa.Uuid, primary_key=True),
        sa.Column('routing_key', sa.String(255), nullable=False),
        sa.Column('payload', postgresql.JSONB, nullable=False),
        timestamp('created_at', now=True),
        timestamp('published_at'),
    )
    op.create_index(
        'ix_outbox_unpublished',
        'outbox',
        ['created_at'],
        postgresql_where=sa.text('published_at IS NULL'),
    )


def downgrade() -> None:
    op.drop_table('outbox')
    op.drop_table('payments')
    sa.Enum(name='currency').drop(op.get_bind())
    sa.Enum(name='payment_status').drop(op.get_bind())
