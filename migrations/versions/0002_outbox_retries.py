"""outbox lease and retries, metadata server default"""

import sqlalchemy as sa
from alembic import op

revision = '0002'
down_revision = '0001'

UNPUBLISHED = 'ix_outbox_unpublished'


def upgrade() -> None:
    tz = sa.DateTime(timezone=True)
    op.add_column('outbox', sa.Column('available_at', tz, nullable=False, server_default=sa.func.now()))
    op.add_column('outbox', sa.Column('attempts', sa.Integer, nullable=False, server_default=sa.text('0')))
    op.add_column('outbox', sa.Column('failed_at', tz))
    op.add_column('outbox', sa.Column('last_error', sa.Text))
    op.drop_index(UNPUBLISHED, 'outbox')
    op.create_index(
        UNPUBLISHED,
        'outbox',
        ['available_at'],
        postgresql_where=sa.text('published_at IS NULL AND failed_at IS NULL'),
    )
    op.alter_column('payments', 'metadata', server_default=sa.text("'{}'::jsonb"))


def downgrade() -> None:
    op.alter_column('payments', 'metadata', server_default=None)
    op.drop_index(UNPUBLISHED, 'outbox')
    for column in ('last_error', 'failed_at', 'attempts', 'available_at'):
        op.drop_column('outbox', column)
    op.create_index(UNPUBLISHED, 'outbox', ['created_at'], postgresql_where=sa.text('published_at IS NULL'))
