"""gateway call marker"""

import sqlalchemy as sa
from alembic import op

revision = '0003'
down_revision = '0002'


def upgrade() -> None:
    op.add_column('payments', sa.Column('gateway_started_at', sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column('payments', 'gateway_started_at')
