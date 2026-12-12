"""Analytics columns on api_usage, and the audit_log table.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-11

* api_usage gains endpoint, error_code, request_id and correlation_id. All
  nullable: adding a nullable column without a default is a metadata-only
  change in PostgreSQL (no table rewrite, no long lock), and rows recorded
  before this migration simply have no value.
* Two indexes: correlation_id lookups, and a partial index covering only
  server errors (status >= 500).
* audit_log: append-only, no foreign keys (see database/models.py).

On a large, busy api_usage table, the indexes should be created with
CREATE INDEX CONCURRENTLY (outside a transaction) to avoid blocking inserts;
a plain CREATE INDEX is used here because the table is new and small.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = '0002'
down_revision: Union[str, Sequence[str], None] = '0001'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column('api_usage', sa.Column('endpoint', sa.String(length=256), nullable=True))
    op.add_column('api_usage', sa.Column('error_code', sa.String(length=40), nullable=True))
    op.add_column('api_usage', sa.Column('request_id', sa.String(length=32), nullable=True))
    op.add_column('api_usage', sa.Column('correlation_id', sa.String(length=128), nullable=True))
    op.create_index('ix_api_usage_correlation_id', 'api_usage', ['correlation_id'], unique=False)
    op.create_index(
        'ix_api_usage_server_errors', 'api_usage', ['occurred_at'], unique=False,
        postgresql_where=sa.text('status_code >= 500'), sqlite_where=sa.text('status_code >= 500'),
    )

    op.create_table('audit_log',
    sa.Column('id', sa.BigInteger().with_variant(sa.Integer(), 'sqlite'), autoincrement=True, nullable=False),
    sa.Column('occurred_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('action', sa.String(length=64), nullable=False),
    sa.Column('outcome', sa.String(length=16), nullable=False),
    sa.Column('actor_user_id', sa.Uuid(), nullable=True),
    sa.Column('actor_username', sa.String(length=64), nullable=True),
    sa.Column('actor_api_key_id', sa.String(length=12), nullable=True),
    sa.Column('target_type', sa.String(length=32), nullable=True),
    sa.Column('target_id', sa.String(length=128), nullable=True),
    sa.Column('details', sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), 'postgresql'), nullable=True),
    sa.Column('client_ip', sa.String(length=64), nullable=True),
    sa.Column('request_id', sa.String(length=32), nullable=True),
    sa.Column('correlation_id', sa.String(length=128), nullable=True),
    sa.CheckConstraint("outcome IN ('success', 'failure', 'denied')", name=op.f('ck_audit_log_outcome_valid')),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_audit_log'))
    )
    op.create_index('ix_audit_log_occurred_at', 'audit_log', ['occurred_at'], unique=False)
    op.create_index('ix_audit_log_actor_user_id_occurred_at', 'audit_log', ['actor_user_id', 'occurred_at'], unique=False)
    op.create_index('ix_audit_log_action_occurred_at', 'audit_log', ['action', 'occurred_at'], unique=False)
    op.create_index('ix_audit_log_target_type_target_id', 'audit_log', ['target_type', 'target_id'], unique=False)


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index('ix_audit_log_target_type_target_id', table_name='audit_log')
    op.drop_index('ix_audit_log_action_occurred_at', table_name='audit_log')
    op.drop_index('ix_audit_log_actor_user_id_occurred_at', table_name='audit_log')
    op.drop_index('ix_audit_log_occurred_at', table_name='audit_log')
    op.drop_table('audit_log')
    op.drop_index('ix_api_usage_server_errors', table_name='api_usage')
    op.drop_index('ix_api_usage_correlation_id', table_name='api_usage')
    # batch mode: SQLite can't drop columns from a table with constraints in place.
    with op.batch_alter_table('api_usage') as batch:
        batch.drop_column('correlation_id')
        batch.drop_column('request_id')
        batch.drop_column('error_code')
        batch.drop_column('endpoint')
