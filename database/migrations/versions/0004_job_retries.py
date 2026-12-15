"""Job retries, failure history and the dead-letter queue.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-14

Existing jobs get max_attempts = 1 (they were submitted when failures were
final) and no dead-letter flag.

The status CHECK gains 'retrying'. Batch mode alters the constraint in place on
PostgreSQL and rebuilds the table on SQLite, which can't alter constraints.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = '0004'
down_revision: Union[str, Sequence[str], None] = '0003'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

OLD = "status IN ('pending', 'running', 'completed', 'failed')"
NEW = "status IN ('pending', 'running', 'retrying', 'completed', 'failed')"


def _replace_status_check(condition: str) -> None:
    with op.batch_alter_table('jobs') as batch:
        batch.drop_constraint(op.f('ck_jobs_status_valid'), type_='check')
        batch.create_check_constraint(op.f('ck_jobs_status_valid'), condition)


def upgrade() -> None:
    """Upgrade schema."""
    _replace_status_check(NEW)
    op.add_column('jobs', sa.Column('failures', sa.Integer(), server_default=sa.text('0'), nullable=False))
    op.add_column('jobs', sa.Column('max_attempts', sa.Integer(), server_default=sa.text('1'), nullable=False))
    op.add_column('jobs', sa.Column('next_attempt_at', sa.DateTime(timezone=True), nullable=True))
    op.add_column('jobs', sa.Column('dead_lettered_at', sa.DateTime(timezone=True), nullable=True))
    op.add_column('jobs', sa.Column('requeues', sa.Integer(), server_default=sa.text('0'), nullable=False))
    op.create_index(
        'ix_jobs_dead_letters', 'jobs', ['id'], unique=False,
        postgresql_where=sa.text('dead_lettered_at IS NOT NULL'),
        sqlite_where=sa.text('dead_lettered_at IS NOT NULL'),
    )
    op.create_table('job_failures',
    sa.Column('id', sa.BigInteger().with_variant(sa.Integer(), 'sqlite'), autoincrement=True, nullable=False),
    sa.Column('job_id', sa.String(length=32), nullable=False),
    sa.Column('round', sa.Integer(), nullable=False),
    sa.Column('attempt', sa.Integer(), nullable=False),
    sa.Column('worker', sa.String(length=128), nullable=True),
    sa.Column('kind', sa.String(length=16), nullable=False),
    sa.Column('type', sa.String(length=200), nullable=False),
    sa.Column('message', sa.String(length=1000), nullable=False),
    sa.Column('traceback', sa.String(length=4000), nullable=True),
    sa.Column('occurred_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('retry_at', sa.DateTime(timezone=True), nullable=True),
    sa.ForeignKeyConstraint(['job_id'], ['jobs.id'], name=op.f('fk_job_failures_job_id_jobs'), ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_job_failures'))
    )
    op.create_index('ix_job_failures_job_id_id', 'job_failures', ['job_id', 'id'], unique=False)


def downgrade() -> None:
    """Downgrade schema. Jobs waiting for a retry become failed (the old schema has no such state)."""
    op.drop_index('ix_job_failures_job_id_id', table_name='job_failures')
    op.drop_table('job_failures')
    op.execute("UPDATE jobs SET status = 'failed' WHERE status = 'retrying'")
    op.drop_index('ix_jobs_dead_letters', table_name='jobs')
    for column in ('requeues', 'dead_lettered_at', 'next_attempt_at', 'max_attempts', 'failures'):
        op.drop_column('jobs', column)
    _replace_status_check(OLD)
