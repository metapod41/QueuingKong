"""Scheduled jobs, recurring schedules and cancellation.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-15

On SQLite, changing a CHECK rebuilds the jobs table, and dropping the old copy
would delete job_failures through its ON DELETE CASCADE. The rows are set aside
and put back (PostgreSQL alters the table in place and needs none of this).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = '0005'
down_revision: Union[str, Sequence[str], None] = '0004'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

JSON = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), 'postgresql')
OLD = "status IN ('pending', 'running', 'retrying', 'completed', 'failed')"
NEW = "status IN ('scheduled', 'pending', 'running', 'retrying', 'completed', 'failed', 'cancelled')"


def _keep_failures() -> bool:
    if op.get_bind().dialect.name != 'sqlite':
        return False
    op.execute("CREATE TEMPORARY TABLE kept_failures AS SELECT * FROM job_failures")
    return True


def _restore_failures() -> None:
    op.execute("DELETE FROM job_failures")
    op.execute("INSERT INTO job_failures SELECT * FROM kept_failures")
    op.execute("DROP TABLE kept_failures")


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table('schedules',
    sa.Column('id', sa.String(length=32), nullable=False),
    sa.Column('name', sa.String(length=100), nullable=False),
    sa.Column('task', sa.String(length=100), nullable=False),
    sa.Column('queue', sa.String(length=48), nullable=False),
    sa.Column('priority', sa.String(length=8), nullable=False),
    sa.Column('payload', JSON, nullable=False),
    sa.Column('cron', sa.String(length=200), nullable=True),
    sa.Column('interval_seconds', sa.Integer(), nullable=True),
    sa.Column('timezone', sa.String(length=64), nullable=False),
    sa.Column('start_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('end_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('misfire_policy', sa.String(length=16), nullable=False),
    sa.Column('allow_overlap', sa.Boolean(), nullable=False),
    sa.Column('enabled', sa.Boolean(), nullable=False),
    sa.Column('next_run_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('owner_id', sa.Uuid(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('last_run_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('last_job_id', sa.String(length=32), nullable=True),
    sa.Column('runs', sa.Integer(), server_default=sa.text('0'), nullable=False),
    sa.Column('missed', sa.Integer(), server_default=sa.text('0'), nullable=False),
    sa.Column('skipped', sa.Integer(), server_default=sa.text('0'), nullable=False),
    sa.Column('last_error', sa.String(length=500), nullable=True),
    sa.CheckConstraint('(cron IS NULL) <> (interval_seconds IS NULL)', name=op.f('ck_schedules_one_trigger')),
    sa.CheckConstraint('interval_seconds IS NULL OR interval_seconds > 0', name=op.f('ck_schedules_interval_positive')),
    sa.CheckConstraint("priority IN ('high', 'normal', 'low')", name=op.f('ck_schedules_priority_valid')),
    sa.CheckConstraint("misfire_policy IN ('run_once', 'skip', 'run_all')", name=op.f('ck_schedules_misfire_policy_valid')),
    sa.ForeignKeyConstraint(['owner_id'], ['users.id'], name=op.f('fk_schedules_owner_id_users'), ondelete='SET NULL'),
    sa.PrimaryKeyConstraint('id', name=op.f('pk_schedules'))
    )
    op.create_index('uq_schedules_owner_id_name', 'schedules', ['owner_id', 'name'], unique=True)
    op.create_index(
        'ix_schedules_due', 'schedules', ['next_run_at'], unique=False,
        postgresql_where=sa.text('enabled'), sqlite_where=sa.text('enabled'),
    )

    kept = _keep_failures()
    with op.batch_alter_table('jobs') as batch:
        batch.drop_constraint(op.f('ck_jobs_status_valid'), type_='check')
        batch.create_check_constraint(op.f('ck_jobs_status_valid'), NEW)
        batch.add_column(sa.Column('scheduled_for', sa.DateTime(timezone=True), nullable=True))
        batch.add_column(sa.Column('schedule_id', sa.String(length=32), nullable=True))
        batch.add_column(sa.Column('cancel_requested_at', sa.DateTime(timezone=True), nullable=True))
        batch.create_foreign_key(
            op.f('fk_jobs_schedule_id_schedules'), 'schedules', ['schedule_id'], ['id'], ondelete='SET NULL'
        )
    if kept:
        _restore_failures()
    op.create_index(
        'ix_jobs_due', 'jobs', ['scheduled_for', 'id'], unique=False,
        postgresql_where=sa.text("status = 'scheduled'"), sqlite_where=sa.text("status = 'scheduled'"),
    )
    op.create_index(
        'uq_jobs_schedule_occurrence', 'jobs', ['schedule_id', 'scheduled_for'], unique=True,
        postgresql_where=sa.text('schedule_id IS NOT NULL'), sqlite_where=sa.text('schedule_id IS NOT NULL'),
    )


def downgrade() -> None:
    """Downgrade schema. Scheduled and cancelled jobs become failed; schedules are lost."""
    op.drop_index('uq_jobs_schedule_occurrence', table_name='jobs')
    op.drop_index('ix_jobs_due', table_name='jobs')
    op.execute("UPDATE jobs SET status = 'failed' WHERE status IN ('scheduled', 'cancelled')")
    kept = _keep_failures()
    with op.batch_alter_table('jobs') as batch:
        batch.drop_constraint(op.f('fk_jobs_schedule_id_schedules'), type_='foreignkey')
        batch.drop_constraint(op.f('ck_jobs_status_valid'), type_='check')
        batch.create_check_constraint(op.f('ck_jobs_status_valid'), OLD)
        for column in ('cancel_requested_at', 'schedule_id', 'scheduled_for'):
            batch.drop_column(column)
    if kept:
        _restore_failures()
    op.drop_table('schedules')
