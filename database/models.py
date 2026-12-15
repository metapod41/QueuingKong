"""ORM models: the gateway's persistent data.

    users 1---* user_roles          roles per user (composite primary key)
    users 1---* api_keys            keys owned by a user (deleted with the user)
    service_routes                  the service registry: promoted columns + JSON document
    gateway_config                  versioned key/value configuration entries
    api_usage  *---1 users          one row per proxied request (user/key kept nullable:
               *---1 api_keys       history survives deleted accounts and keys)
    audit_log                       append-only record of security-relevant actions
                                    (no foreign keys: nothing may rewrite it)
    jobs       *---1 users          background jobs and their lifecycle (Brick 11)
    job_failures *---1 jobs         every failed attempt of a job (Brick 13)
    schedules  1---* jobs           recurring schedules and the jobs they created (Brick 14)

Constraint names follow a fixed convention, so Alembic migrations can refer
to them by name, identically on every database.
"""

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    SmallInteger,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.types import Uuid

from database.types import BigIntPK, JSONDocument, UTCDateTime

NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, server_default=func.current_timestamp(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime, server_default=func.current_timestamp(), onupdate=func.now(), nullable=False
    )


class UserRow(TimestampMixin, Base):
    __tablename__ = "users"
    __table_args__ = (
        UniqueConstraint("username"),
        # Usernames are stored in canonical lowercase, so a plain unique index
        # gives case-insensitive uniqueness (no lower() index or citext needed).
        CheckConstraint("username = lower(username)", name="username_lowercase"),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    username: Mapped[str] = mapped_column(String(32), nullable=False)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    disabled: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))

    roles: Mapped[list["UserRoleRow"]] = relationship(
        back_populates="user", cascade="all, delete-orphan", lazy="selectin", passive_deletes=True
    )
    api_keys: Mapped[list["ApiKeyRow"]] = relationship(
        back_populates="owner", cascade="all, delete-orphan", passive_deletes=True
    )


class UserRoleRow(Base):
    __tablename__ = "user_roles"
    __table_args__ = (CheckConstraint("role IN ('admin', 'user')", name="role_known"),)

    user_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("users.id", ondelete="CASCADE"), primary_key=True
    )
    role: Mapped[str] = mapped_column(String(16), primary_key=True)

    user: Mapped[UserRow] = relationship(back_populates="roles")


class ApiKeyRow(Base):
    __tablename__ = "api_keys"
    __table_args__ = (
        CheckConstraint("length(secret_hash) = 64", name="secret_hash_sha256"),
        # "List my keys, oldest first" is the only multi-row query on this table.
        Index("ix_api_keys_owner_id_created_at", "owner_id", "created_at"),
    )

    key_id: Mapped[str] = mapped_column(String(12), primary_key=True)
    owner_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    secret_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    name: Mapped[str] = mapped_column(String(64), nullable=False)
    roles: Mapped[list[str]] = mapped_column(JSONDocument, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    revoked_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    last_used_at: Mapped[datetime | None] = mapped_column(UTCDateTime)

    owner: Mapped[UserRow] = relationship(back_populates="api_keys")


class ServiceRouteRow(TimestampMixin, Base):
    """A route: name and prefix as real columns (for constraints), the rest as a document.

    The full definition (instances, policies, cache, breaker, retry...) is a
    nested structure validated by Pydantic as a whole and always read and
    written whole, so it is stored as JSON. The two fields that need
    *database-enforced* uniqueness across gateway instances are promoted to
    columns.
    """

    __tablename__ = "service_routes"
    __table_args__ = (UniqueConstraint("prefix"),)

    name: Mapped[str] = mapped_column(String(64), primary_key=True)
    prefix: Mapped[str] = mapped_column(String(200), nullable=False)
    definition: Mapped[dict] = mapped_column(JSONDocument, nullable=False)


class GatewayConfigRow(Base):
    """Versioned configuration entries. ``revision`` increases on every change,
    which lets gateway instances detect changes cheaply (e.g. the registry)."""

    __tablename__ = "gateway_config"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[dict | list | str | int | None] = mapped_column(JSONDocument)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    updated_at: Mapped[datetime] = mapped_column(
        UTCDateTime, server_default=func.current_timestamp(), onupdate=func.now(), nullable=False
    )


class ApiUsageRow(Base):
    __tablename__ = "api_usage"
    __table_args__ = (
        CheckConstraint("status_code BETWEEN 100 AND 599", name="status_code_valid"),
        CheckConstraint("duration_ms >= 0", name="duration_non_negative"),
        # Time-range scans, per user and per route over time (Brick 9 analytics).
        Index("ix_api_usage_occurred_at", "occurred_at"),
        Index("ix_api_usage_user_id_occurred_at", "user_id", "occurred_at"),
        Index("ix_api_usage_route_name_occurred_at", "route_name", "occurred_at"),
        # "Show me everything for this correlation ID" (support, debugging).
        Index("ix_api_usage_correlation_id", "correlation_id"),
        # Partial index: server errors are a tiny fraction of rows, so an index
        # over just them is small and makes the error views cheap.
        Index(
            "ix_api_usage_server_errors",
            "occurred_at",
            postgresql_where=text("status_code >= 500"),
            sqlite_where=text("status_code >= 500"),
        ),
    )

    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    # No foreign key to service_routes: usage history must outlive a removed route.
    route_name: Mapped[str] = mapped_column(String(64), nullable=False)
    method: Mapped[str] = mapped_column(String(10), nullable=False)
    path: Mapped[str] = mapped_column(String(512), nullable=False)
    status_code: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    duration_ms: Mapped[int] = mapped_column(Integer, nullable=False)
    user_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, ForeignKey("users.id", ondelete="SET NULL"))
    api_key_id: Mapped[str | None] = mapped_column(String(12), ForeignKey("api_keys.key_id", ondelete="SET NULL"))
    client_ip: Mapped[str | None] = mapped_column(String(64))
    # Brick 9. Nullable: rows recorded before these columns existed have none.
    endpoint: Mapped[str | None] = mapped_column(String(256))
    error_code: Mapped[str | None] = mapped_column(String(40))
    request_id: Mapped[str | None] = mapped_column(String(32))
    correlation_id: Mapped[str | None] = mapped_column(String(128))


class AuditLogRow(Base):
    """Security-relevant actions. Append-only: the application never updates or deletes rows.

    The actor is stored as a snapshot (id, username, key id) rather than as a
    foreign key: a foreign key with ON DELETE SET NULL would rewrite history
    when a user is deleted, and one without would block the deletion.
    """

    __tablename__ = "audit_log"
    __table_args__ = (
        CheckConstraint("outcome IN ('success', 'failure', 'denied')", name="outcome_valid"),
        Index("ix_audit_log_occurred_at", "occurred_at"),
        Index("ix_audit_log_actor_user_id_occurred_at", "actor_user_id", "occurred_at"),
        Index("ix_audit_log_action_occurred_at", "action", "occurred_at"),
        Index("ix_audit_log_target_type_target_id", "target_type", "target_id"),
    )

    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    action: Mapped[str] = mapped_column(String(64), nullable=False)  # e.g. user.update, auth.login
    outcome: Mapped[str] = mapped_column(String(16), nullable=False)
    actor_user_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    actor_username: Mapped[str | None] = mapped_column(String(64))
    actor_api_key_id: Mapped[str | None] = mapped_column(String(12))
    target_type: Mapped[str | None] = mapped_column(String(32))
    target_id: Mapped[str | None] = mapped_column(String(128))
    details: Mapped[dict | None] = mapped_column(JSONDocument)
    client_ip: Mapped[str | None] = mapped_column(String(64))
    request_id: Mapped[str | None] = mapped_column(String(32))
    correlation_id: Mapped[str | None] = mapped_column(String(128))


class JobRow(Base):
    """One background job. The source of truth for its status (the Redis message only triggers it)."""

    __tablename__ = "jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('scheduled', 'pending', 'running', 'retrying', 'completed', 'failed', 'cancelled')",
            name="status_valid",
        ),
        CheckConstraint("priority IN ('high', 'normal', 'low')", name="priority_valid"),
        CheckConstraint("attempts >= 0", name="attempts_non_negative"),
        # Ids are UUIDv7 (time-ordered): "newest first" per filter is an index range scan on (filter, id).
        Index("ix_jobs_status_id", "status", "id"),
        Index("ix_jobs_submitted_by_id", "submitted_by", "id"),
        Index("ix_jobs_task_id", "task", "id"),
        # The dead-letter queue: a small subset of rows, so a partial index.
        Index("ix_jobs_dead_letters", "id", postgresql_where=text("dead_lettered_at IS NOT NULL"),
              sqlite_where=text("dead_lettered_at IS NOT NULL")),
        # "What is due?", asked every second by every scheduler: covers only waiting jobs.
        Index("ix_jobs_due", "scheduled_for", "id", postgresql_where=text("status = 'scheduled'"),
              sqlite_where=text("status = 'scheduled'")),
        # At most one job per occurrence of a schedule, whatever the schedulers do.
        Index("uq_jobs_schedule_occurrence", "schedule_id", "scheduled_for", unique=True,
              postgresql_where=text("schedule_id IS NOT NULL"), sqlite_where=text("schedule_id IS NOT NULL")),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    task: Mapped[str] = mapped_column(String(100), nullable=False)
    queue: Mapped[str] = mapped_column(String(48), nullable=False)
    priority: Mapped[str] = mapped_column(String(8), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONDocument, nullable=False)
    result: Mapped[dict | list | str | int | float | None] = mapped_column(JSONDocument)
    error: Mapped[dict | None] = mapped_column(JSONDocument)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    worker: Mapped[str | None] = mapped_column(String(128))
    # Jobs are operational records, not audit history: a deleted user's jobs keep running, unattributed.
    submitted_by: Mapped[uuid.UUID | None] = mapped_column(Uuid, ForeignKey("users.id", ondelete="SET NULL"))
    correlation_id: Mapped[str | None] = mapped_column(String(128))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    # Retries and dead-lettering (Brick 13)
    failures: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))
    next_attempt_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    dead_lettered_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    requeues: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    # Scheduling and cancellation (Brick 14)
    scheduled_for: Mapped[datetime | None] = mapped_column(UTCDateTime)
    schedule_id: Mapped[str | None] = mapped_column(String(32), ForeignKey("schedules.id", ondelete="SET NULL"))
    cancel_requested_at: Mapped[datetime | None] = mapped_column(UTCDateTime)


class JobFailureRow(Base):
    """One failed attempt. Written in the same transaction as the job's status change."""

    __tablename__ = "job_failures"
    __table_args__ = (Index("ix_job_failures_job_id_id", "job_id", "id"),)

    id: Mapped[int] = mapped_column(BigIntPK, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(String(32), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False)
    round: Mapped[int] = mapped_column(Integer, nullable=False)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    worker: Mapped[str | None] = mapped_column(String(128))
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    type: Mapped[str] = mapped_column(String(200), nullable=False)
    message: Mapped[str] = mapped_column(String(1000), nullable=False)
    traceback: Mapped[str | None] = mapped_column(String(4000))
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    retry_at: Mapped[datetime | None] = mapped_column(UTCDateTime)


class ScheduleRow(Base):
    """A recurring schedule. Each occurrence becomes one row in ``jobs``."""

    __tablename__ = "schedules"
    __table_args__ = (
        CheckConstraint("(cron IS NULL) <> (interval_seconds IS NULL)", name="one_trigger"),
        CheckConstraint("interval_seconds IS NULL OR interval_seconds > 0", name="interval_positive"),
        CheckConstraint("priority IN ('high', 'normal', 'low')", name="priority_valid"),
        CheckConstraint("misfire_policy IN ('run_once', 'skip', 'run_all')", name="misfire_policy_valid"),
        # Creating the same schedule twice (a client retry) is refused instead of doubling the work.
        Index("uq_schedules_owner_id_name", "owner_id", "name", unique=True),
        Index("ix_schedules_due", "next_run_at", postgresql_where=text("enabled"), sqlite_where=text("enabled")),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    task: Mapped[str] = mapped_column(String(100), nullable=False)
    queue: Mapped[str] = mapped_column(String(48), nullable=False)
    priority: Mapped[str] = mapped_column(String(8), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONDocument, nullable=False)
    cron: Mapped[str | None] = mapped_column(String(200))
    interval_seconds: Mapped[int | None] = mapped_column(Integer)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    start_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    end_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    misfire_policy: Mapped[str] = mapped_column(String(16), nullable=False)
    allow_overlap: Mapped[bool] = mapped_column(Boolean, nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False)
    next_run_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    # Set to NULL if the user is deleted; the scheduler then disables the schedule.
    owner_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, ForeignKey("users.id", ondelete="SET NULL"))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime, nullable=False)
    # Tracking. last_job_id is informational (no foreign key: it would be circular).
    last_run_at: Mapped[datetime | None] = mapped_column(UTCDateTime)
    last_job_id: Mapped[str | None] = mapped_column(String(32))
    runs: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    missed: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    skipped: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    last_error: Mapped[str | None] = mapped_column(String(500))
