"""The audit log: an append-only record of security-relevant actions.

Usage history (``api_usage``) answers "what traffic flowed?". The audit log
answers "who changed what, and who tried to get in?": logins (successful and
failed), registrations, API key creation and revocation, user, service-registry,
cache, block and circuit-breaker administration.

Design choices:

* **Written synchronously**, unlike usage records. Usage can be sampled or
  dropped under pressure; an audit event can't. The extra round trip only
  happens on rare administrative actions.
* **After the change succeeds**, not in the same transaction. If the audit
  insert fails, the change has already happened, so the event is written to
  the application log at ERROR (a second, independent sink) instead of being
  lost silently, and the request still succeeds. A transactional outbox
  (audit row in the same transaction as the change) would close that gap.
* **Also emitted as a structured log line**, so log-based alerting sees every
  event without querying the database.
* **Details are redacted** with the same rules as logs, and never contain
  passwords, tokens or API key secrets in the first place.
"""

import logging
from collections import deque
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from typing import Literal, Protocol
from uuid import UUID

from fastapi import Request
from pydantic import BaseModel
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.redaction import redact
from core.request_context import current_correlation_id, current_request_id
from database.models import AuditLogRow

logger = logging.getLogger("audit")

Outcome = Literal["success", "failure", "denied"]


@dataclass(frozen=True, slots=True)
class AuditEvent:
    occurred_at: datetime
    action: str  # <resource>.<verb>, e.g. user.update, auth.login
    outcome: Outcome = "success"
    actor_user_id: UUID | None = None
    actor_username: str | None = None
    actor_api_key_id: str | None = None
    target_type: str | None = None
    target_id: str | None = None
    details: dict | None = None
    client_ip: str | None = None
    request_id: str | None = None
    correlation_id: str | None = None
    id: int | None = field(default=None)


@dataclass(frozen=True, slots=True)
class AuditQuery:
    since: datetime
    until: datetime
    action: str | None = None  # exact, or a prefix ending in "." (e.g. "user.")
    actor_user_id: UUID | None = None
    target_type: str | None = None
    target_id: str | None = None
    outcome: Outcome | None = None
    before_id: int | None = None
    limit: int = 100


class AuditEntry(BaseModel):
    id: int
    occurred_at: datetime
    action: str
    outcome: str
    actor_user_id: UUID | None
    actor_username: str | None
    actor_api_key_id: str | None
    target_type: str | None
    target_id: str | None
    details: dict | None
    client_ip: str | None
    request_id: str | None
    correlation_id: str | None


class AuditPage(BaseModel):
    items: list[AuditEntry]
    next_before_id: int | None


class AuditStore(Protocol):
    async def append(self, event: AuditEvent) -> None: ...
    async def query(self, q: AuditQuery) -> AuditPage: ...


def _matches_action(action: str, wanted: str | None) -> bool:
    if wanted is None:
        return True
    return action.startswith(wanted) if wanted.endswith(".") else action == wanted


class InMemoryAuditStore:
    def __init__(self, limit: int = 100_000) -> None:
        self.events: deque[AuditEvent] = deque(maxlen=limit)
        self._next_id = 1

    async def append(self, event: AuditEvent) -> None:
        self.events.append(replace(event, id=self._next_id))
        self._next_id += 1

    async def query(self, q: AuditQuery) -> AuditPage:
        matches = [
            e for e in reversed(self.events)
            if q.since <= e.occurred_at < q.until
            and _matches_action(e.action, q.action)
            and (q.actor_user_id is None or e.actor_user_id == q.actor_user_id)
            and (q.target_type is None or e.target_type == q.target_type)
            and (q.target_id is None or e.target_id == q.target_id)
            and (q.outcome is None or e.outcome == q.outcome)
            and (q.before_id is None or (e.id or 0) < q.before_id)
        ]
        page = matches[: q.limit + 1]
        items = [AuditEntry(**asdict(e)) for e in page[: q.limit]]
        return AuditPage(items=items, next_before_id=items[-1].id if len(page) > q.limit else None)


class SqlAuditStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def append(self, event: AuditEvent) -> None:
        values = asdict(event)
        values.pop("id")
        async with self._sessions.begin() as session:
            await session.execute(insert(AuditLogRow), [values])

    async def query(self, q: AuditQuery) -> AuditPage:
        A = AuditLogRow
        conditions = [A.occurred_at >= q.since, A.occurred_at < q.until]
        if q.action is not None:
            # Prefix match uses the (action, occurred_at) index; the value is a
            # validated identifier, so no LIKE wildcards can sneak in.
            conditions.append(A.action.startswith(q.action) if q.action.endswith(".") else A.action == q.action)
        if q.actor_user_id is not None:
            conditions.append(A.actor_user_id == q.actor_user_id)
        if q.target_type is not None:
            conditions.append(A.target_type == q.target_type)
        if q.target_id is not None:
            conditions.append(A.target_id == q.target_id)
        if q.outcome is not None:
            conditions.append(A.outcome == q.outcome)
        if q.before_id is not None:
            conditions.append(A.id < q.before_id)
        async with self._sessions() as session:
            rows = list(await session.scalars(select(A).where(*conditions).order_by(A.id.desc()).limit(q.limit + 1)))
        items = [
            AuditEntry(
                id=r.id, occurred_at=r.occurred_at, action=r.action, outcome=r.outcome,
                actor_user_id=r.actor_user_id, actor_username=r.actor_username,
                actor_api_key_id=r.actor_api_key_id, target_type=r.target_type, target_id=r.target_id,
                details=r.details, client_ip=r.client_ip, request_id=r.request_id,
                correlation_id=r.correlation_id,
            )
            for r in rows[: q.limit]
        ]
        return AuditPage(items=items, next_before_id=items[-1].id if len(rows) > q.limit else None)


class AuditLog:
    """Records audit events for the current request."""

    def __init__(self, store: AuditStore, *, enabled: bool = True, client_ip=None) -> None:  # noqa: ANN001
        self._store = store
        self.enabled = enabled
        self._client_ip = client_ip  # callable(request) -> str | None (trusted-proxy aware)
        self.failed_writes = 0

    async def query(self, q: AuditQuery) -> AuditPage:
        return await self._store.query(q)

    async def record(
        self,
        request: Request | None,
        action: str,
        *,
        outcome: Outcome = "success",
        target_type: str | None = None,
        target_id: str | None = None,
        details: dict | None = None,
        actor_username: str | None = None,
        actor_user_id: UUID | None = None,
    ) -> AuditEvent | None:
        if not self.enabled:
            return None
        principal = getattr(request.state, "principal", None) if request is not None else None
        event = AuditEvent(
            occurred_at=datetime.now(UTC),
            action=action,
            outcome=outcome,
            actor_user_id=principal.user_id if principal else actor_user_id,
            actor_username=principal.username if principal else actor_username,
            actor_api_key_id=principal.api_key_id if principal else None,
            target_type=target_type,
            target_id=target_id,
            details=redact(details) if details else None,
            client_ip=self._client_ip(request) if (self._client_ip and request is not None) else None,
            request_id=current_request_id(),
            correlation_id=current_correlation_id(),
        )
        log_fields = {k: (str(v) if isinstance(v, (UUID, datetime)) else v) for k, v in asdict(event).items() if k != "id"}
        try:
            await self._store.append(event)
        except Exception as exc:
            # The action already happened; don't fail the request, but make
            # sure the event survives somewhere and someone is told.
            self.failed_writes += 1
            logger.error("Audit event could not be stored (%s)", type(exc).__name__, extra={"audit": log_fields})
            return event
        logger.info("%s %s", action, outcome, extra={"audit": log_fields})
        return event
