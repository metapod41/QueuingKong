"""GET /admin/audit: search the audit log (admin role). There is no API to change it."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request

from gateway.analytics.routes import time_window
from gateway.audit.log import AuditPage, AuditQuery
from gateway.auth.dependencies import require_roles
from gateway.auth.models import Role
from gateway.rate_limiting.dependencies import RateLimited

router = APIRouter(
    prefix="/admin/audit",
    tags=["admin: audit"],
    dependencies=[RateLimited, Depends(require_roles(Role.ADMIN))],
)


@router.get("", response_model=AuditPage, summary="Audit events, newest first")
async def audit_events(
    request: Request,
    since: datetime | None = None,
    until: datetime | None = None,
    action: Annotated[
        str | None,
        Query(max_length=64, pattern=r"^[a-z_]+(\.[a-z_]+)*\.?$", description="Exact, or a prefix ending in '.'"),
    ] = None,
    actor_user_id: UUID | None = None,
    target_type: Annotated[str | None, Query(max_length=32)] = None,
    target_id: Annotated[str | None, Query(max_length=128)] = None,
    outcome: Literal["success", "failure", "denied"] | None = None,
    before_id: Annotated[int | None, Query(ge=1)] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> AuditPage:
    since, until = time_window(request, since, until)
    query = AuditQuery(
        since=since, until=until, action=action, actor_user_id=actor_user_id, target_type=target_type,
        target_id=target_id, outcome=outcome, before_id=before_id, limit=limit,
    )
    return await request.app.state.audit.query(query)
