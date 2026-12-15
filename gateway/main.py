"""Gateway entry point.

Run with ``python -m gateway.main`` or ``uvicorn gateway.main:app``.
"""

import logging
import secrets
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from functools import partial

import httpx
from fastapi import FastAPI
from pwdlib.hashers.argon2 import Argon2Hasher
from redis.asyncio import Redis

from core.app_factory import create_app
from core.redis import create_redis_client, describe_redis_url, redis_is_available
from core.server import run_server
from gateway.auth.admin_users import router as admin_users_router
from gateway.auth.errors import register_auth_exception_handlers
from gateway.auth.passwords import PasswordService
from gateway.auth.repository import ApiKeyRepository, UserRepository
from gateway.auth.routes import router as auth_router
from gateway.auth.service import AuthService
from gateway.auth.tokens import TokenService
from gateway.abuse.detector import AbuseDetector
from gateway.analytics.routes import admin_router as analytics_router
from gateway.analytics.routes import self_router as my_usage_router
from gateway.audit.log import AuditLog
from gateway.audit.routes import router as audit_router
from gateway.dead_letters import router as dead_letters_router
from gateway.jobs import admin_router as admin_jobs_router
from gateway.jobs import router as jobs_router
from gateway.queues import admin_router as admin_queues_router
from gateway.schedules import admin_router as admin_scheduling_router
from gateway.schedules import router as schedules_router
from gateway.workers import router as admin_workers_router
from job_queue.broker import StreamBroker, create_queue_redis
from job_queue.config import QueueSettings
from job_queue.inspection import QueueInspector
from job_queue.manager import QueueManager
from job_queue.registry import TaskRegistry, default_registry, load_task_modules
from job_queue.schedule_manager import ScheduleManager
from job_queue.scheduler import SchedulerRegistry
from job_queue.workers import WorkerRegistry
from gateway.abuse.hooks import register_abuse_hooks
from gateway.caching.cache import ResponseCache
from gateway.concurrency.limiter import ConcurrencyLimiter, register_concurrency_handlers
from gateway.concurrency.loop_monitor import LoopLagMonitor
from gateway.concurrency.singleflight import SingleFlight
from gateway.config import GatewaySettings, get_settings
from gateway.load_balancing.health import HealthChecker
from gateway.load_balancing.pool import UpstreamPool
from gateway.resilience.circuit_breaker import BreakerSettings, CircuitBreaker
from gateway.resilience.redis_guard import UNGUARDED, RedisGuard
from gateway.resilience.registry import ResilienceRegistry
from gateway.rate_limiting.algorithms import create_limiter
from gateway.rate_limiting.identity import client_ip, ip_bucket
from gateway.rate_limiting.service import RateLimitService, register_rate_limit_handlers
from gateway.routes import router
from gateway.routing.admin import router as admin_router
from gateway.routing.proxy import ReverseProxy, create_upstream_clients, shared_ssl_context
from gateway.routing.pipeline import ProxyPipeline
from gateway.routing.registry import ServiceRegistry
from gateway.routing.route import ProxyRoute
from gateway.routing.store import RegistrySynchronizer
from gateway.storage import Storage, build_storage, register_database_handlers
from gateway.traffic_admin import router as traffic_admin_router
from gateway.usage.recorder import UsageRecorder
from database.engine import database_is_available, ensure_schema_is_current
from sqlalchemy.ext.asyncio import AsyncEngine

logger = logging.getLogger(__name__)


def _jwt_secret(settings: GatewaySettings) -> str:
    if settings.jwt_secret_key is not None:
        return settings.jwt_secret_key.get_secret_value()
    # Only reachable in development/testing (settings validation forbids it
    # elsewhere). Fine for one local process, but tokens die with the process
    # and are not accepted by any other gateway instance.
    logger.warning("GATEWAY_JWT_SECRET_KEY is not set; using a random per-process signing key")
    return secrets.token_urlsafe(48)


def warn_if_sniffio_missing() -> bool:
    """Warn when ``sniffio`` is not installed; return whether it is.

    httpcore 1.0.x runs ``import sniffio`` inside a function every time it
    creates a lock (several times per proxied request). A failed import is not
    cached, so without sniffio each request searches every ``sys.path`` entry
    on disk. Profiling in Brick 8 measured this as about 40% of gateway CPU.
    Newer anyio releases no longer pull sniffio in, so it is pinned in
    requirements.txt and checked here in case an environment skipped it.
    """
    try:
        import sniffio  # noqa: F401
    except ImportError:
        logger.warning(
            "sniffio is not installed; httpcore will search sys.path on every upstream request "
            "(large throughput loss). Install requirements.txt."
        )
        return False
    return True


def build_auth_service(
    settings: GatewaySettings,
    users: UserRepository,
    api_keys: ApiKeyRepository,
    password_hasher: Argon2Hasher | None = None,
) -> AuthService:
    return AuthService(
        users=users,
        api_keys=api_keys,
        passwords=PasswordService(password_hasher),
        tokens=TokenService(
            _jwt_secret(settings),
            algorithm=settings.jwt_algorithm,
            issuer=settings.jwt_issuer,
            audience=settings.jwt_audience,
            ttl=timedelta(minutes=settings.access_token_ttl_minutes),
        ),
        allow_self_registration=settings.allow_self_registration,
        cache_seconds=settings.auth_cache_seconds,
    )


def build_rate_limits(
    settings: GatewaySettings, redis: Redis, clock: Callable[[], float] | None = None, guard: RedisGuard = UNGUARDED
) -> RateLimitService:
    return RateLimitService(
        create_limiter(settings.rate_limit_algorithm, redis, clock),
        key_prefix=settings.rate_limit_key_prefix,
        anonymous=settings.rate_limit_anonymous,
        user=settings.rate_limit_user,
        api_key=settings.rate_limit_api_key,
        login_ip=settings.rate_limit_login_ip,
        login_account=settings.rate_limit_login_account,
        register_ip=settings.rate_limit_register_ip,
        fail_open=settings.rate_limit_fail_open,
        enabled=settings.rate_limit_enabled,
        guard=guard,
    )


def build_app(
    settings: GatewaySettings | None = None,
    *,
    upstream_transport: httpx.AsyncBaseTransport | None = None,
    password_hasher: Argon2Hasher | None = None,
    redis_client: Redis | None = None,
    clock: Callable[[], float] | None = None,
    database_engine: AsyncEngine | None = None,
    queue_settings: QueueSettings | None = None,
    queue_redis_client: Redis | None = None,
    task_registry: TaskRegistry | None = None,
) -> FastAPI:
    """Build the gateway.

    Test hooks: ``upstream_transport`` routes upstream traffic to in-process
    apps or mocks; ``password_hasher`` allows cheap Argon2 parameters;
    ``redis_client`` and ``clock`` allow a fake Redis and controllable time;
    ``database_engine`` injects a database (otherwise GATEWAY_DATABASE_URL decides);
    ``queue_settings`` and ``queue_redis_client`` do the same for the job queue,
    and ``task_registry`` replaces the registry loaded from QUEUE_TASK_MODULES.
    """
    settings = settings or get_settings()
    # Build the shared TLS context now, before any event loop runs: it parses the
    # whole CA bundle synchronously (~0.4 s), which the loop-lag monitor caught
    # blocking the event loop when it happened lazily during startup.
    shared_ssl_context()
    warn_if_sniffio_missing()
    # The configured routes validate (and serve) until the store has been loaded at startup.
    registry = ServiceRegistry(settings.services)
    storage: Storage = build_storage(settings, database_engine)
    auth = build_auth_service(settings, storage.users, storage.api_keys, password_hasher)
    registry_sync = RegistrySynchronizer(storage.routes, registry, settings.registry_sync_interval_seconds)
    usage = UsageRecorder(
        storage.usage,
        flush_interval=settings.usage_flush_interval_seconds,
        batch_size=settings.usage_batch_size,
        buffer_limit=settings.usage_buffer_limit,
        enabled=settings.usage_recording_enabled,
    )
    owns_redis = redis_client is None
    redis = redis_client or create_redis_client(
        settings.redis_url,
        socket_timeout=settings.redis_socket_timeout_seconds,
        connect_timeout=settings.redis_connect_timeout_seconds,
        max_connections=settings.redis_max_connections,
    )
    # The job queue gets its own client (and possibly its own Redis server):
    # queue data must never be evicted, unlike rate-limit counters and cache.
    queue_settings = queue_settings or QueueSettings()
    owns_queue_redis = queue_redis_client is None
    queue_redis = queue_redis_client or create_queue_redis(queue_settings)
    queue_broker = StreamBroker(queue_redis, queue_settings)
    if task_registry is None:
        load_task_modules(queue_settings.task_modules)  # the gateway validates payloads with them
        task_registry = default_registry
    monotonic = clock or time.monotonic
    resilience = ResilienceRegistry(
        breakers_enabled=settings.circuit_breakers_enabled,
        retries_enabled=settings.retries_enabled,
        clock=monotonic,
    )
    redis_guard = UNGUARDED
    if settings.redis_circuit_breaker_enabled:
        # Consecutive failures only (the rate window is effectively disabled):
        # a dependency on the hot path should be skipped as soon as it is clearly down.
        redis_breaker = CircuitBreaker(
            "redis",
            BreakerSettings(
                failure_threshold=settings.redis_circuit_failure_threshold,
                failure_rate_threshold=1.0,
                window_size=1000,
                minimum_calls=1000,
                recovery_timeout=settings.redis_circuit_recovery_seconds,
                max_recovery_timeout=max(60.0, settings.redis_circuit_recovery_seconds),
                half_open_max_calls=1,
                success_threshold=1,
            ),
            monotonic,
        )
        redis_guard = RedisGuard(resilience.add_breaker(redis_breaker))
    rate_limits = build_rate_limits(settings, redis, clock, redis_guard)
    pool = UpstreamPool(
        healthy_threshold=settings.health_check_healthy_threshold,
        unhealthy_threshold=settings.health_check_unhealthy_threshold,
        passive_checks=settings.health_check_enabled,
    )
    cache = ResponseCache(
        redis,
        prefix=settings.cache_key_prefix,
        max_body_bytes=settings.cache_max_body_bytes,
        enabled=settings.cache_enabled,
        guard=redis_guard,
    )
    abuse = AbuseDetector(
        redis,
        prefix=settings.abuse_key_prefix,
        threshold=settings.abuse_strike_threshold,
        window_seconds=settings.abuse_window_seconds,
        block_seconds=settings.abuse_block_seconds,
        enabled=settings.abuse_detection_enabled,
        guard=redis_guard,
    )
    pipeline = ProxyPipeline(
        auth=auth,
        rate_limits=rate_limits,
        abuse=abuse,
        cache=cache,
        pool=pool,
        resilience=resilience,
        trusted_proxy_hops=settings.trusted_proxy_hops,
        clock=monotonic,
        default_deadline=settings.request_timeout_seconds,
        flights=SingleFlight() if settings.request_coalescing_enabled else None,
        coalesce_wait=settings.coalescing_wait_seconds,
    )
    admission = ConcurrencyLimiter(
        "gateway",
        settings.max_in_flight_requests,
        max_waiting=settings.admission_queue_size,
        wait_timeout=settings.admission_queue_timeout_ms / 1000,
    )
    loop_monitor = LoopLagMonitor(warn_ms=settings.loop_lag_warning_ms) if settings.loop_monitor_enabled else None

    @asynccontextmanager
    async def resources(app: FastAPI) -> AsyncIterator[None]:
        if storage.engine is not None:
            await ensure_schema_is_current(storage.engine)  # fail fast on an unmigrated database
            logger.info("Storage: PostgreSQL at %s", storage.description)
        if await storage.routes.seed_if_empty(list(settings.services)):
            logger.info("Seeded the service registry from GATEWAY_SERVICES")
        await registry_sync.reload()  # from here on, the store is the source of truth
        if storage.engine is not None:
            registry_sync.start()
        usage.start()
        if loop_monitor is not None:
            loop_monitor.start()
        if settings.rate_limit_enabled:
            where = describe_redis_url(settings.redis_url) if owns_redis else "injected client"
            if await redis_is_available(redis):
                logger.info("Rate limiting with %s via Redis at %s", settings.rate_limit_algorithm, where)
            else:
                outcome = "requests will be allowed" if settings.rate_limit_fail_open else "requests will get 503"
                logger.warning("Redis at %s is unreachable; until it recovers %s", where, outcome)
        if settings.bootstrap_admin_username and settings.bootstrap_admin_password:
            await auth.ensure_bootstrap_admin(
                settings.bootstrap_admin_username, settings.bootstrap_admin_password.get_secret_value()
            )
        async with create_upstream_clients(settings, upstream_transport) as clients:
            app.state.proxy = ReverseProxy(clients, settings)
            client = clients.primary  # health checks
            for route in registry.list():
                access = "public" if route.public else "authenticated"
                targets = ", ".join(instance.url for instance in route.instances)
                logger.info("Route %s -> [%s] (%s, %s, %s)", route.prefix, targets, route.name, access,
                            route.load_balancing)
            checker = None
            if settings.health_check_enabled:
                checker = HealthChecker(
                    client,
                    registry,
                    pool,
                    interval=settings.health_check_interval_seconds,
                    timeout=settings.health_check_timeout_seconds,
                )
                checker.start()
                app.state.health_checker = checker
            try:
                yield
            finally:
                if checker is not None:
                    await checker.stop()
                app.state.proxy = None
                await usage.stop()  # flushes buffered usage records
                await registry_sync.stop()
                if loop_monitor is not None:
                    await loop_monitor.stop()
                if owns_redis:
                    await redis.aclose()
                if owns_queue_redis:
                    await queue_redis.aclose()
                if storage.owns_engine:
                    await storage.engine.dispose()

    # Redis is a hard dependency only when the limiter fails closed. When it
    # fails open, a Redis outage degrades rate limiting but the gateway still
    # serves traffic, so it must not be taken out of rotation.
    readiness = {}
    if settings.rate_limit_enabled and not settings.rate_limit_fail_open:
        readiness["redis"] = partial(redis_is_available, redis)
    if storage.engine is not None:
        # Users and keys live in the database: without it nobody can authenticate.
        readiness["database"] = partial(database_is_available, storage.engine)
    app = create_app(
        settings,
        title="QueuingKong API Gateway",
        description="Central entry point for QueuingKong backend services.",
        routers=[
            router, auth_router, my_usage_router, admin_users_router, admin_router, traffic_admin_router,
            analytics_router, audit_router, jobs_router, admin_jobs_router, admin_queues_router,
            admin_workers_router, dead_letters_router, schedules_router, admin_scheduling_router,
        ],
        readiness_checks=readiness or None,
        resources=resources,
    )
    register_auth_exception_handlers(app)
    register_rate_limit_handlers(app)
    register_abuse_hooks(app)  # after the handlers it wraps
    register_database_handlers(app)
    register_concurrency_handlers(app)
    app.state.service_registry = registry
    app.state.auth = auth
    app.state.redis = redis
    app.state.rate_limits = rate_limits
    app.state.pool = pool
    app.state.cache = cache
    app.state.abuse = abuse
    app.state.pipeline = pipeline
    app.state.resilience = resilience
    app.state.storage = storage
    app.state.route_store = storage.routes
    app.state.registry_sync = registry_sync
    app.state.usage = usage
    app.state.analytics = storage.analytics
    app.state.jobs = QueueManager(queue_broker, storage.jobs, task_registry)
    app.state.schedules = ScheduleManager(storage.schedules, app.state.jobs)
    app.state.scheduler_registry = SchedulerRegistry(queue_redis, queue_settings)
    app.state.queue_inspector = QueueInspector(queue_broker)
    app.state.worker_registry = WorkerRegistry(queue_redis, queue_settings)
    app.state.audit = AuditLog(
        storage.audit,
        enabled=settings.audit_log_enabled,
        client_ip=lambda request: ip_bucket(client_ip(request, settings.trusted_proxy_hops)),
    )
    app.state.admission = admission
    app.state.loop_monitor = loop_monitor
    app.state.proxy = None
    # Appended last: the gateway's own endpoints are matched first.
    app.router.routes.append(ProxyRoute(registry))
    return app


app = build_app()

if __name__ == "__main__":
    run_server("gateway.main:app", get_settings())
