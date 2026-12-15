# Changelog

All notable changes to QueuingKong are recorded here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.14.0] - 2026-12-15

Brick 14: scheduling and priority management.

### Added
- Delayed and scheduled jobs: `delay_seconds` or `run_at` on `POST /jobs`; new status `scheduled`. Stored in PostgreSQL, so they survive losing Redis.
- Recurring schedules (`/schedules`): cron expressions with time zones and daylight saving rules, or fixed intervals; start and end dates; pause and resume; per-schedule policy for missed runs (`run_once`, `skip`, `run_all`) and overlap protection; run tracking; the owner's rights are checked at every run. Changes are audited.
- Scheduler process: `python -m job_queue scheduler`. Stateless; any number can run at once. `GET /admin/scheduler` shows live schedulers and the overdue backlog; `GET /admin/schedules` lists all schedules.
- Cancellation: `POST /jobs/{id}/cancel`, status `cancelled`, `ctx.raise_if_cancelled()` for sync tasks. CLI: `cancel`, `schedules`, `schedulers`, `submit --delay/--at`. Demo task `demo.countdown`.
- Migration `0005`: `schedules` table; `jobs.scheduled_for`, `schedule_id`, `cancel_requested_at`.
- Settings: `QUEUE_SCHEDULER_POLL_SECONDS`, `QUEUE_SCHEDULE_*`, `QUEUE_PRIORITY_POLICY`, `QUEUE_PRIORITY_WEIGHTS`, `QUEUE_CANCEL_POLL_SECONDS`.
- Dependency: `tzdata`, for time zones on systems without zone data (Windows, slim images).

### Changed
- **Priority lanes are shared by weight by default** (8/3/1) instead of strictly, so low-priority jobs can't starve. `QUEUE_PRIORITY_POLICY=strict` restores the old order.
- Job stats include `scheduled` and `cancelled`.

### Fixed
- A task raising `CancelledError` itself left its job `running`; it is now a failure like any other.

## [0.13.0] - 2026-12-14

Brick 13: retry mechanism and dead-letter queue.

### Added
- `RetryPolicy` per task (`@task(..., retry=...)`), `NO_RETRY`, `PermanentError`, `RetryableError(retry_after=...)`; failures classified as transient or permanent; exponential backoff with equal jitter.
- `retrying` job status; waiting retries live in a Redis sorted set per queue and are moved back to their priority lane atomically by any worker.
- `job_failures` table: every failed attempt, written in the same transaction as the status change. Migration `0004`.
- Dead-letter queue (`jobs.dead_lettered_at`): jobs that fail permanently, use up their attempts, or are interrupted too often (`worker_lost`).
- API: `/admin/dead-letters` (list, stats, requeue with an optional corrected payload, bulk requeue, discard; audited), `/jobs/{id}/failures`, `/admin/queues/{queue}/delayed`. CLI: `dead-letters`, `requeue`, `discard`. Demo task `demo.flaky`.
- Settings: `QUEUE_DEFAULT_MAX_ATTEMPTS`, `QUEUE_RETRY_BASE_SECONDS`, `QUEUE_RETRY_MAX_SECONDS`, `QUEUE_RETRY_POLL_SECONDS`, `QUEUE_MAX_INTERRUPTIONS`.

### Changed
- **Failed jobs are retried by default** (3 attempts) when the error looks temporary. Tasks that must not run twice need `retry=NO_RETRY`.
- Job errors include `kind`; job stats include `retrying`.

### Fixed
- A task error or result containing a NUL character could not be stored in PostgreSQL and left the job stuck.
- Redacting already redacted text added a stray bracket.

## [0.12.0] - 2026-12-13

Brick 12: distributed worker architecture.

### Added
- `Worker`: concurrent job execution up to its capacity (claims only as many messages as it has free slots), strict-priority consumption with short blocking reads, heartbeats, `pause`/`resume`/`drain` commands, graceful shutdown with a deadline, and stepping aside when its name is taken over.
- Worker registry in Redis: name lock with per-process tokens (no two live workers share a name), status records, health (`healthy`/`stale`) measured on the Redis server's clock, command keys.
- `worker --processes N`: a supervisor running N spawned worker processes with stable names, restarting crashed children (bounded) and draining all on Ctrl+C/SIGTERM.
- Management API: `GET /admin/workers`, `/admin/workers/{id}`, `POST /admin/workers/{id}/pause|resume|drain`, `DELETE /admin/workers/{id}`; audited. CLI: `workers`, `worker-control`, `worker --concurrency/--processes`.
- Settings: `QUEUE_WORKER_CONCURRENCY`, `QUEUE_WORKER_HEARTBEAT_SECONDS`, `QUEUE_WORKER_STALE_AFTER_SECONDS`, `QUEUE_WORKER_RECORD_TTL_SECONDS`, `QUEUE_WORKER_SHUTDOWN_TIMEOUT_SECONDS`.
- About 30 tests, including a multi-process test: a supervisor with two workers plus an independent worker share one queue (every job runs exactly once), a killed worker turns stale, and drained workers let the supervisor exit cleanly.

### Changed
- `worker` runs jobs concurrently (`--concurrency`); its `--max` option is gone (stop workers with a signal or the `drain` command).
- `QueueConsumer` exposes `fetch()` and `process()` so callers can run messages concurrently.

## [0.11.0] - 2026-12-13

Brick 11: custom job queue engine.

### Added
- Task registry with a `@task` decorator: Pydantic payload models, default queue and priority, timeouts, required roles; async or sync functions (sync run in a thread); `JobContext` for tasks that want it. Built-in demo tasks (`demo.echo`, `demo.sleep`, `demo.fail`, `demo.word_count`), loaded from `QUEUE_TASK_MODULES`.
- Job records in PostgreSQL (`jobs` table, migration `0003`) with UUIDv7 ids and a `pending -> running -> completed | failed` lifecycle enforced by conditional updates; in-memory store for development.
- `QueueManager`: validate, record, select the priority lane, publish; jobs that can't be queued are marked `enqueue_failed`.
- `JobRunner`: executes registered tasks with timeouts, records results and errors (credentials masked), skips duplicate deliveries of finished jobs, quarantines messages without a job record, restarts jobs interrupted by a dead worker.
- Priority lanes per queue (`high`, `normal`, `low`) consumed in strict priority order; per-lane length limits and inspection.
- API: `GET /tasks`, `POST /jobs`, `GET /jobs`, `GET /jobs/{id}`, `GET /admin/jobs`, `/admin/jobs/stats`, `/admin/jobs/{id}`; `priority` parameter on `/admin/queues` endpoints.
- CLI: `tasks`, `submit`, `worker`, `job`, `jobs`, plus lane-aware `stats`, `peek`, `pending`.
- Settings: `QUEUE_TASK_MODULES`, `QUEUE_DATABASE_URL`, `QUEUE_DEFAULT_TASK_TIMEOUT_SECONDS`, `QUEUE_MAX_RESULT_BYTES`.
- About 95 tests, including the store contract on in-memory, SQLite and PostgreSQL, concurrent completions on PostgreSQL, and a multi-process test (gateway records and queues, a separate worker runs by priority).

### Changed
- Raw message submission (`POST /queues/{queue}/messages`, CLI `submit`/`consume` of raw messages) is replaced by the job API and `worker` command.
- The message envelope gains an optional `priority` field (version 1 messages without it remain valid).
- Queue reads with a block time of 0 no longer wait: Redis treats `BLOCK 0` as "forever".

### Fixed
- Redaction missed `key=value` credentials at the start of text or right after a quote or bracket (for example an exception message `token=...`).

## [0.10.0] - 2026-12-12

Brick 10: message queues and producer-consumer architecture.

### Added
- `job_queue/` package: versioned JSON message envelope with strict decoding (`MalformedMessage` with reason codes); Redis Streams broker with one consumer group per queue; bounded, atomic publishing (Lua); acknowledge-and-delete; atomic quarantine of malformed messages; sequential FIFO consumer with redelivery of its own unacknowledged messages on restart; inspection (depth, waiting, pending, consumers, consumer lag, pending details, peek, quarantine).
- `python -m job_queue`: `submit`, `consume` (demo tasks), `stats`, `peek`, `pending`, `malformed`.
- Gateway: `POST /queues/{queue}/messages` (authenticated, `202`) and `GET /admin/queues...` inspection endpoints.
- Jobs carry the submitting request's correlation ID, and consumers log under it.
- `QUEUE_*` settings shared by producers and consumers, with a separate queue Redis URL.
- About 70 tests on fakeredis and real Redis, including concurrent producers against the bound, crash and restart redelivery, cancellation, and a multi-process test (gateway process produces, CLI process consumes).

## [0.9.0] - 2026-12-11

Brick 9: API analytics and logging.

### Added
- Request and correlation IDs for every application: `X-Request-ID` (always generated by the service) and `X-Correlation-ID` (adopted from the caller when well-formed, forwarded by the gateway to upstreams), held in context variables so every log line carries them; `request_id` in every error envelope.
- `RequestContextMiddleware`: one structured access-log line per request (method, path without query, route, status, duration, bytes, client IP, user, API key, error code); replaces Uvicorn's access log.
- Structured JSON logging (`*_LOG_FORMAT=auto|json|text`, `*_ACCESS_LOG_ENABLED`), exceptions as a single field, extras preserved through the background log writer.
- `core/redaction.py`: credentials masked in every log line (by key and by pattern) and in audit details.
- Usage history gains `endpoint` (path template), `error_code`, `request_id` and `correlation_id`; gateway rejections (unsafe paths, not ready) are recorded too.
- Analytics API (`/admin/analytics/summary`, `endpoints`, `status-codes`, `users`, `users/{id}`, `timeseries`, `errors`, `requests`) and `GET /auth/me/usage`; SQL and in-memory implementations with nearest-rank percentiles via window functions.
- Audit log (`audit_log` table, `GET /admin/audit`): logins, registrations, API keys, user, registry and traffic administration, denied admin access.
- Migration `0002`: new `api_usage` columns, a correlation-ID index, a partial index for server errors, the `audit_log` table.
- Settings: `GATEWAY_ANALYTICS_MAX_WINDOW_DAYS`, `GATEWAY_AUDIT_LOG_ENABLED`.
- About 100 tests: ID propagation and validation, JSON format, redaction, analytics contract (hand-computed results on in-memory, SQLite and PostgreSQL), audit store contract, gateway error codes, analytics and audit APIs.

### Changed
- Error responses include `request_id` (a new field in the envelope).
- FastAPI endpoints now record the authenticated caller on the request state (access log, audit).
- The in-memory usage store is bounded (100,000 rows) and assigns ids.

### Fixed
- Requests rejected before the proxy pipeline (unsafe paths, gateway not ready) were missing from the usage history.

## [0.8.0] - 2026-12-11

Brick 8: asynchronous programming and concurrency.

### Added
- `gateway/concurrency/` package:
  - `ConcurrencyLimiter`: admission control for proxied requests, with a bounded FIFO queue, a per-request wait timeout and load shedding (`503 Gateway is overloaded; retry shortly`, `Retry-After: 1`). Safe against the race where a handed-over slot meets a cancellation.
  - `race_disconnect`: cancels the upstream call when the client disconnects (recorded as `499`, nothing sent).
  - `SingleFlight`: request coalescing; concurrent cache misses for one entry make one upstream call.
  - `LoopLagMonitor`: event-loop lag percentiles and blocked-loop warnings.
- Per-request deadline across all attempts, backoff and fallback (`asyncio.timeout`): the route's `total_timeout_seconds`, or `GATEWAY_REQUEST_TIMEOUT_SECONDS` (default 30 s, never shorter than the route's attempt timeout). Expiry cancels the upstream call and answers `504`.
- Sharded upstream HTTP clients (`GATEWAY_UPSTREAM_CLIENT_SHARDS`, default 8) and a configurable keep-alive expiry.
- `GET /admin/runtime`: admission, event-loop, coalescing, connection-pool, usage-buffer and background-task state.
- Graceful shutdown period (`*_GRACEFUL_SHUTDOWN_SECONDS`, default 30) for every application.
- `scripts/benchmark.py` and `scripts/bench_upstream.py`: reproducible concurrency benchmark with a raw-socket keep-alive load generator; results in `docs/benchmarks/`.
- Startup warning when `sniffio` is missing.
- Tests: limiter (FIFO, bounding, rejection, timeout, cancellation races), disconnect handling, single-flight, loop monitor, registry reload ordering, and end-to-end gateway concurrency (shedding, queue timeout, deadlines, coalescing, client disconnect releasing every resource).

### Changed
- Logging is written by a background thread from a bounded queue (records are dropped and counted when it is full), so slow log output can no longer block the event loop.
- `GATEWAY_UPSTREAM_MAX_KEEPALIVE_CONNECTIONS` default is 100 (was 20). With 20, a gateway under more than 20 concurrent requests per service closed and reopened connections constantly.
- `sniffio` added to `requirements.txt`: httpcore imports it on every lock it creates, and a failed import searches `sys.path` each time (about 40% of gateway CPU under load, measured with cProfile).
- The TLS context is built before the event loop starts (it blocked the loop for about 0.4 s at startup).
- `RegistrySynchronizer.reload()` is serialised and never applies an older revision over a newer one.

### Fixed
- The process integration test could hang: child processes wrote logs into a pipe nobody read.

## [0.7.0] - 2026-12-10

Brick 7: PostgreSQL and database engineering.

### Added
- `database/` package: SQLAlchemy 2 async ORM models (`users`, `user_roles`, `api_keys`, `service_routes`, `gateway_config`, `api_usage`) with named constraints, foreign keys (CASCADE and SET NULL), CHECK constraints and indexes; UTC-aware timestamp and JSON/JSONB types portable to SQLite; async engine with tuned pool, `statement_timeout` and `application_name`; session factory.
- Alembic migrations (`0001` initial schema), `python -m database.migrate`, and a startup check that refuses to run on an out-of-date schema.
- Async repository interfaces with in-memory and PostgreSQL implementations for users and API keys; transactional, lock-ordered last-admin protection that is safe under concurrency.
- Route store (in-memory and SQL) as the registry's source of truth; seeding from `GATEWAY_SERVICES` on first start only; `RegistrySynchronizer` propagates changes between gateway instances via a revision number.
- API usage recording: one row per proxied request (including 401/403/429/503), batched in the background, bounded buffer, flushed at shutdown; no query strings stored.
- Per-process TTL cache for user and API-key lookups; `last_used_at` written at most once a minute.
- Database readiness check; database outages answered with 503 and `Retry-After`.
- Settings: `GATEWAY_DATABASE_*`, `GATEWAY_AUTH_CACHE_SECONDS`, `GATEWAY_REGISTRY_SYNC_INTERVAL_SECONDS`, `GATEWAY_USAGE_*`. A database URL is required in staging and production.
- About 100 tests: repository contracts on in-memory, SQLite and PostgreSQL; migrations upgrade/downgrade and drift check; constraints and cascades; restart survival; multi-instance sync; cache staleness; usage recording; concurrent demotions and sign-ups on PostgreSQL.

### Changed
- The auth service and credential parsing are async (repositories may do I/O).
- In-memory repositories return copies, behaving like a database.
- Admin service endpoints write through the route store, then reload the registry.
- A route survives a round trip through its own JSON (a GET result can be PUT back).

### Fixed
- Concurrent demotions could remove every admin (READ COMMITTED snapshot; found by a PostgreSQL test).
- Usage history recorded database outages as 500 while clients received 503.

## [0.6.0] - 2026-12-09

Brick 6: circuit breakers and fault tolerance.

### Added
- `gateway/resilience/` package:
  - `CircuitBreaker`: closed/open/half-open state machine; trips on consecutive failures or on failure rate over a sliding window (after `minimum_calls`); exponential recovery backoff; bounded half-open probes; permit generations so late outcomes from an earlier state are ignored; injectable clock.
  - Retry policy: connection failures retried for any method; timeouts, broken responses and configurable 5xx only for idempotent methods; exponential backoff with full jitter; per-route retry budget; retries prefer a different healthy instance.
  - `RedisGuard`: circuit breaker around rate-limit, cache and abuse Redis calls; skips Redis after repeated connection errors or timeouts.
- Per-route `circuit_breaker`, `retry`, `fallback`, `total_timeout_seconds` and `cache_stale_if_error_seconds` settings.
- Fallbacks: stale cache (stale-if-error, also for final 5xx), then static response, then error with `Retry-After`. Marked with `X-Fallback`.
- Request deadline: each attempt's timeout is capped by the time left; no retry starts past it.
- `GET /admin/circuits`, `POST /admin/circuits/{name}/reset`.
- Settings: `GATEWAY_CIRCUIT_BREAKERS_ENABLED`, `GATEWAY_RETRIES_ENABLED`, `GATEWAY_REDIS_CIRCUIT_*`.
- About 77 tests, including every breaker transition, a retry safety table, backoff bounds, budgets, deadlines, fallbacks, and a realistic Redis outage.

### Changed
- Proxy outcomes are finer-grained: `connect_timeout` (never sent) is split from `timeout`; mid-stream aborts are split into `upstream_aborted` and `client_aborted`; `discarded` is new.
- The response cache judges freshness from the entry's age, so stale copies can be kept for fallbacks.
- `UpstreamPool.acquire` accepts instances to avoid.

### Measured
- One of three product instances killed during 30 requests: 30/30 succeeded (29/30 before retries).
- Redis hung: about 10 ms per request after the breaker opens (about 530 ms on every request before).

## [0.5.0] - 2026-12-09

Brick 5: traffic management and load balancing.

### Added
- Multiple instances per service: `instances` (URL and weight) on routes; `upstream_url` remains as shorthand for one instance.
- Load balancing (`gateway/load_balancing/`): round robin, smooth weighted round robin and least connections, per route.
- Active health checks (background probes with healthy/unhealthy hysteresis thresholds) and passive ejection on connection errors and timeouts. Unhealthy instances get no traffic; no healthy instance means 503.
- In-flight tracking with leases released exactly once (stream end, client disconnect or transport error).
- Request throttling: per-service `max_concurrent_requests` (503 with `Retry-After`).
- Redis response cache (`gateway/caching/`): GET 200 responses on routes with `cache_ttl_seconds`; per-user (default) or shared scope; `X-Cache` and `Age` headers; `Cache-Control: no-cache/no-store` honoured; strict cacheability rules (no `Set-Cookie`, `private`, `no-store` or unknown `Vary`); size limit.
- Cache invalidation by TTL, by successful writes through the route, by `DELETE /admin/cache/{route}`, and by route replacement or removal. O(1) via per-route key versions; race-safe against fills that started before an invalidation.
- Abusive-client detection (`gateway/abuse/`): strikes for invalid credentials and rate-limit violations; temporary blocks (429 with `Retry-After`) checked before authentication; `GET /admin/blocks`, `DELETE /admin/blocks/{subject}`.
- `GET /admin/services/{name}/instances`: per-instance health and load.
- `ProxyPipeline`: the ordered per-request steps, extracted from `ProxyRoute`.
- About 95 tests, including strategy sequences, hysteresis, failover, in-flight accounting, cache isolation between users, the invalidation race, and block/unblock flows, with cache and abuse stores run against fakeredis and a real Redis.

### Changed
- `rewrite_location` takes the chosen instance's URL.
- `RateLimitExceeded` carries the identifier it was counted against.

## [0.4.0] - 2026-12-09

Brick 4: Redis and distributed rate limiting.

### Added
- `core/redis.py`: pooled async Redis client with short timeouts, opened and closed in the lifespan. Its URL is never logged with a password.
- `gateway/rate_limiting/` package:
  - Fixed window, sliding window (default) and token bucket algorithms as atomic Lua scripts, using Redis server time, with a TTL on every key and integer-only replies.
  - Identity tiers: per API key, per user, per client IP for anonymous callers. Client IP resolution honours a configured number of trusted proxy hops; IPv6 is grouped by /64.
  - Brute-force protection: login limited per IP and per (hashed) account, checked before the password hash; registration limited per IP.
  - `X-RateLimit-Limit/Remaining/Reset` headers on limited responses; `429` with `Retry-After` and the standard error envelope.
  - Fail-open (default) or fail-closed when Redis is unavailable. Fail-closed adds Redis to `/health/ready` and answers 503. Outage warnings are logged at most every 30 s.
- Settings: `GATEWAY_REDIS_*`, `GATEWAY_RATE_LIMIT_*`, `GATEWAY_TRUSTED_PROXY_HOPS`. Rates are written like `600/minute` or `100/15m`.
- About 125 tests, including every algorithm against fakeredis and a real Redis (`-m redis`), 50 concurrent hits admitting exactly the limit, two gateway instances sharing one budget, spoofed `X-Forwarded-For`, and Redis outages in both fail modes.

### Fixed
- Rate settings couldn't be read from environment variables: pydantic-settings tried to JSON-decode `"600/minute"`. Marked them `NoDecode`, and added tests that set rates through the environment and `.env`.

## [0.3.0] - 2026-12-06

Brick 3: authentication and authorization.

### Added
- `gateway/auth/` package:
  - Users with roles (`admin` implies `user`); passwords hashed with Argon2id (pwdlib) in a bounded worker-thread pool, with dummy-hash timing equalization for unknown usernames.
  - JWT access tokens (PyJWT, HS256/384/512): pinned algorithm, required `exp/iat/nbf/sub/iss/aud/jti/typ` claims, issuer and audience checks, 15-minute default lifetime.
  - API keys `qk_<key_id>_<secret>`: 256-bit secrets stored only as SHA-256, constant-time verification, optional expiry, revocation, last-used tracking, role subsets bounded by the owner's current roles. Creating keys requires a JWT.
  - Single credential parser for `Authorization: Bearer` and `X-API-Key`, with exactly one credential per request.
  - FastAPI dependencies `get_current_principal` and `require_roles(...)`; domain errors mapped to 401 (with RFC 6750 `WWW-Authenticate`), 403, 404 and 409.
  - Endpoints: `POST /auth/register`, `POST /auth/token`, `GET /auth/me`, `POST|GET /auth/api-keys`, `DELETE /auth/api-keys/{id}`, `GET|POST /admin/users`, `PATCH /admin/users/{username}`.
  - Bootstrap admin from configuration; the last active admin can't be removed or disabled.
- Route-level RBAC on proxied routes: `public`, `roles`, `write_roles`. Default: product writes require `admin`.
- Verified identity forwarded upstream as `X-User-Id`, `X-User-Name`, `X-User-Roles`, `X-Auth-Method`. Client-sent copies are removed, and credentials aren't forwarded.
- Settings: `GATEWAY_JWT_*`, `GATEWAY_ACCESS_TOKEN_TTL_MINUTES`, `GATEWAY_ALLOW_SELF_REGISTRATION`, `GATEWAY_BOOTSTRAP_ADMIN_*`. A signing key is required outside development and testing, with a minimum length per algorithm.
- About 120 new tests: token forgery, expiry, alg-none and algorithm confusion, key tampering, revocation, role changes, identity spoofing, last-admin protection, and concurrent duplicate registration.

### Changed
- `/admin/services` now requires the `admin` role.
- `/auth` is a reserved gateway prefix.
- Proxied routes require authentication by default.
- Settings validation errors no longer include input values (`hide_input_in_errors`). Previously a failed startup could print secrets, such as the bootstrap password, to the logs.
- Blank values for optional secrets in env files count as unset.
- One shared TLS context per process for upstream clients. Building one costs about 0.4 s, and sharing it also cut the test suite from 41 s to 11 s.

## [0.2.0] - 2026-12-06

Brick 2: reverse proxy and request routing.

### Added
- `gateway/routing/` package:
  - `ServiceRoute` model with strict validation of prefixes (whole segments, no dot segments, gateway-owned paths reserved) and upstream URLs (http/https only, no credentials, query or fragment).
  - `ServiceRegistry` with longest-prefix, segment-boundary matching; conflicts on duplicate names or prefixes.
  - `ProxyRoute`, a custom Starlette route that claims only registered prefixes, so the gateway's own 404/405 behaviour is unchanged.
  - `ReverseProxy` on a shared, pooled `httpx.AsyncClient`. Forwards method, end-to-end headers, raw path, raw query string and body. Strips hop-by-hop headers. Sets `Host` and `X-Forwarded-For/Host/Proto/Prefix`. Streams responses back and always releases the upstream connection. Rewrites `Location` headers that point at upstreams.
  - Transport failures mapped to 502 (unreachable or invalid response), 504 (timeout) and 503 (connection pool exhausted), in the standard error envelope and without exposing internal addresses.
  - Path-traversal protection: 400 for `.`/`..` segments, backslashes and NUL bytes, including encoded forms.
  - Admin API `/admin/services` (GET, POST, PUT, DELETE) for runtime service registration.
- Gateway settings: `GATEWAY_SERVICES` (JSON route list), upstream timeouts and connection-pool limits, all validated at startup.
- `create_app(resources=...)` hook for opening and closing long-lived resources in the lifespan.
- Tests for routing models, the registry, proxy mechanics (recording mock upstream), end-to-end routing to the real services, the admin API, and a real multi-process test that routes over TCP and checks the 502 when a service dies.
- `notes/`: per-brick interview notes as PDFs, generated from Markdown sources by `scripts/build_notes.py`. Notes for Bricks 1 and 2.

### Changed
- `httpx` is now a runtime dependency.
- The `httpx` and `httpcore` loggers only log warnings and above, because at INFO they log full upstream URLs, including query strings that may contain credentials.

## [0.1.0] - 2026-11-29

Brick 1: project foundation and backend architecture.

### Added
- `core` package shared by all applications:
  - Environment-driven settings (`BaseServiceSettings`) with a per-application prefix, `.env` support and fail-fast validation.
  - Centralised logging that gives Uvicorn and application logs one format and tags every line with the service name.
  - Uniform JSON error envelope for 4xx/5xx responses. Unhandled exceptions return a generic 500 and never leak internals.
  - Liveness (`/health`) and readiness (`/health/ready`) endpoints with support for pluggable readiness checks.
  - `create_app()` application factory and `run_server()` Uvicorn runner.
- API gateway application (port 8000) with an identity endpoint (`GET /`).
- User Service (port 8001): create, get and list users, with case-insensitive uniqueness of username and email.
- Product Service (port 8002): create, get and list products, with exact `Decimal` prices and an `in_stock` filter.
- Notification Service (port 8003): accept, get and list notifications.
- In-memory repositories with optional demo seed data.
- `scripts/run_all.py` development launcher.
- Test suite (76 tests), including an integration test that starts every application as a real process.
- `.env.example`, `.gitignore`, README and documentation in `docs/`.
