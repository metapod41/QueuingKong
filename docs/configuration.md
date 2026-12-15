# Configuration

All configuration comes from environment variables, optionally loaded from a `.env` file in the project root. Copy [`.env.example`](../.env.example) to `.env` to get started. `.env` is git-ignored and must never be committed.

## Precedence

1. Real environment variables (highest)
2. Values in `.env`
3. Defaults in code

The `.env` path is resolved relative to the project, not the working directory, so the file is found wherever the process is started from.

## Prefixes

Each application reads only the variables with its own prefix, so one `.env` can configure every process without collisions:

| Application | Prefix | Default port |
|---|---|---|
| API Gateway | `GATEWAY_` | 8000 |
| User Service | `USER_SERVICE_` | 8001 |
| Product Service | `PRODUCT_SERVICE_` | 8002 |
| Notification Service | `NOTIFICATION_SERVICE_` | 8003 |

## Settings available to every application

Prefix each name below, e.g. `GATEWAY_PORT`.

| Variable | Type | Default | Description |
|---|---|---|---|
| `ENVIRONMENT` | `development` \| `testing` \| `staging` \| `production` | `development` | Deployment environment. `production` disables `/docs`, `/redoc` and `/openapi.json`. |
| `HOST` | string | `127.0.0.1` | Interface to bind. Loopback by default so nothing is exposed to the network accidentally. Use `0.0.0.0` inside containers (Brick 16). |
| `PORT` | int, 1–65535 | per application | TCP port. |
| `LOG_LEVEL` | `DEBUG` \| `INFO` \| `WARNING` \| `ERROR` \| `CRITICAL` (case-insensitive) | `INFO` | Minimum level for application and Uvicorn logs. |
| `RELOAD` | bool | `false` | Auto-restart on code changes. Development only. |
| `SERVICE_NAME` | string | per application | Name shown in logs and health responses. |
| `GRACEFUL_SHUTDOWN_SECONDS` | float, 0–600 | `30` | On SIGTERM/Ctrl+C, stop accepting connections and give in-flight requests this long to finish before they are cancelled. |
| `LOG_FORMAT` | `auto` \| `json` \| `text` (case-insensitive) | `auto` | `json`: one JSON object per line (for log collectors). `text`: aligned columns for a terminal. `auto`: text in `development` and `testing`, JSON in `staging` and `production`. |
| `ACCESS_LOG_ENABLED` | bool | `true` | One structured log line per HTTP request (replaces Uvicorn's access log). Health probes are logged at `DEBUG`. |

## Gateway settings

| Variable | Type | Default | Description |
|---|---|---|---|
| `GATEWAY_SERVICES` | JSON list of routes | the three built-in services (below) | Routes registered at startup. Each route has `name`, `prefix`, `upstream_url` and an optional `timeout_seconds`. Invalid JSON or an invalid route stops startup. |
| `GATEWAY_UPSTREAM_TIMEOUT_SECONDS` | float, 0-300 | `10` | Default read/write timeout for upstream calls. Per network operation, not a total deadline. |
| `GATEWAY_UPSTREAM_CONNECT_TIMEOUT_SECONDS` | float, 0-60 | `3` | TCP connect timeout, and how long to wait for a free pooled connection. Capped at the route's timeout. |
| `GATEWAY_UPSTREAM_MAX_CONNECTIONS` | int | `100` | Maximum concurrent upstream connections across all services. When it's exhausted, requests wait up to the connect timeout and then get 503. |
| `GATEWAY_UPSTREAM_MAX_KEEPALIVE_CONNECTIONS` | int | `100` | Idle connections kept open for reuse (split across client shards). Must be <= `MAX_CONNECTIONS`; set it lower than `MAX_CONNECTIONS` and connections beyond it are closed after each request and reopened under load. Idle ones close after `UPSTREAM_KEEPALIVE_EXPIRY_SECONDS`. |

Default routes:

| Name | Prefix | Upstream | Access |
|---|---|---|---|
| `user-service` | `/api/users` | `http://127.0.0.1:8001/users` | authenticated |
| `product-service` | `/api/products` | `http://127.0.0.1:8002/products` | authenticated; writes need `admin` |
| `notification-service` | `/api/notifications` | `http://127.0.0.1:8003/notifications` | authenticated |

Route validation rules:

- `name`: lowercase letters, digits and `-`, 1-64 characters.
- `prefix`: `/segment[/segment...]` using letters, digits and `._~-`. No trailing slash (one is stripped), no `.` or `..` segments. It may not start with a gateway-owned segment: `admin`, `health`, `docs`, `redoc`, `openapi.json`.
- `upstream_url`: `http` or `https` with a host. No credentials, query string or fragment. A trailing slash is stripped.
- `timeout_seconds`: optional, greater than 0 and at most 300. It overrides the default read/write timeout for this route.
- `public`: optional, default `false`. If true, no credentials are required.
- `roles`: optional list of `admin` / `user`; the caller needs one of them for every method.
- `write_roles`: optional list; the caller also needs one of them for POST/PUT/PATCH/DELETE.
- A public route can't declare `roles` or `write_roles`.
- `instances`: instead of `upstream_url`, a list of `{"url": ..., "weight": 1-1000}` (unique URLs, up to 100). Give exactly one of `upstream_url` or `instances`.
- `load_balancing`: `round_robin` (default), `weighted_round_robin` or `least_connections`.
- `health_check_path`: path probed on each instance's origin, default `/health`.
- `max_concurrent_requests`: optional in-flight cap across all instances (503 when exceeded).
- `cache_ttl_seconds`: optional, 1-86400; enables response caching for GETs.
- `cache_scope`: `user` (default, one entry per caller) or `shared` (one entry for everyone; only for responses identical for all callers).
- `cache_stale_if_error_seconds`: optional; keep cached entries this much longer, served only as a fallback when the service fails (needs `cache_ttl_seconds`).
- `total_timeout_seconds`: optional deadline (0-600 s) for the whole exchange, including retries and backoff.
- `circuit_breaker`: object with `enabled` (true), `failure_threshold` (5 consecutive), `failure_rate_threshold` (0.5), `window_size` (20), `minimum_calls` (10, at most `window_size`), `recovery_timeout_seconds` (10), `max_recovery_timeout_seconds` (120), `half_open_max_calls` (1), `success_threshold` (2), `failure_status_codes` ([500, 502, 503, 504]).
- `retry`: object with `attempts` (2 = one retry; 1 disables), `backoff_initial_ms` (50), `backoff_max_ms` (1000), `retry_on_status` ([502, 503, 504], 5xx only), `budget_ratio` (0.2), `budget_min_per_window` (3).
- `fallback`: optional `{"status_code": 200, "body": <any JSON>, "headers": {}}`, served when the service is unavailable.

Example, pointing the users route at another host with a longer timeout:

```bash
GATEWAY_SERVICES='[{"name":"user-service","prefix":"/api/users","upstream_url":"http://users.internal:8001/users","timeout_seconds":30}]'
```

Setting `GATEWAY_SERVICES` **replaces** the default list. Include every route you want.

With a database, `GATEWAY_SERVICES` only **seeds an empty registry** on first start; after that the database is the source of truth and changes go through `/admin/services`.

## Authentication settings

| Variable | Type | Default | Description |
|---|---|---|---|
| `GATEWAY_JWT_SECRET_KEY` | secret string | unset | HMAC key for signing access tokens. At least 32 characters for HS256, 48 for HS384, 64 for HS512. **Required** when `GATEWAY_ENVIRONMENT` is `staging` or `production`. If unset in development or testing, a random per-process key is used and a warning is logged: tokens then die on restart and aren't accepted by other gateway instances. |
| `GATEWAY_JWT_ALGORITHM` | `HS256` \| `HS384` \| `HS512` | `HS256` | Signing algorithm. Tokens are only accepted with exactly this algorithm. |
| `GATEWAY_JWT_ISSUER` | string | `queuingkong-gateway` | `iss` claim; checked on every token |
| `GATEWAY_JWT_AUDIENCE` | string | `queuingkong` | `aud` claim; checked on every token |
| `GATEWAY_ACCESS_TOKEN_TTL_MINUTES` | int, 1-1440 | `15` | Token lifetime. Short lifetimes limit the damage of a stolen token. |
| `GATEWAY_ALLOW_SELF_REGISTRATION` | bool | `true` | Whether `POST /auth/register` is open. If false, only admins create accounts. |
| `GATEWAY_BOOTSTRAP_ADMIN_USERNAME` | string | unset | First admin account, created at startup if it doesn't exist. An existing account is never modified. |
| `GATEWAY_BOOTSTRAP_ADMIN_PASSWORD` | secret string | unset | At least 12 characters, and must not contain the username. Set both bootstrap variables, or neither. |

Generate a signing key with:

```bash
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Blank values (`GATEWAY_JWT_SECRET_KEY=`) count as unset. Validation errors never print the offending values, so a misconfigured secret doesn't leak into startup logs.

## Database settings

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_DATABASE_URL` | unset | `postgresql+asyncpg://user:password@host:5432/db`. **Required** in staging and production; unset means in-memory storage (development and testing only). Only driver, host, port and database name are ever logged. |
| `GATEWAY_DATABASE_POOL_SIZE` | `10` | Pooled connections per gateway process |
| `GATEWAY_DATABASE_MAX_OVERFLOW` | `10` | Extra connections allowed under bursts. Keep (size + overflow) x gateway instances well below PostgreSQL's `max_connections`. |
| `GATEWAY_DATABASE_POOL_TIMEOUT_SECONDS` | `5` | Wait for a free connection (also the TCP connect timeout) |
| `GATEWAY_DATABASE_STATEMENT_TIMEOUT_MS` | `5000` | PostgreSQL cancels statements running longer |
| `GATEWAY_AUTH_CACHE_SECONDS` | `5` | Per-process cache of user and API-key lookups; changes made on other instances apply within this time. `0` disables the cache. |
| `GATEWAY_REGISTRY_SYNC_INTERVAL_SECONDS` | `5` | How often each gateway checks for registry changes |
| `GATEWAY_USAGE_RECORDING_ENABLED` | `true` | Record one usage row per proxied request |
| `GATEWAY_USAGE_FLUSH_INTERVAL_SECONDS` | `2` | Batch insert interval |
| `GATEWAY_USAGE_BATCH_SIZE` | `500` | Rows per insert (a full batch also triggers an early flush) |
| `GATEWAY_USAGE_BUFFER_LIMIT` | `10000` | Rows kept in memory while the database is unreachable; beyond this, the oldest are dropped (and counted) |

Set up a database:

```bash
docker run -d --name qk-postgres -e POSTGRES_USER=queuingkong -e POSTGRES_PASSWORD=<password> \
  -e POSTGRES_DB=queuingkong -p 127.0.0.1:5432:5432 postgres:17-alpine
export GATEWAY_DATABASE_URL=postgresql+asyncpg://queuingkong:<password>@127.0.0.1:5432/queuingkong
alembic upgrade head          # or: python -m database.migrate
```

The gateway refuses to start against a database that isn't at the expected schema revision.

## Job queue settings

Read by the gateway (the producer) and by every consumer process, so they always agree.

| Variable | Default | Description |
|---|---|---|
| `QUEUE_REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis holding the queues. Separate from `GATEWAY_REDIS_URL` because queue data must never be evicted: in production use a Redis with `maxmemory-policy noeviction` and AOF persistence. Only host, port and db are logged. |
| `QUEUE_KEY_PREFIX` | `qk:queue` | Key namespace. Streams are `<prefix>:{<queue>}` and `<prefix>:{<queue>}:malformed`. |
| `QUEUE_QUEUES` | `["default"]` | JSON list of queues producers may publish to. Names: 1-48 of `a-z 0-9 _ -`, starting with a letter. |
| `QUEUE_CONSUMER_GROUP` | `workers` | Consumer group every consumer joins (each message goes to one member). |
| `QUEUE_MAX_LENGTH` | `100000` | Messages a queue may hold (waiting + in flight) before submissions get `503`. `0` = unbounded. |
| `QUEUE_MAX_MESSAGE_BYTES` | `65536` | Largest encoded message. Bigger submissions get `413`. |
| `QUEUE_READ_BLOCK_MS` | `5000` | How long a consumer's read waits for new messages. Also bounds how long shutdown waits for an idle consumer. |
| `QUEUE_READ_COUNT` | `10` | Messages fetched per read. |
| `QUEUE_MALFORMED_MAX_LENGTH` | `10000` | Quarantined entries kept per queue (approximately; oldest trimmed). |
| `QUEUE_REDIS_SOCKET_TIMEOUT_SECONDS` | `1` | Reply timeout (consumers add the read block time). |
| `QUEUE_REDIS_CONNECT_TIMEOUT_SECONDS` | `1` | Connect timeout. |
| `QUEUE_TASK_MODULES` | `["job_queue.tasks.demo"]` | JSON list of modules imported at startup by the gateway and workers; each registers tasks with `@task`. |
| `QUEUE_DATABASE_URL` | unset | Database holding job records, for workers and the CLI: the same database as `GATEWAY_DATABASE_URL` (the gateway itself uses its own setting). Job commands refuse to run without it. |
| `QUEUE_DEFAULT_TASK_TIMEOUT_SECONDS` | `300` | Timeout for tasks that don't set `timeout_seconds`. |
| `QUEUE_MAX_RESULT_BYTES` | `65536` | Largest stored task result (JSON). Larger results are replaced by a note; the job still completes. |
| `QUEUE_DEFAULT_MAX_ATTEMPTS` | `3` (1–100) | Attempts (the first included) for tasks without their own `RetryPolicy`. `1` turns retries off by default. |
| `QUEUE_RETRY_BASE_SECONDS` | `2` | Delay before the first retry for those tasks; doubles each time, with jitter. |
| `QUEUE_RETRY_MAX_SECONDS` | `300` | Longest such delay. |
| `QUEUE_RETRY_POLL_SECONDS` | `1` | How often each worker moves due retries into the queue (the precision of retry times). |
| `QUEUE_MAX_INTERRUPTIONS` | `5` | Times a job may be cut off by a dying or stopping worker before it is dead-lettered as `worker_lost`. |
| `QUEUE_SCHEDULER_POLL_SECONDS` | `1` | How often a scheduler looks for due jobs and schedules (the precision of scheduled times). |
| `QUEUE_SCHEDULE_MISFIRE_GRACE_SECONDS` | `60` | With misfire policy `skip`, an occurrence at most this late still runs. |
| `QUEUE_SCHEDULE_MAX_CATCHUP` | `100` (1–1000) | With misfire policy `run_all`, the most jobs one schedule creates at once (the newest occurrences are kept). |
| `QUEUE_SCHEDULE_MIN_INTERVAL_SECONDS` | `10` | Smallest `interval_seconds` a schedule may have. Cron can't go below one minute. |
| `QUEUE_SCHEDULE_MAX_PER_USER` | `100` | Recurring schedules one user may own. |
| `QUEUE_SCHEDULE_MAX_AHEAD_DAYS` | `366` | How far in the future `run_at` or `delay_seconds` may be. |
| `QUEUE_PRIORITY_POLICY` | `weighted` | `weighted`: busy lanes share the workers by weight, so low priority is slow but never starves. `strict`: a lane is served only while every higher one is empty. |
| `QUEUE_PRIORITY_WEIGHTS` | `{"high": 8, "normal": 3, "low": 1}` | Each lane's share when all are busy (1–1000 each). |
| `QUEUE_CANCEL_POLL_SECONDS` | `1` | How often a worker checks whether a job it is running was cancelled. |
| `QUEUE_WORKER_CONCURRENCY` | `4` (1–1000) | Jobs one worker process runs at once (overridden by `worker --concurrency`). |
| `QUEUE_WORKER_HEARTBEAT_SECONDS` | `5` | How often a worker renews its name lock, publishes its status and checks for commands. Also the delay before a command applies. |
| `QUEUE_WORKER_STALE_AFTER_SECONDS` | `15` | A worker silent for this long is reported `stale`, and its name may be taken by a replacement. Must exceed the heartbeat interval. |
| `QUEUE_WORKER_RECORD_TTL_SECONDS` | `300` | A silent worker's record disappears this long after its last heartbeat. At least the stale threshold. |
| `QUEUE_WORKER_SHUTDOWN_TIMEOUT_SECONDS` | `30` | On shutdown, running jobs get this long to finish before being cancelled (they then run again later). |

## Redis settings

| Variable | Type | Default | Description |
|---|---|---|---|
| `GATEWAY_REDIS_URL` | URL | `redis://127.0.0.1:6379/0` | Shared Redis for all gateway instances. May embed a password (`redis://:secret@host:6379/0`); only host, port and db are ever logged. Use `rediss://` for TLS. |
| `GATEWAY_REDIS_SOCKET_TIMEOUT_SECONDS` | float, 0-10 | `0.5` | Maximum wait for a Redis reply. This is also the latency each request pays while Redis is hung (fail-open). |
| `GATEWAY_REDIS_CONNECT_TIMEOUT_SECONDS` | float, 0-10 | `1` | TCP connect timeout |
| `GATEWAY_REDIS_MAX_CONNECTIONS` | int | `50` | Connection-pool size per gateway process |

Start a local Redis with:

```bash
docker run -d --name qk-redis -p 127.0.0.1:6379:6379 redis:7.4-alpine
```

## Rate-limit settings

Rates are written `N/unit` or `N/<k>unit`, where unit is `s`/`second`, `m`/`minute`, `h`/`hour` or `d`/`day`. For example `600/minute`, `5/m`, `100/15m`.

| Variable | Default | Applies to |
|---|---|---|
| `GATEWAY_RATE_LIMIT_ENABLED` | `true` | Master switch |
| `GATEWAY_RATE_LIMIT_ALGORITHM` | `sliding_window` | `fixed_window`, `sliding_window` or `token_bucket` |
| `GATEWAY_RATE_LIMIT_ANONYMOUS` | `60/minute` | Requests without credentials (public routes), per client IP |
| `GATEWAY_RATE_LIMIT_USER` | `600/minute` | Requests with a bearer token, per user |
| `GATEWAY_RATE_LIMIT_API_KEY` | `1200/minute` | Requests with an API key, per key |
| `GATEWAY_RATE_LIMIT_LOGIN_IP` | `20/minute` | `POST /auth/token`, per client IP |
| `GATEWAY_RATE_LIMIT_LOGIN_ACCOUNT` | `5/minute` | `POST /auth/token`, per username (all IPs together) |
| `GATEWAY_RATE_LIMIT_REGISTER_IP` | `10/hour` | `POST /auth/register`, per client IP |
| `GATEWAY_RATE_LIMIT_FAIL_OPEN` | `true` | Redis unavailable: `true` allows traffic, `false` returns 503 (and Redis becomes part of readiness) |
| `GATEWAY_RATE_LIMIT_KEY_PREFIX` | `qk:rl` | Redis key namespace |
| `GATEWAY_TRUSTED_PROXY_HOPS` | `0` | Reverse proxies you operate in front of the gateway. `0` ignores `X-Forwarded-For` entirely. **Never set this higher than the real number of proxies**, or clients can choose their own IP. |

An invalid rate (`lots/minute`, `10/ms`, `0/m`) stops the gateway at startup.

## Traffic-management settings

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_HEALTH_CHECK_ENABLED` | `true` | Active health checks. Passive ejection (on connect errors and timeouts) is only enabled together with them. |
| `GATEWAY_HEALTH_CHECK_INTERVAL_SECONDS` | `5` | Time between probe rounds (0.5-300) |
| `GATEWAY_HEALTH_CHECK_TIMEOUT_SECONDS` | `2` | Per-probe timeout |
| `GATEWAY_HEALTH_CHECK_HEALTHY_THRESHOLD` | `2` | Consecutive successes before an ejected instance returns |
| `GATEWAY_HEALTH_CHECK_UNHEALTHY_THRESHOLD` | `2` | Consecutive failures before an instance is ejected |
| `GATEWAY_CACHE_ENABLED` | `true` | Master switch for response caching (each route also needs `cache_ttl_seconds`) |
| `GATEWAY_CACHE_MAX_BODY_BYTES` | `1048576` | Larger responses are streamed but not cached |
| `GATEWAY_CACHE_KEY_PREFIX` | `qk:cache` | Redis key namespace |
| `GATEWAY_ABUSE_DETECTION_ENABLED` | `true` | Strike-based blocking |
| `GATEWAY_ABUSE_STRIKE_THRESHOLD` | `20` | Strikes (429s on own budget, invalid credentials) that trigger a block |
| `GATEWAY_ABUSE_WINDOW_SECONDS` | `300` | Window in which strikes accumulate |
| `GATEWAY_ABUSE_BLOCK_SECONDS` | `900` | Block duration |
| `GATEWAY_ABUSE_KEY_PREFIX` | `qk:abuse` | Redis key namespace |

## Concurrency settings

All limits are per gateway process. With N instances, the cluster admits N times as much.

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_MAX_IN_FLIGHT_REQUESTS` | `1000` | Proxied requests processed at once (held until the response has finished streaming). Gateway endpoints such as `/health` and `/admin` are not counted. |
| `GATEWAY_ADMISSION_QUEUE_SIZE` | `500` | Requests that may wait FIFO for a slot. Beyond this: `503` immediately. `0` = no queue (shed at once). |
| `GATEWAY_ADMISSION_QUEUE_TIMEOUT_MS` | `1000` | Longest a request waits in the queue before `503`. |
| `GATEWAY_REQUEST_TIMEOUT_SECONDS` | `30` | Deadline for a whole proxied request (all attempts, backoff and fallback) on routes without `total_timeout_seconds`. Never shorter than the route's own `timeout_seconds`. Expiry gives `504`. |
| `GATEWAY_REQUEST_COALESCING_ENABLED` | `true` | Concurrent cache misses for the same cacheable entry wait for one upstream fetch instead of all hitting the upstream. |
| `GATEWAY_COALESCING_WAIT_SECONDS` | `5` | Longest a follower waits for the leader before fetching itself. |
| `GATEWAY_UPSTREAM_CLIENT_SHARDS` | `8` (1–64) | Independent httpx clients used round-robin. Connection limits are divided between them (rounded up). |
| `GATEWAY_UPSTREAM_KEEPALIVE_EXPIRY_SECONDS` | `5` | Idle upstream connections are closed after this long. Keep it below the upstream's own idle timeout. |
| `GATEWAY_LOOP_MONITOR_ENABLED` | `true` | Measure event-loop lag (exposed at `/admin/runtime`). |
| `GATEWAY_LOOP_LAG_WARNING_MS` | `100` | Lag above this is counted as a blocked-loop event and logged (at most every 10 s). |

## Analytics and audit settings

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_ANALYTICS_MAX_WINDOW_DAYS` | `31` (1–366) | Longest time window one analytics or audit query may cover. Each query scans the rows in its window. |
| `GATEWAY_AUDIT_LOG_ENABLED` | `true` | Record security-relevant actions in the audit log. |

Usage history itself is controlled by the `GATEWAY_USAGE_*` settings above.

## Fault-tolerance settings

| Variable | Default | Description |
|---|---|---|
| `GATEWAY_CIRCUIT_BREAKERS_ENABLED` | `true` | Per-route circuit breakers (each route can also disable its own) |
| `GATEWAY_RETRIES_ENABLED` | `true` | When false, every route behaves as `retry.attempts = 1` |
| `GATEWAY_REDIS_CIRCUIT_BREAKER_ENABLED` | `true` | Skip Redis after repeated failures instead of waiting for timeouts |
| `GATEWAY_REDIS_CIRCUIT_FAILURE_THRESHOLD` | `3` | Consecutive Redis connection errors or timeouts that open the breaker |
| `GATEWAY_REDIS_CIRCUIT_RECOVERY_SECONDS` | `5` | How long Redis is skipped before a probe |

## Service-specific settings

| Variable | Default | Description |
|---|---|---|
| `USER_SERVICE_SEED_DEMO_DATA` | `true` | Load two demo users at startup. |
| `PRODUCT_SERVICE_SEED_DEMO_DATA` | `true` | Load three demo products at startup. |

## Validation

Settings are validated when the application starts. An invalid value (a port outside 1–65535, an unknown environment, a misspelled log level) stops the process immediately with a message naming the offending variable. This fail-fast behaviour is deliberate: a misconfigured service that refuses to start is easier to diagnose than one that starts and misbehaves.
