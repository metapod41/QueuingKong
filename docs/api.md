# API Reference

Each application also serves interactive OpenAPI docs at `/docs` outside production.

All error responses use this envelope:

```json
{"error": {"status_code": 422, "message": "Request validation failed", "details": [...]}}
```

## Common to every application

### `GET /health`: liveness

```json
{
  "status": "ok",
  "service": "user-service",
  "version": "0.1.0",
  "environment": "development",
  "uptime_seconds": 12.345,
  "timestamp": "2026-11-29T09:15:59.302426Z"
}
```

### `GET /health/ready`: readiness

`200` when every registered check passes, otherwise `503`:

```json
{"status": "ready", "service": "user-service", "checks": {}}
```

## API Gateway (`:8000`)

| Method | Path | Description |
|---|---|---|
| `GET` | `/` | Gateway name, version and environment |
| any | `/api/users/...` | Proxied to the User Service (`/users/...`) |
| any | `/api/products/...` | Proxied to the Product Service (`/products/...`) |
| any | `/api/notifications/...` | Proxied to the Notification Service (`/notifications/...`) |

Proxied requests get exactly the service's responses (status, headers, body), documented in the service sections below. For example, `POST /api/users` through the gateway behaves exactly like `POST /users` on the User Service.

### Errors produced by the gateway itself

| Status | When |
|---|---|
| `400` | The path contains `.`/`..` segments, a backslash or a NUL byte (including percent-encoded forms) |
| `401` | No credentials on a private route, or invalid, expired or revoked credentials. Includes `WWW-Authenticate: Bearer ...` |
| `403` | Authenticated, but missing a role the route requires |
| `429` | Rate limit exceeded, or the client is temporarily blocked after repeated violations. Includes `Retry-After` |
| `404` | No registered prefix matches the path |
| `499` | Not sent: recorded in logs and usage when the client disconnected before the response started. The upstream call is cancelled. |
| `502` | Every attempt failed to reach an instance, or got a malformed response (after any retries) |
| `503` | The gateway's database is unreachable (`Service temporarily unavailable`, `Retry-After: 5`), the service's circuit breaker is open ("temporarily unavailable", `Retry-After` = time until the next probe), the service is at its concurrency cap (`Retry-After: 1`), it has no healthy instances (`Retry-After: 5`), the gateway's connection pool is exhausted, or the gateway is still starting |
| `503` | `Gateway is overloaded; retry shortly` with `Retry-After: 1`: the gateway is at `GATEWAY_MAX_IN_FLIGHT_REQUESTS` and its admission queue is full, or the request waited longer than `GATEWAY_ADMISSION_QUEUE_TIMEOUT_MS` |
| `504` | The service didn't respond within the route's timeout, or the request's overall deadline (`total_timeout_seconds` or `GATEWAY_REQUEST_TIMEOUT_SECONDS`) expired |

### Headers added to upstream requests

`X-Forwarded-For` (client address appended to any existing chain), `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Forwarded-Prefix` (the matched prefix, for example `/api/users`).

For authenticated callers: `X-User-Id` (UUID), `X-User-Name`, `X-User-Roles` (comma-separated, including implied roles, for example `admin,user`), `X-Auth-Method` (`jwt` or `api_key`). Client-supplied copies of these headers are always removed. `Authorization` and `X-API-Key` aren't forwarded.

### Retries and fallbacks

Failed attempts are retried on another instance when that can't duplicate a side effect: connection failures for any method; timeouts, broken responses and 502/503/504 only for idempotent methods (GET, HEAD, OPTIONS, PUT, DELETE). When the service can't answer, the gateway may serve a fallback, marked with `X-Fallback: stale-cache` (with `X-Cache: STALE`) or `X-Fallback: static`.

### Caching headers

On routes with caching, GET responses carry `X-Cache: MISS` (fetched from the service) or `X-Cache: HIT` (served from Redis, plus `Age` in seconds). Send `Cache-Control: no-cache` to force a fresh copy, or `no-store` to bypass the cache.

### Rate limits

Every proxied request and every authenticated gateway endpoint counts against the caller's budget: per API key, else per user, else per client IP. Responses carry:

| Header | Meaning |
|---|---|
| `X-RateLimit-Limit` | Requests allowed per period |
| `X-RateLimit-Remaining` | Requests left right now |
| `X-RateLimit-Reset` | Seconds until the full budget is restored |
| `Retry-After` | On `429` only: seconds to wait before retrying |

```json
HTTP/1.1 429 Too Many Requests
Retry-After: 59
X-RateLimit-Limit: 600
X-RateLimit-Remaining: 0

{"error": {"status_code": 429, "message": "Rate limit exceeded. Try again in 59 seconds.", "details": null}}
```

`POST /auth/token` is limited per IP and per account; once an account's limit is hit, even the correct password gets `429` until the window passes. `POST /auth/register` is limited per IP. `/health` is never limited.

If Redis is unavailable and the gateway is configured to fail closed, requests get `503` with `Retry-After: 5`.

### Authentication

Send exactly one of:

```
Authorization: Bearer <access_token>
X-API-Key: qk_<key_id>_<secret>
```

| Method | Path | Auth | Success | Errors |
|---|---|---|---|---|
| `POST` | `/auth/register` | none | `201` user | `403` registration disabled, `409` username taken, `422` invalid |
| `POST` | `/auth/token` | none | `200` `{"access_token", "token_type": "bearer", "expires_in"}`, `Cache-Control: no-store` | `401` incorrect username or password |
| `GET` | `/auth/me` | any | `200` user + `auth_method`, `effective_roles`, `api_key_id` | `401` |
| `POST` | `/auth/api-keys` | **JWT only** | `201` key info + `api_key` (**shown once**) | `401`, `403` (called with an API key, or roles beyond your own) |
| `GET` | `/auth/api-keys` | any | `200` your keys (never the secret) | `401` |
| `DELETE` | `/auth/api-keys/{key_id}` | any | `204` (idempotent) | `404` not found or not yours (admins may revoke any key) |

Bodies:

```json
POST /auth/register   {"username": "dana", "password": "Sunflower-Fields-9"}
POST /auth/token      {"username": "dana", "password": "Sunflower-Fields-9"}
POST /auth/api-keys   {"name": "ci", "roles": ["user"], "expires_in_days": 90}
```

Rules: usernames are 3-32 characters of letters, digits and `._-`, unique ignoring case. Passwords are 12-128 characters and must not contain the username. Key `roles` default to all of the owner's roles and can't exceed them.

### Admin: users

Requires the `admin` role.

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/admin/users` | `200` list | |
| `POST` | `/admin/users` | `201` | `409` taken, `422` invalid |
| `PATCH` | `/admin/users/{username}` | `200` | `404`, `409` would remove the last active admin |

```json
POST  /admin/users          {"username": "ops", "password": "...", "roles": ["admin"]}
PATCH /admin/users/dana     {"roles": ["admin"], "disabled": false}
```

Role and status changes take effect on the user's next request, including requests with tokens and API keys they already hold.

### Admin: service registry

Requires the `admin` role.

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/admin/services` | `200` list, sorted by prefix | |
| `GET` | `/admin/services/{name}` | `200` | `404` |
| `POST` | `/admin/services` | `201` | `409` name or prefix already registered, `422` invalid route |
| `PUT` | `/admin/services/{name}` | `200` (creates or replaces) | `409` prefix owned by another service, `422` invalid route or name mismatch |
| `DELETE` | `/admin/services/{name}` | `204` | `404` |

Route body:

```json
{"name": "reports", "prefix": "/api/reports", "upstream_url": "http://10.0.0.9:9000/v1",
 "timeout_seconds": 30, "public": false, "roles": [], "write_roles": ["admin"]}
```

Changes take effect for the next request on this gateway, and on other gateway instances within `GATEWAY_REGISTRY_SYNC_INTERVAL_SECONDS` (they share the database). A request already in flight finishes against the route it started with. Replacing or removing a route also invalidates its cached responses. A route returned by `GET` can be sent back unchanged with `PUT`.

Several instances with load balancing and caching:

```json
{"name": "search", "prefix": "/api/search",
 "instances": [{"url": "http://10.0.0.5:9000", "weight": 2}, {"url": "http://10.0.0.6:9000"}],
 "load_balancing": "weighted_round_robin", "health_check_path": "/health",
 "max_concurrent_requests": 200, "cache_ttl_seconds": 30, "cache_scope": "shared"}
```

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/admin/services/{name}/instances` | `200` per instance: `url`, `weight`, `healthy`, `in_flight`, `total_requests`, `consecutive_failures`, `last_checked`, `last_error` | `404` |

### Admin: cache and blocks

Requires the `admin` role.

| Method | Path | Success | Errors |
|---|---|---|---|
| `DELETE` | `/admin/cache/{route}` | `204`: every cached response of the route becomes unreachable | `404` unknown route, `503` Redis unavailable |
| `GET` | `/admin/blocks` | `200` `[{"subject": "ip:203.0.113.66", "remaining_seconds": 840}]` | |
| `DELETE` | `/admin/blocks/{subject}` | `204` lifts the block (and resets strikes) | `404` not blocked |

Subjects are `ip:<address or /64>`, `user:<uuid>` or `key:<key id>`.

### Admin: circuit breakers

Requires the `admin` role.

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/admin/circuits` | `200` per breaker: `name`, `state` (`closed`/`open`/`half_open`), `consecutive_failures`, `window_calls`, `window_failure_rate`, `retry_after_seconds`, `current_recovery_timeout_seconds`, `times_opened`. Route breakers appear after their first request; `redis` is always listed. | |
| `POST` | `/admin/circuits/{name}/reset` | `200` the breaker, now closed | `404` | Registrations are in memory: they're lost on restart and not shared between gateway instances (persistence comes in Brick 7).


### Admin: runtime

Requires the `admin` role.

| Method | Path | Success |
|---|---|---|
| `GET` | `/admin/runtime` | `200` with this process's concurrency state. `admission`: `limit`, `in_use`, `waiting`, `max_waiting`, `admitted`, `rejected`, `timed_out`, `peak_in_use`, `peak_waiting`. `event_loop`: `samples`, `current_ms`, `p50_ms`, `p99_ms`, `max_ms`, `blocked_events`, `warn_threshold_ms` (`null` when the monitor is off). `request_coalescing`: `in_flight`, `led`, `coalesced`. `upstream_pool`: limits, shard count and `in_flight_by_service`. `usage_buffer` and `background_tasks`. |

## User Service (`:8001`)

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/users?limit=50&offset=0` | `200` list | `422` bad pagination |
| `GET` | `/users/{id}` | `200` | `404`, `422` non-integer id |
| `POST` | `/users` | `201` | `409` duplicate username/email, `422` |

Request body for `POST /users`:

| Field | Rules |
|---|---|
| `username` | 3–32 chars, letters, digits, underscore. Unique, case-insensitive |
| `email` | basic `local@domain.tld` shape, ≤254 chars. Unique, case-insensitive |
| `full_name` | optional, ≤100 chars |

## Product Service (`:8002`)

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/products?limit=50&offset=0&in_stock=true` | `200` list | `422` |
| `GET` | `/products/{id}` | `200` | `404`, `422` |
| `POST` | `/products` | `201` | `422` |

Request body for `POST /products`:

| Field | Rules |
|---|---|
| `name` | 1–120 chars |
| `description` | optional, ≤2000 chars |
| `price` | decimal > 0, at most 2 decimal places and 10 digits. Send as a string (`"19.99"`) to avoid float rounding. Returned as a string. |
| `stock` | integer ≥ 0, default 0 |

## Notification Service (`:8003`)

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/notifications?limit=50&offset=0&channel=email` | `200` list | `422` |
| `GET` | `/notifications/{uuid}` | `200` | `404`, `422` malformed UUID |
| `POST` | `/notifications` | `202` | `422` |

Request body for `POST /notifications`:

| Field | Rules |
|---|---|
| `recipient` | 1–254 chars |
| `channel` | `email` \| `sms` \| `push` |
| `subject` | optional, ≤200 chars |
| `message` | 1–5000 chars |

`202 Accepted` signals that the notification has been recorded, not delivered. Its `status` is `accepted`. Actual delivery will be handled by the job queue in Phase 3.
