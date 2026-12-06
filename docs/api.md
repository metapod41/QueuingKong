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
| `404` | No registered prefix matches the path |
| `502` | The service is unreachable or returned a malformed response |
| `503` | The gateway's upstream connection pool is exhausted, or the gateway is still starting |
| `504` | The service didn't respond within the route's timeout |

### Headers added to upstream requests

`X-Forwarded-For` (client address appended to any existing chain), `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Forwarded-Prefix` (the matched prefix, for example `/api/users`).

### Admin: service registry

> **Unauthenticated until Brick 3.** Anyone who can reach these endpoints can redirect traffic. Keep the gateway bound to a trusted interface.

| Method | Path | Success | Errors |
|---|---|---|---|
| `GET` | `/admin/services` | `200` list, sorted by prefix | |
| `GET` | `/admin/services/{name}` | `200` | `404` |
| `POST` | `/admin/services` | `201` | `409` name or prefix already registered, `422` invalid route |
| `PUT` | `/admin/services/{name}` | `200` (creates or replaces) | `409` prefix owned by another service, `422` invalid route or name mismatch |
| `DELETE` | `/admin/services/{name}` | `204` | `404` |

Route body:

```json
{"name": "reports", "prefix": "/api/reports", "upstream_url": "http://10.0.0.9:9000/v1", "timeout_seconds": 30}
```

Changes take effect for the next request. A request already in flight finishes against the route it started with. Registrations are in memory: they're lost on restart and not shared between gateway instances (persistence comes in Brick 7).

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
