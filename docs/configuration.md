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

## Gateway settings

| Variable | Type | Default | Description |
|---|---|---|---|
| `GATEWAY_SERVICES` | JSON list of routes | the three built-in services (below) | Routes registered at startup. Each route has `name`, `prefix`, `upstream_url` and an optional `timeout_seconds`. Invalid JSON or an invalid route stops startup. |
| `GATEWAY_UPSTREAM_TIMEOUT_SECONDS` | float, 0-300 | `10` | Default read/write timeout for upstream calls. Per network operation, not a total deadline. |
| `GATEWAY_UPSTREAM_CONNECT_TIMEOUT_SECONDS` | float, 0-60 | `3` | TCP connect timeout, and how long to wait for a free pooled connection. Capped at the route's timeout. |
| `GATEWAY_UPSTREAM_MAX_CONNECTIONS` | int | `100` | Maximum concurrent upstream connections across all services. When it's exhausted, requests wait up to the connect timeout and then get 503. |
| `GATEWAY_UPSTREAM_MAX_KEEPALIVE_CONNECTIONS` | int | `20` | Idle connections kept open for reuse. Must be <= `MAX_CONNECTIONS`. |

Default routes:

| Name | Prefix | Upstream |
|---|---|---|
| `user-service` | `/api/users` | `http://127.0.0.1:8001/users` |
| `product-service` | `/api/products` | `http://127.0.0.1:8002/products` |
| `notification-service` | `/api/notifications` | `http://127.0.0.1:8003/notifications` |

Route validation rules:

- `name`: lowercase letters, digits and `-`, 1-64 characters.
- `prefix`: `/segment[/segment...]` using letters, digits and `._~-`. No trailing slash (one is stripped), no `.` or `..` segments. It may not start with a gateway-owned segment: `admin`, `health`, `docs`, `redoc`, `openapi.json`.
- `upstream_url`: `http` or `https` with a host. No credentials, query string or fragment. A trailing slash is stripped.
- `timeout_seconds`: optional, greater than 0 and at most 300. It overrides the default read/write timeout for this route.

Example, pointing the users route at another host with a longer timeout:

```bash
GATEWAY_SERVICES='[{"name":"user-service","prefix":"/api/users","upstream_url":"http://users.internal:8001/users","timeout_seconds":30}]'
```

Setting `GATEWAY_SERVICES` **replaces** the default list. Include every route you want.

## Service-specific settings

| Variable | Default | Description |
|---|---|---|
| `USER_SERVICE_SEED_DEMO_DATA` | `true` | Load two demo users at startup. |
| `PRODUCT_SERVICE_SEED_DEMO_DATA` | `true` | Load three demo products at startup. |

## Validation

Settings are validated when the application starts. An invalid value (a port outside 1–65535, an unknown environment, a misspelled log level) stops the process immediately with a message naming the offending variable. This fail-fast behaviour is deliberate: a misconfigured service that refuses to start is easier to diagnose than one that starts and misbehaves.
