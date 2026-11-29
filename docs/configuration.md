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

## Service-specific settings

| Variable | Default | Description |
|---|---|---|
| `USER_SERVICE_SEED_DEMO_DATA` | `true` | Load two demo users at startup. |
| `PRODUCT_SERVICE_SEED_DEMO_DATA` | `true` | Load three demo products at startup. |

## Validation

Settings are validated when the application starts. An invalid value (a port outside 1–65535, an unknown environment, a misspelled log level) stops the process immediately with a message naming the offending variable. This fail-fast behaviour is deliberate: a misconfigured service that refuses to start is easier to diagnose than one that starts and misbehaves.
