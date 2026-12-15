# QueuingKong

A distributed API gateway and job orchestration platform, built from scratch in Python.

QueuingKong combines two systems:

1. **An API gateway**: a single entry point that authenticates clients, enforces rate limits, routes and load-balances requests across backend services, and shields them from failures.
2. **A distributed job queue**: clients submit background jobs that are queued, prioritised, scheduled and executed by independent workers, with retries, dead-letter handling and crash recovery.

The core gateway and queue logic (routing, rate limiting, load balancing, circuit breaking, queueing, scheduling, worker coordination) is implemented in this repository rather than delegated to existing frameworks. FastAPI, Redis, PostgreSQL, Docker and Prometheus are used as supporting infrastructure.

> **Status:** Brick 14 of 20 (scheduling and priority management). The gateway authenticates callers, enforces RBAC and rate limits, load-balances, caches, tolerates failures, persists its state in PostgreSQL, controls its own concurrency, and records structured logs, usage analytics and an audit trail. Its job engine accepts typed jobs (`POST /jobs`), records them in PostgreSQL and queues them in Redis Streams by priority. Fleets of worker processes (one or many per machine, each running several jobs at once) share the queue, register themselves, heartbeat their health, and can be paused, resumed or drained through the admin API. Temporary failures are retried with backoff; jobs that fail for good wait in a dead-letter queue for an administrator to requeue or discard. Jobs can be delayed, scheduled for a time or repeated by cron expression or interval, can be cancelled even while running, and priorities share the workers by weight so nothing starves. See [CHANGELOG.md](CHANGELOG.md) and the [roadmap](#roadmap).

## Architecture (current)

```mermaid
flowchart LR
    Client([Client])
    subgraph QueuingKong
        GW["API Gateway<br/>:8000"]
        US["User Service<br/>:8001"]
        PS["Product Service<br/>:8002"]
        NS["Notification Service<br/>:8003"]
    end
    Client --> GW
    Client -. "Bearer JWT / X-API-Key" .-> GW
    GW -->|"/api/users/*"| US
    GW -->|"/api/products/*"| PS
    GW -->|"/api/notifications/*"| NS
```

Each application is a separate FastAPI process with its own port and configuration. The gateway owns `/`, `/health`, `/auth/*` and `/admin/*`. It authenticates each request, checks the route's access policy, and forwards everything under a registered prefix to the matching service with the caller's verified identity. They share plumbing (settings, logging, error handling, health checks) through the `core` package. See [docs/architecture.md](docs/architecture.md).

## Requirements

- Python 3.11 or newer
- PostgreSQL 15+ for persistent users, keys, routes and usage, e.g. `docker run -d --name qk-postgres -e POSTGRES_USER=queuingkong -e POSTGRES_PASSWORD=<password> -e POSTGRES_DB=queuingkong -p 127.0.0.1:5432:5432 postgres:17-alpine`, then `alembic upgrade head`. Without `GATEWAY_DATABASE_URL` the gateway uses in-memory storage (development only).
- Redis 7+ for rate limiting, e.g. `docker run -d --name qk-redis -p 127.0.0.1:6379:6379 redis:7.4-alpine`. Without Redis the gateway still runs, but with limits off (fail-open). PostgreSQL arrives in Brick 7.

## Quick start

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
.venv\Scripts\activate          # Windows
source .venv/bin/activate       # macOS / Linux

# 2. Install dependencies (runtime + test tooling)
pip install -r requirements-dev.txt

# 3. Create a local configuration and set a first admin account
cp .env.example .env
#    then edit .env, e.g.:
#    GATEWAY_BOOTSTRAP_ADMIN_USERNAME=admin
#    GATEWAY_BOOTSTRAP_ADMIN_PASSWORD=<at least 12 chars, not containing "admin">

# 4. Start everything (gateway + three services, each in its own process)
python scripts/run_all.py
```

Or start any application on its own:

```bash
python -m gateway.main                       # http://127.0.0.1:8000
python -m job_queue worker --name worker-1 --concurrency 4 --processes 2  # job workers (needs QUEUE_DATABASE_URL)
python -m job_queue scheduler --name scheduler-1  # delayed and recurring jobs (run two for high availability)
python -m services.user_service.main         # http://127.0.0.1:8001
python -m services.product_service.main      # http://127.0.0.1:8002
python -m services.notification_service.main # http://127.0.0.1:8003
```

Run commands from the project root so the packages are importable.

Check that they are up, sign in, then use the services through the gateway:

```bash
curl http://127.0.0.1:8000/health

# Create an account and get a token (or log in as the bootstrap admin)
curl -X POST http://127.0.0.1:8000/auth/register      -H "Content-Type: application/json" -d '{"username": "dana", "password": "Sunflower-Fields-9"}'
curl -X POST http://127.0.0.1:8000/auth/token      -H "Content-Type: application/json" -d '{"username": "dana", "password": "Sunflower-Fields-9"}'

TOKEN=<access_token from the response>
curl http://127.0.0.1:8000/api/products -H "Authorization: Bearer $TOKEN"

# Long-lived credential for scripts
curl -X POST http://127.0.0.1:8000/auth/api-keys -H "Authorization: Bearer $TOKEN"      -H "Content-Type: application/json" -d '{"name": "laptop"}'
curl http://127.0.0.1:8000/api/users -H "X-API-Key: qk_..."
```

Background jobs, now, later and repeatedly (needs `QUEUE_DATABASE_URL`, a worker and a scheduler):

```bash
curl -X POST http://127.0.0.1:8000/jobs -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
     -d '{"task": "demo.echo", "payload": {"text": "in a minute"}, "delay_seconds": 60, "priority": "high"}'
curl -X POST http://127.0.0.1:8000/schedules -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
     -d '{"name": "weekday report", "task": "demo.echo", "payload": {"text": "9 a.m."}, "cron": "0 9 * * mon-fri", "timezone": "Europe/Berlin"}'
curl -X POST http://127.0.0.1:8000/jobs/<job id>/cancel -H "Authorization: Bearer $TOKEN"
```

Writing products and the `/admin/*` APIs need the `admin` role.

Interactive API docs are at `/docs` on each application (disabled when `*_ENVIRONMENT=production`).

## Testing

```bash
pytest                    # all tests
pytest -m "not integration"  # skip the test that launches real server processes
pytest -m redis              # algorithm tests against a real Redis (skipped if none is running)
pytest -m postgres           # repository, migration and persistence tests on real PostgreSQL
```

Benchmark (starts its own upstream and gateway on ports 9300/9301, about 2 minutes):

```bash
python scripts/benchmark.py --duration 6
```

## Project layout

```
QueuingKong/
├── core/                    # Shared plumbing used by every application
│   ├── config.py            #   Base settings (pydantic-settings, env-driven)
│   ├── logging.py           #   Logging: JSON or text, background writer
│   ├── request_context.py   #   Request/correlation IDs, access log middleware
│   ├── redaction.py         #   Masks credentials in logs and audit details
│   ├── errors.py            #   Uniform JSON error responses
│   ├── health.py            #   /health and /health/ready endpoints
│   ├── app_factory.py       #   create_app(): builds a configured FastAPI app
│   └── server.py            #   run_server(): starts Uvicorn from settings
├── gateway/                 # API gateway (port 8000)
│   ├── auth/                #   Users, JWTs, API keys, RBAC, /auth and /admin/users
│   ├── rate_limiting/       #   Redis Lua limiters, identity tiers, 429 handling
│   ├── load_balancing/      #   Strategies, instance health and in-flight tracking
│   ├── caching/             #   Redis response cache with versioned invalidation
│   ├── abuse/               #   Strike-based temporary blocking
│   ├── resilience/          #   Circuit breakers, retry policy, Redis guard
│   ├── usage/               #   Batched API usage recording
│   ├── analytics/           #   Usage aggregations and the analytics API
│   ├── audit/               #   Audit log and its API
│   ├── concurrency/         #   Admission limiter, cancellation, request coalescing, loop-lag monitor
│   └── routing/             #   Registry, proxy route, request pipeline, reverse proxy, admin API
├── database/                # ORM models, engine/sessions, Alembic migrations
├── job_queue/               # Job engine: task registry, jobs, Redis Streams broker, workers, scheduler, CLI
│   └── tasks/               #   Task modules (demo tasks)
├── services/
│   ├── user_service/        # Users (port 8001)
│   ├── product_service/     # Product catalogue (port 8002)
│   └── notification_service/# Notifications (port 8003)
├── scripts/
│   ├── run_all.py           # Dev launcher for all applications
│   ├── build_notes.py       # Renders notes/src/*.md to PDF
│   ├── benchmark.py         # Concurrency benchmark (writes docs/benchmarks/)
│   └── bench_upstream.py    # Minimal upstream used by the benchmark
├── notes/                   # Per-brick interview notes (PDF + Markdown source)
├── tests/
├── docs/                    # Architecture, configuration and API docs
├── requirements.txt         # Pinned runtime dependencies
└── requirements-dev.txt     # Runtime + test dependencies
```

## Documentation

- [Architecture](docs/architecture.md)
- [Configuration](docs/configuration.md)
- [API reference](docs/api.md)
- [Changelog](CHANGELOG.md)
- [Interview notes](notes/README.md): one PDF per brick with concepts, design trade-offs and Q&A

## Roadmap

| Phase | Bricks |
|---|---|
| 1. Backend foundation & gateway | ✅ 1 Foundation · ✅ 2 Reverse proxy · ✅ 3 Auth · ✅ 4 Rate limiting · ✅ 5 Load balancing |
| 2. Reliability | ✅ 6 Circuit breaker · ✅ 7 PostgreSQL · ✅ 8 Concurrency · ✅ 9 Analytics & logging |
| 3. Job queue & workers | ✅ 10 Message queue · ✅ 11 Queue engine · ✅ 12 Workers · ✅ 13 Retries & DLQ · ✅ 14 Scheduling · 15 Reliability |
| 4. Production | 16 Docker · 17 Monitoring · 18 Testing & performance · 19 Security · 20 Deployment |
