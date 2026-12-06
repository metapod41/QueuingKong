# Changelog

All notable changes to QueuingKong are recorded here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
