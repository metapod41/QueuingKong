# Changelog

All notable changes to QueuingKong are recorded here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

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
