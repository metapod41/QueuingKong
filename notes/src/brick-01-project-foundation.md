# Brick 1: Project Foundation and Backend Architecture
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"QueuingKong is an API gateway and distributed job queue that I'm building from scratch in Python. In the first stage I set up the foundation: a gateway and three backend services (users, products, notifications), each running as its own FastAPI process on its own port. They share a small core library for configuration, logging, error handling and health checks, so every service behaves the same way. Settings come from environment variables and are validated at startup. Every error uses one JSON shape. Each service has separate liveness and readiness endpoints. The suite has 76 tests, including one that launches all four services as real processes and kills one to prove the others keep running."

### The 2-minute version: talk in this order

1. **Problem:** a gateway needs backend services to route to, and every service needs the same plumbing. If each service writes its own, they drift apart.
2. **Shape:** four independent processes plus a shared `core` package. The services share code, but no runtime state.
3. **Key decisions:** application factory, environment-driven config with fail-fast validation, a uniform error envelope, liveness vs readiness, the repository pattern behind dependency injection.
4. **Something that went wrong:** a Pydantic subclass silently dropped a port-range constraint. A test caught it, and I fixed it by moving the constraint into the type.
5. **Testing:** unit tests per module, plus a real multi-process integration test.
6. **What comes next:** a reverse proxy, auth, rate limiting, and so on. The foundation was designed so those slot in without rewrites.

> **Interview tip:** Interviewers remember stories, not feature lists. The Pydantic constraint bug is your best story from this brick: it shows that tests found a bug you couldn't see by reading the code.

## 2. What Was Built

| Component | Port | Responsibility |
|---|---|---|
| `core` (library) | n/a | Settings, logging, error handlers, health router, app factory, server runner |
| Gateway | 8000 | Single entry point for clients (only identity and health for now) |
| User Service | 8001 | Create, get and list users; unique username and email (case-insensitive) |
| Product Service | 8002 | Create, get and list products; exact Decimal prices; in-stock filter |
| Notification Service | 8003 | Accept notifications (202) and list or get them |
| `scripts/run_all.py` | n/a | Starts all four processes; stops all of them if one exits |

Each service has the same internal layout:

| File | Layer | Responsibility |
|---|---|---|
| `config.py` | Configuration | Settings subclass with its own env prefix and default port |
| `schemas.py` | Contract | Pydantic models for requests and responses |
| `repository.py` | Persistence | Storage behind a small interface (in memory for now) |
| `routes.py` | HTTP | Validation, status codes, mapping domain errors to HTTP errors |
| `main.py` | Composition | `build_app()` wires the pieces together; `__main__` runs the server |

---

## 3. Core Concepts

### 3.1 What an API gateway is, and why the services are separate

An **API gateway** is a reverse proxy that sits in front of many backend services and gives clients one entry point. It takes over the cross-cutting concerns that would otherwise be repeated in every service: routing, authentication, rate limiting, load balancing, caching, circuit breaking and observability. Kong, AWS API Gateway, Apigee and Envoy-based gateways are well-known examples.

The backend services are separate processes because that is what a gateway exists to manage. Separate processes give you **fault isolation** (one crash doesn't take down the rest), **independent deployment and scaling**, and **separate ownership**. The costs are network hops, partial failures and operational complexity. Later bricks (circuit breakers, retries, health checks) exist precisely to manage those costs.

### 3.2 The stack: ASGI, Uvicorn, Starlette, FastAPI, Pydantic

| Layer | What it does |
|---|---|
| **ASGI** | A specification: the interface between an async Python web server and an app. It is the async successor to WSGI. |
| **Uvicorn** | An ASGI *server*. It owns the socket, parses HTTP (with h11 or httptools) and runs the asyncio event loop. |
| **Starlette** | An ASGI *toolkit*: routing, requests and responses, middleware, exception handling, lifespan, TestClient. |
| **FastAPI** | Built on Starlette. Adds type-hint-driven validation, dependency injection and OpenAPI generation. |
| **Pydantic v2** | Data validation and serialization; its core is written in Rust. FastAPI uses it for request bodies and responses. |

**WSGI vs ASGI:** WSGI is synchronous: one request ties up one thread for its whole lifetime. ASGI is asynchronous. While a request waits on I/O (a database query, an HTTP call), the same thread serves other requests. A gateway spends most of its time waiting on downstream services, so ASGI suits it.

### 3.3 `async def` vs `def` endpoints

- FastAPI runs an `async def` endpoint **directly on the event loop**. It must never block: no `time.sleep`, no synchronous `requests` calls, no blocking database drivers. A blocking call freezes *every* request on that worker.
- FastAPI runs a plain `def` endpoint **in a thread pool** (AnyIO's, 40 threads by default), so blocking code is safe there. However, threads bring real parallel access to shared state.
- All our endpoints are `async def` and perform no blocking I/O. That is also why the in-memory repositories need no lock (see 3.9).

### 3.4 Configuration: the Twelve-Factor approach

The Twelve-Factor App says config belongs in the **environment**, not in code. The same build then runs in dev, staging and production with different settings, and secrets never live in the repository.

Our implementation:

- `pydantic-settings` reads environment variables into a **typed, validated** model.
- **Precedence**, highest first: arguments passed to the constructor, real environment variables, the `.env` file, then class defaults. (Tests rely on the first: they pass settings directly.)
- **Per-service prefixes** (`GATEWAY_`, `USER_SERVICE_`, ...) let one `.env` file configure all four apps without collisions. `extra="ignore"` lets each app skip the other apps' keys.
- **Fail-fast validation:** port must be 1-65535, environment must be one of four values, log level must be valid. A bad value stops startup with a clear message instead of misbehaving later.
- The `.env` path is resolved **relative to the project**, not the working directory, so starting a process from another folder doesn't silently skip the config.
- `.env` is git-ignored. `.env.example` documents every key and is committed.
- `get_settings()` is wrapped in `lru_cache`, which turns it into a cheap singleton. Tests skip the cache by passing settings explicitly.

### 3.5 The bug: a Pydantic subclass silently dropped a constraint

The base class declared `port: int = Field(default=8000, ge=1, le=65535)`. Each subclass redeclared `port: int = 8001` to change the default.

In Pydantic, **redeclaring a field replaces its whole definition**. The subclass field was a plain `int`, so the bounds disappeared and port 70000 was accepted. It would only have failed later, at socket bind time, with a much less helpful error.

**How it was found:** a parametrized test checked that invalid ports are rejected, and it failed for the subclasses.

**The fix:** move the constraint *into the type*:

```
Port = Annotated[int, Field(ge=1, le=65535)]

class BaseServiceSettings(BaseSettings):
    port: Port = 8000

class UserServiceSettings(BaseServiceSettings):
    port: Port = 8001      # bounds preserved
```

> **Lesson:** Constraints that belong to a *concept* (a port number) belong on a reusable type, not on one field declaration. Also, test validation through the concrete subclasses people actually use, not only the base class.

### 3.6 The application factory pattern

Each app is built by a function (`build_app(settings)`, which calls `create_app(...)`) instead of being created as a side effect of importing a module.

- **Testability:** each test builds a fresh app with its own settings and its own in-memory storage, so no global state leaks between tests.
- **Configurability:** the same code builds an app for production or for tests (for example, `seed_demo_data=False`).
- **Single place for wiring:** logging, error handlers and health routes are attached in one function, so no app can forget one.
- The module still exposes `app = build_app()`, because Uvicorn needs an import path such as `gateway.main:app`.

### 3.7 Dependency injection in FastAPI

Routes declare what they need, for example `repository: Annotated[InMemoryUserRepository, Depends(get_repository)]`. FastAPI calls `get_repository(request)` on every request, and that function reads the repository from `request.app.state`.

Benefits:

- Routes don't know where storage comes from, so switching to PostgreSQL (Brick 7) won't touch them.
- Tests can swap implementations, either through `app.dependency_overrides` or simply by building the app with a different repository.
- Dependencies can depend on other dependencies. Auth in Brick 3 will be a dependency too.

`app.state` is Starlette's per-application namespace. Storing the repository there (rather than in a module-level global) is what makes each app instance independent.

### 3.8 The repository pattern

A **repository** hides how data is stored behind domain-oriented methods (`create`, `get`, `list`). The HTTP layer depends on that interface, not on SQL or dictionaries.

- **Why now:** the storage *will* change (in-memory now, PostgreSQL in Brick 7). The repository boundary limits that change to one file per service.
- **Domain errors:** the repository raises `DuplicateUserError`, a Python exception that knows nothing about HTTP. The route translates it into a 409. Keeping HTTP out of the data layer keeps the layer reusable, for example from a background worker.
- **Not overdone:** there is no abstract base class or generic `Repository[T]` yet. One implementation doesn't justify the abstraction. When the PostgreSQL version arrives, we'll extract a `Protocol` only if it's actually needed.

### 3.9 Concurrency: why the in-memory store needs no lock

`asyncio` uses **cooperative** multitasking. A coroutine runs without interruption until it hits an `await`. Our repository methods contain no `await`, and the routes calling them are `async def`, so each `create()` (check for duplicates, then insert) runs **atomically with respect to other requests**.

This breaks if any of these change:

- **The method gains an `await` between the check and the insert:** another request can slip in, causing a check-then-act race condition.
- **The endpoint becomes `def`:** it then runs in the thread pool, so threads really do interleave and you'd need a `threading.Lock`.
- **Uvicorn runs `--workers 4`:** that is four *processes*, each with its own dictionary. Users created in one aren't visible in another, and uniqueness is no longer global.
- **The real fix for a database:** a `UNIQUE` index (on `lower(email)`) makes the *database* enforce uniqueness atomically, and the code handles the constraint violation. Checking first and inserting second is always racy across processes.

### 3.10 Health checks: liveness vs readiness

| Probe | Question | Our endpoint | When it fails, the orchestrator... |
|---|---|---|---|
| Liveness | Is the process alive and not stuck? | `GET /health` (always 200 if it can answer) | restarts the container |
| Readiness | Can it do useful work right now? | `GET /health/ready` (200 or 503) | stops routing traffic to it, without restarting it |
| Startup (Kubernetes) | Has a slow-starting app finished booting? | not needed yet | delays the other probes |

- **Why keep them separate:** if the database is down, restarting the service fixes nothing and can trigger a restart storm. Readiness lets the instance stay up but out of rotation.
- **Liveness must stay cheap and dependency-free.** If liveness checked the database, a database outage would restart every service at once.
- Readiness checks are pluggable functions. A check that *raises* counts as failed, never as a crashed probe, and the exception text is **not** returned to the client.
- **Uptime uses `time.monotonic()`**, because the wall clock can jump (NTP adjustments, manual changes, daylight saving), while the monotonic clock only moves forward. The *timestamp* uses timezone-aware UTC.

### 3.11 Error handling and information disclosure

Every non-2xx response has the same body:

```
{"error": {"status_code": 404, "message": "User 7 not found", "details": null}}
```

- **Handle Starlette's `HTTPException`, not just FastAPI's.** The router raises Starlette's version for unknown routes (404) and wrong methods (405). FastAPI's `HTTPException` subclasses it, so one handler covers both.
- **Preserve headers on errors.** A 405 must carry an `Allow` header (RFC 9110), so the handler forwards `exc.headers`.
- **422 responses don't echo input.** FastAPI's default validation error includes the submitted `input`. Ours keeps only location, message and type, so a password typed into the wrong field is never reflected back or logged.
- **500s are generic.** The traceback goes to the server log via `logger.exception`, and the client sees only "Internal server error". Leaking stack traces, file paths, SQL or library versions helps attackers map your system (OWASP: security misconfiguration and information exposure).
- **Why one shape matters:** clients write one error parser. In Brick 2, the gateway can pass service errors through unchanged and produce its own errors (such as 502 or 504) in the same format.

### 3.12 HTTP status codes used, and why

| Code | Where | Why this code and not another |
|---|---|---|
| 200 OK | GET endpoints | Standard success with a body |
| 201 Created | POST /users, /products | The resource exists once the request finishes |
| 202 Accepted | POST /notifications | Recorded but not yet *done* (delivery happens later). 201 would wrongly claim completion. |
| 404 Not Found | Unknown id or route | The resource doesn't exist |
| 405 Method Not Allowed | e.g. DELETE /health | The path exists but the method doesn't; must include an `Allow` header |
| 409 Conflict | Duplicate username or email | The request is valid, but it conflicts with the *current state* |
| 422 Unprocessable Content | Validation failures | The JSON is well-formed, but its *content* is invalid. FastAPI uses 422 by convention, even for malformed JSON. |
| 500 Internal Server Error | Unhandled exception | A server bug; the response is sanitized |
| 503 Service Unavailable | Readiness failing | Temporarily unable to serve; the client or load balancer should go elsewhere or retry |

### 3.13 Logging

- **One configuration** (`logging.config.dictConfig`) for both the application and Uvicorn. Uvicorn's loggers (`uvicorn`, `uvicorn.error`, `uvicorn.access`) have their own handlers removed and **propagate** to the root handler, so every line shares one format.
- **A filter stamps a `service` field** on every record. With four processes writing to one terminal (or one log aggregator), that is how you tell them apart.
- **`disable_existing_loggers: False` is critical.** Modules create loggers at import time (`logger = logging.getLogger(__name__)`), before `dictConfig` runs. With the default `True`, those loggers would be **silently disabled**, and errors would disappear.
- **Logs go to stdout.** Twelve-Factor treats logs as an event stream. Docker and Kubernetes collect stdout, and the app shouldn't manage log files.
- The same config is passed to `uvicorn.run(log_config=...)`, so even Uvicorn's startup messages, logged before the app is imported, use our format.
- **Brick 9** switches to structured JSON. Only `core/logging.py` changes.

### 3.14 Lifespan: startup and shutdown

FastAPI's `lifespan` is an async context manager. Code before `yield` runs at startup, and code after it runs at shutdown. Later bricks open and close Redis pools, database engines and HTTP clients there.

- **Why not `@app.on_event("startup")`:** it was deprecated, and Starlette 1.x removed the `on_startup` and `on_shutdown` parameters. Lifespan keeps setup and teardown in one place, so resources opened at startup are reliably closed.
- **Why not set up at import time:** importing a module shouldn't open network connections. It slows tests and breaks tools that only want to inspect the app.

### 3.15 Data-modelling choices

- **Decimal for money:** binary floats can't represent most decimal fractions exactly (`0.1 + 0.2 != 0.3`). `max_digits=10, decimal_places=2` rejects fractions of a cent. Pydantic serializes Decimal to JSON as a *string* (`"89.99"`), which avoids float rounding in JavaScript clients.
- **Integer IDs for users and products:** simple and readable for demos. In production they're guessable (enumeration attacks) and need central coordination.
- **UUID4 for notifications:** high volume and many future producers. A UUID needs no shared counter, can be generated anywhere, and isn't guessable.
- **Case-insensitive uniqueness:** `Alice@Example.com` and `alice@example.com` are the same mailbox in practice, so the check compares lowercased values. (Strictly, the local part of an address *may* be case-sensitive per RFC 5321, but almost no real provider treats it that way.)
- **Light email validation:** a simple regex rather than another dependency. Real verification means sending a confirmation email anyway.

### 3.16 Pagination

List endpoints take `limit` (1-100, default 50) and `offset` (>= 0).

- **Why bounded:** an unbounded list endpoint is a denial-of-service and memory risk. Clients must page.
- **Limit/offset vs cursor (keyset) pagination:** offset is simple and supports "jump to page N", but it gets slower on large tables (the database still scans the skipped rows) and can skip or duplicate items when rows are inserted mid-scroll. Cursor pagination (`WHERE id > last_seen ORDER BY id LIMIT n`) is stable and fast, but only supports next and previous. Offset is fine at this scale; cursors are the answer for large feeds.

### 3.17 Secure defaults

- **Bind to `127.0.0.1` by default,** not `0.0.0.0`. A dev server isn't exposed to the network by accident. Containers set `0.0.0.0` explicitly (Brick 16).
- **`/docs` and `/openapi.json` are disabled in production,** so the full API surface isn't published to attackers. (Hiding docs isn't real security, but it reduces exposure.)
- **Secrets stay out of git:** `.env` is ignored, and only `.env.example` with safe values is committed.
- **Errors don't echo input** and 500s are sanitized (see 3.11).

### 3.18 Dependency management

- A **virtual environment** isolates the project's packages from the system Python. (On this machine the `python` on PATH was an MSYS2 build with no pip, so the venv uses `py -3.11`.)
- **Exact pins** (`fastapi==0.165.0`) in `requirements.txt` give reproducible installs; the versions were installed and tested together. `requirements-dev.txt` adds test tooling with `-r requirements.txt`.
- **Runtime and dev dependencies are separate,** so production images don't ship pytest.
- `pyproject.toml` holds project metadata and pytest settings.
- **A limitation to admit:** pinning only the top-level packages leaves transitive dependencies (starlette, anyio, ...) floating. Tools like `pip-tools`, `uv lock` or `poetry.lock` pin the full tree with hashes.

### 3.19 Testing strategy

| Layer | Examples | Tooling |
|---|---|---|
| Unit | Settings precedence and validation, log filter, readiness logic | pytest, monkeypatch, `tmp_path` |
| In-process HTTP | All endpoints, error envelope, docs toggle | FastAPI `TestClient` |
| Async in-process | Health over a fully async client | `httpx.AsyncClient` + `ASGITransport`, pytest-asyncio |
| Integration (real processes) | Starts all four apps, calls `/health` over TCP, kills one, checks the others | `subprocess`, `httpx` |

- **Isolation:** every fixture builds a new app, and `_env_file=None` means a developer's local `.env` can't change test results. The config tests remove real `GATEWAY_*` variables with monkeypatch.
- **`TestClient` used as a context manager** runs the lifespan; without `with`, startup and shutdown are skipped.
- **`raise_server_exceptions=False`:** by default, TestClient re-raises server exceptions in the test. Turning that off lets the test see the actual 500 response a real client would get.
- **Testing what must *not* happen:** that a secret isn't in a 500 body, that input isn't echoed, that the exception name doesn't leak.
- **Free-port trick:** bind to port 0, read the port the OS assigned, close the socket. This has a small race (another process could grab the port in between), which is acceptable for tests.

### 3.20 Naming hazard: no top-level `queue` package

The original layout had a top-level `queue/` folder. Python looks in the current directory before the standard library, so a local `queue` package would **shadow** stdlib `queue`, which `logging.handlers`, `concurrent.futures`, `asyncio` internals and many libraries import. That causes confusing `ImportError`s or `AttributeError`s far from the real cause. The job queue will live in `job_queue/` instead. The same hazard applies to naming a file `logging.py`, `json.py` or `email.py` at the top level. (`core/logging.py` is safe because it is inside a package and is imported as `core.logging`.)

---

## 4. Architecture Decisions: Why A, Not B?

### Why four separate processes instead of one app with four routers?

**Chosen:** separate processes. **Rejected:** a single FastAPI app that mounts every router.

A gateway exists to route between *independent* services. If everything lived in one process, there would be nothing to proxy, no partial failures, no network latency, and the circuit breakers, health checks and load balancing in later bricks would have nothing real to work against. Separate processes also give fault isolation (shown by the integration test that kills one service). **Trade-off:** more moving parts to start, which `run_all.py` and later Docker Compose handle.

### Why a shared `core` package instead of copying code into each service?

Copies drift: one service ends up with a different error format, another loses the service name in its logs. One package means one fix reaches everyone. **The counter-argument:** in real microservice organizations, a shared library couples release cycles, because every service must upgrade together. That is acceptable in a monorepo with a single team. At larger scale you'd version the library or share only *contracts* (such as the error schema), not code.

### Why pydantic-settings instead of `os.getenv` everywhere?

`os.getenv` returns untyped strings or `None`, scatters config reads across the codebase, and fails late. A settings class gives one documented place for all config, type conversion (`"true"` to `True`, `"8001"` to `8001`), validation at startup, and IDE autocompletion. **Alternative considered:** `python-decouple` or `dynaconf`; but pydantic-settings is already in the FastAPI/Pydantic ecosystem.

### Why environment variables instead of a YAML or JSON config file?

Environment variables are how every deployment platform (Docker, Kubernetes, CI, PaaS) injects configuration and secrets. Files must be mounted and templated per environment. We still support a `.env` file for local convenience. **Trade-off:** environment variables are flat; deeply nested configuration (such as a route table) is awkward in them. Brick 2's service registry may need a structured source.

### Why an application factory instead of a module-level `app = FastAPI()` with routes attached at import?

Import-time construction creates one global app shared by every test, so state leaks between them. It also can't vary configuration without monkeypatching. A factory gives fresh, configurable instances and keeps the wiring in one place.

### Why store the repository in `app.state` and inject it with `Depends`, instead of a module-level global?

A global is shared by every app instance in the process, so two test apps would see each other's users (the `test_each_app_instance_has_its_own_storage` test proves they don't). `app.state` scopes the store to one app, and `Depends` keeps the routes decoupled from where it lives.

### Why the repository pattern now, instead of calling a dictionary from the routes?

The storage will change in Brick 7. With a repository, that change touches `repository.py` and `main.py`, not every route. **Not overdone:** no abstract base class or generic repository, because one implementation doesn't justify an interface yet.

### Why separate liveness and readiness endpoints instead of a single `/health`?

They trigger different actions: a restart versus removal from traffic. Combining them causes either restart storms (when a dependency outage restarts healthy processes) or zombie instances (alive but unable to work, yet still receiving traffic).

### Why a custom error envelope instead of FastAPI's default `{"detail": ...}`?

FastAPI's defaults are inconsistent: `detail` is a string for HTTP errors and a list for validation errors, and validation errors echo input. A single shape with an explicit `status_code` is easier for clients and for the gateway, and it's safer. **Alternative:** RFC 9457 "Problem Details" (`application/problem+json`, with `type`, `title`, `status`, `detail`). It's a strong option and worth naming in an interview; we can adopt it later because only `core/errors.py` would change.

### Why `async def` endpoints instead of `def`?

The future gateway does async I/O (httpx, redis.asyncio, async SQLAlchemy), so the codebase is async-first. With `def`, every request would also take a thread from a limited pool. Async on one event loop scales to thousands of concurrent waiting requests with low memory. **Caveat:** async only helps if *everything* in the request path is non-blocking.

### Why Uvicorn instead of Gunicorn or Hypercorn?

Uvicorn is the de facto standard ASGI server for FastAPI, is fast (with optional uvloop and httptools), and supports `--workers`. Gunicorn is a WSGI process manager; it can supervise Uvicorn workers (`-k uvicorn.workers.UvicornWorker`) in production, though Uvicorn's own `--workers` now covers the common case. Hypercorn adds HTTP/2 and HTTP/3, which we don't need.

### Why `Decimal` instead of `float` for prices?

Floats are binary approximations, so money arithmetic accumulates rounding errors. **Alternative:** store integer cents (`price_cents: int`), common in payment systems such as Stripe. It's equally correct, but less readable in a demo API.

### Why UUIDs for notifications but integers for users and products?

Integers are readable and fine for low-volume, single-writer data. Notifications will be produced at high volume by many workers, where a shared counter needs coordination, and UUIDs can be generated anywhere without collisions. **Downside of UUID4:** random values fragment B-tree indexes. UUIDv7 (time-ordered) fixes that, and is a good thing to mention.

### Why 202 for notifications instead of 201?

201 means the resource was *created* and the work is complete. Sending a notification is asynchronous; it's *accepted for processing*. 202 is honest about that, and it is the contract the job queue will fulfil in Phase 3.

### Why validate config at startup (fail fast) instead of using defaults when a value is invalid?

Silently falling back hides mistakes. A service running on the wrong port, or in "development" mode in production, is far harder to diagnose than one that refuses to start with "GATEWAY_PORT: Input should be less than or equal to 65535".

### Why bind to 127.0.0.1 by default instead of 0.0.0.0?

Secure by default. `0.0.0.0` exposes the dev server on every network interface, including public Wi-Fi. Production containers opt in explicitly.

### Why pin exact versions instead of ranges like `fastapi>=0.100`?

Reproducibility: the same install today and in six months. Ranges let a new release break the build silently. **Trade-off:** you must upgrade deliberately; tools like Dependabot or Renovate automate that.

### Why a real multi-process integration test instead of only TestClient tests?

TestClient calls the app in-process. It never exercises `python -m ...` entry points, Uvicorn, port binding, environment loading in a child process, or process independence. The deliverable was "the services run independently", so the test proves exactly that.

### Why `run_all.py` instead of Docker Compose right now?

Docker is Brick 16. Until then, a small, dependency-free launcher gives a one-command dev workflow, and it shuts down all the services if one dies so a crash isn't hidden. It'll stay useful for running without Docker.

### Why in-memory storage instead of starting with a database?

The brick plan deliberately introduces PostgreSQL in Brick 7. Starting in memory keeps Brick 1 focused on architecture, and the repository boundary makes the later swap cheap.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What is an API gateway, and what problems does it solve?

A single entry point in front of multiple backend services. It centralizes cross-cutting concerns (routing, authentication, rate limiting, load balancing, caching, TLS termination, circuit breaking, logging and metrics), so each service doesn't have to implement them. Clients see one stable API while the backend topology changes freely. **Risks:** it can become a single point of failure and a bottleneck, so you scale it horizontally and keep it stateless (shared state lives in Redis).

### Q2. API gateway vs load balancer vs reverse proxy?

A **reverse proxy** forwards client requests to servers and hides them (Nginx). A **load balancer** is a reverse proxy focused on spreading traffic across instances of the *same* service, at layer 4 (TCP) or layer 7 (HTTP). An **API gateway** is a layer-7 reverse proxy with API-aware features: routing to *different* services by path, authentication, rate limiting, request transformation and analytics. Every gateway is a reverse proxy; not every reverse proxy is a gateway.

### Q3. What is ASGI, and how is it different from WSGI?

Both are interfaces between Python web servers and applications. WSGI is synchronous: one request per thread for its whole lifetime, and no WebSockets. ASGI is asynchronous: an app is an async callable `(scope, receive, send)`. It supports long-lived connections (WebSockets, streaming) and lets one thread interleave many requests while they wait on I/O.

### Q4. What's the difference between `async def` and `def` path operations in FastAPI?

`async def` runs on the event loop and must not block; `def` runs in a thread pool, where blocking is fine. Calling a blocking function (such as `requests.get` or `time.sleep`) inside `async def` stalls *every* concurrent request on that worker. That is the most common FastAPI performance bug.

### Q5. What is Pydantic used for here?

Three things. Validating and parsing request bodies and query parameters (with automatic 422 responses). Shaping and serializing responses (`response_model` also filters out fields you didn't declare, which prevents data leaks). And typed settings from environment variables, via pydantic-settings.

### Q6. What is the Twelve-Factor App, and which factors does this brick apply?

A methodology for cloud-native services. Applied here: **III Config** (in the environment), **II Dependencies** (declared and isolated: requirements files and a venv), **VI Processes** (stateless processes; ours have in-memory state for now, which is a known limitation), **VII Port binding** (each service exports HTTP on its own port), **X Dev/prod parity**, and **XI Logs** (an event stream to stdout).

### Q7. What does `lru_cache` do on `get_settings()`, and what's the catch?

It memoizes the first call, so settings are parsed once and reused; it works as a lazy singleton. **The catch:** values are frozen, so changing environment variables later has no effect unless you call `get_settings.cache_clear()`. Our tests avoid the cache entirely by passing settings to `build_app()`.

### Q8. Liveness vs readiness: what's the difference?

Liveness asks "is the process alive?"; failing it causes a restart. Readiness asks "can it serve traffic right now?"; failing it removes the instance from load balancing without restarting it. Liveness must not depend on external systems, or a database outage restarts every service at once.

### Q9. Why use `time.monotonic()` for uptime?

The wall clock (`time.time()`) can jump backwards or forwards because of NTP corrections or manual changes, which would produce negative or wrong durations. The monotonic clock only increases, which makes it right for measuring elapsed time. Use wall-clock UTC only for *timestamps*.

### Q10. Why is a 405 response required to include an `Allow` header?

RFC 9110 requires a 405 to list the methods the resource supports, so clients can correct themselves. Our error handler forwards the exception's headers to keep that behaviour while changing the body format.

### Q11. Why 409 for a duplicate username, and not 400 or 422?

The request itself is valid (well-formed, correct types); it conflicts with the *current state* of the server. 422 is for content that's invalid on its own; 409 is for conflicts with existing resources. Some APIs use 400 for everything, which is less informative.

### Q12. What is `.env.example` for, and why not commit `.env`?

`.env` holds real local values, possibly secrets, so committing it leaks them permanently (git history is forever). `.env.example` documents every variable with safe defaults, so a new developer can run `cp .env.example .env` and start.

#### Intermediate

### Q13. Walk me through what happens when a client calls `GET /users/7`.

1. Uvicorn accepts the TCP connection, parses the HTTP request, and calls the app via ASGI.
2. Starlette's router matches `/users/{user_id}`. FastAPI converts `"7"` to an `int`; if the value isn't numeric, it returns a 422 in our envelope.
3. FastAPI resolves dependencies: `get_repository(request)` returns the repository from `app.state`.
4. The handler calls `repository.get(7)`. If that returns `None`, the handler raises `HTTPException(404)`, which our handler turns into the error envelope.
5. Otherwise the returned `User` is validated against `response_model` and serialized to JSON (datetimes in ISO 8601), and Uvicorn writes the response and an access-log line.

### Q14. How do you guarantee that every service returns the same error format?

The handlers are registered centrally in `core.errors` and attached by `create_app()`, which every app uses. They cover Starlette's `HTTPException` (which includes FastAPI's subclass and the framework's own 404s and 405s), `RequestValidationError`, and a catch-all `Exception`. Tests check the exact envelope keys for 404, 405, 409, 422 and 500.

### Q15. How do you prevent internal details from leaking in error responses?

Unhandled exceptions go to a catch-all handler that logs the full traceback server-side and returns only "Internal server error". Validation errors drop the `input` field. Readiness-check exceptions become `false` without their message. Tests assert that a planted secret and the exception class name are absent from responses.

### Q16. Your in-memory repository has no lock. Is that a race condition?

Not as written. The routes are `async def`, and the repository methods never `await`, so on a single-threaded event loop each method runs to completion without interruption. It *becomes* a race if a method gains an `await` between the duplicate check and the insert, if the endpoints become `def` (thread pool), or if you run multiple Uvicorn workers (separate processes, separate dictionaries). With a database, the correct fix is a `UNIQUE` constraint plus handling the integrity error, because check-then-insert is never safe across processes.

### Q17. What happens if you run `uvicorn services.user_service.main:app --workers 4`?

You get four independent processes, each with its own in-memory repository. A user created through one worker is invisible to the others, and the uniqueness check is per process. This is why services must be stateless, with state in a shared store (PostgreSQL in Brick 7, Redis in Brick 4).

### Q18. Why does `uvicorn.run(..., reload=True)` need an import string rather than the app object?

Reload works by running the server in a child process that is restarted when files change. The child must *import* the app fresh, and you can't pass a live object across process boundaries, so Uvicorn needs `"module:attribute"`.

### Q19. Why set `disable_existing_loggers` to `False` in `dictConfig`?

Loggers are created at import time (`logging.getLogger(__name__)`), often before logging is configured. The default `True` disables every logger that exists at configuration time and isn't named in the config, so those modules' logs, including error logs, would silently vanish.

### Q20. How do the Uvicorn logs end up in your format?

We remove the handlers on `uvicorn`, `uvicorn.error` and `uvicorn.access` and set `propagate: True`, so their records flow to the root logger's handler, which applies our formatter and `ServiceNameFilter`. We also pass the same config to `uvicorn.run(log_config=...)` so the earliest startup lines match.

### Q21. What is the lifespan protocol, and why use it?

An ASGI mechanism that signals the app at startup and shutdown. In FastAPI it's an async context manager: setup before `yield`, teardown after it. It pairs the acquisition and release of resources (connection pools, HTTP clients), which guarantees cleanup. `on_event` handlers were deprecated, and Starlette 1.x removed `on_startup` and `on_shutdown`.

### Q22. How did you keep tests isolated from each other and from the developer's machine?

Each test builds a new app (factory), so storage is fresh. Settings are constructed with `_env_file=None` so a local `.env` can't affect them. Config tests delete real `GATEWAY_*` and similar variables with monkeypatch. The integration test uses OS-assigned free ports, so it doesn't collide with a dev server already running on 8000.

### Q23. TestClient vs `httpx.AsyncClient` with `ASGITransport`: when would you use each?

`TestClient` is synchronous and convenient; it runs the app in a background event loop and, used as a context manager, triggers the lifespan. `AsyncClient` + `ASGITransport` lets tests themselves be `async`, which you need when the test must `await` other async code (for example, the Redis client in Brick 4). Note that `ASGITransport` does *not* run the lifespan by itself.

### Q24. Why does the product price come back as a string?

Pydantic v2 serializes `Decimal` to a JSON string to preserve exactness: a JSON number would be parsed into a float by most clients (JavaScript in particular), losing precision. Clients should send prices as strings too.

#### Advanced and system design

### Q25. How would you evolve this foundation into a production microservice platform?

Put service discovery and routing in the gateway (Brick 2). Centralize authentication there (Brick 3). Move shared state to Redis and PostgreSQL so services are stateless and horizontally scalable (Bricks 4 and 7). Wire readiness probes into load balancing (Brick 5) and circuit breakers (Brick 6). Add structured logs with correlation IDs (Brick 9) and Prometheus metrics (Brick 17). Containerize with health checks (Brick 16) and orchestrate with Kubernetes or Compose behind TLS (Brick 20).

### Q26. The gateway is a single point of failure. How do you address that?

Run multiple stateless gateway instances behind a layer-4 load balancer or DNS. Keep all shared state (rate-limit counters, caches, the service registry) in external stores such as Redis, so any instance can serve any request. Make health probes drive automatic replacement. Within each instance, use timeouts and circuit breakers so one slow backend can't exhaust the gateway's resources.

### Q27. Shared library vs duplicated code across microservices: what are the trade-offs?

A shared library gives consistency and one place to fix bugs, but it couples services: a breaking change forces coordinated upgrades, and dependency versions must align. Duplication allows independent evolution at the cost of drift. Common middle grounds: version the library semantically, share only *contracts* (OpenAPI or JSON schemas), or push the shared concerns into the infrastructure layer (gateway or service mesh), which is partly what QueuingKong does.

### Q28. How would you make uniqueness of email correct across multiple service instances?

Enforce it in the database, with a unique index on a normalized column (for example `UNIQUE (lower(email))` in PostgreSQL, or a `citext` column). Insert directly, catch the integrity error, and map it to 409. Don't check and then insert: two instances can both pass the check before either inserts (a TOCTOU race).

### Q29. Offset vs cursor pagination: which would you choose for a large notifications feed?

Cursor (keyset) pagination. An offset makes the database walk and discard N rows, so deep pages get slow, and concurrent inserts shift pages, causing duplicates or skipped items. A cursor (`WHERE created_at < :last ORDER BY created_at DESC LIMIT n`, with a tiebreaker on id) is index-friendly and stable. Use offset only when users need "jump to page N" on small datasets.

### Q30. UUIDv4 vs auto-increment vs UUIDv7 vs Snowflake IDs?

Auto-increment is compact, ordered and index-friendly, but guessable and needs a central sequence. UUIDv4 is generated anywhere and unguessable, but random, so it fragments B-tree indexes and is 16 bytes. UUIDv7 is time-ordered and globally unique, combining the advantages of both; it's a good default today. Snowflake-style IDs are 64-bit, time-ordered and include a machine ID; they need worker-ID coordination.

### Q31. How should health checks behave under partial dependency failure?

Liveness stays green while the process works. Readiness reports per-dependency results and fails only on *hard* dependencies (without the database, the service can't do anything). Soft dependencies (a cache) should degrade gracefully instead of making the service unready. Checks need short timeouts so a hanging dependency doesn't hang the probe. And cache the result briefly if probes are frequent and the checks are expensive.

### Q32. Why does ASGI help a gateway specifically?

A gateway's work is mostly *waiting*: for downstream responses, Redis and the database. With async I/O, one process holds thousands of in-flight requests with small memory overhead, instead of one thread per request. CPU-bound work gains nothing from async, so you'd still scale across cores with multiple workers or processes.

#### Scenario and debugging

### Q33. A service starts but logs nothing from your modules, only Uvicorn's lines. What would you check?

Check whether `dictConfig` ran with `disable_existing_loggers=True` (module loggers got disabled). Check whether a logger's level is higher than the messages. Check whether `propagate` is off on a logger that has no handlers of its own. Check whether another library reconfigured logging after us. Then confirm the root handler's level and stream.

### Q34. The server accepted `GATEWAY_PORT=70000` and crashed on bind. Explain the cause.

This was our real bug. The subclass redeclared `port: int = 8000`, which replaced the parent's constrained field. The fix was `Port = Annotated[int, Field(ge=1, le=65535)]`, reused by every class, plus parametrized tests that validate through the concrete subclasses.

### Q35. A colleague added `requests.get(...)` inside an `async def` endpoint, and latency spiked for all endpoints. Why?

`requests` is blocking, so it froze the event loop. While it waits, no other coroutine on that worker runs, so *every* request on the worker stalls. Fix: use `httpx.AsyncClient` and `await` it; or make the endpoint `def` (thread pool); or wrap the call with `run_in_threadpool` / `asyncio.to_thread`.

### Q36. Tests pass locally but fail on a teammate's machine with odd port and environment values. Likely cause?

Their local `.env` or shell environment is leaking into the settings. Our tests pass `_env_file=None` and clear prefixed variables with monkeypatch to prevent exactly that. Another candidate: something already listening on ports 8000-8003. The integration test avoids that by asking the OS for free ports.

### Q37. Importing your project suddenly raises errors inside `concurrent.futures`. What happened?

Something probably shadows a standard-library module, most likely a top-level `queue.py` or `queue/` package. Python found the local one first. Rename it (we use `job_queue/`) and delete stale `__pycache__` folders.

### Q38. A unit test for a 500 error raises the exception instead of returning a response. Why?

By default, Starlette's `TestClient` re-raises server exceptions so bugs are obvious in tests. To assert on the actual 500 response, construct it with `raise_server_exceptions=False`.

#### Project and behavioural

### Q39. What was the hardest part of this brick?

A good answer focuses on design rather than difficulty. For example: making the plumbing truly shared without over-abstracting; deciding what belongs in `core` (identical everywhere) and what stays per service (business logic, settings); and the subtle Pydantic constraint bug, which only a test through the subclasses revealed.

### Q40. What would you do differently, or what are the known limitations?

In-memory state is lost on restart and isn't shared between workers. Top-level-only pins leave transitive dependencies floating (a lock file would fix that). Log timestamps are local time while the API uses UTC (Brick 9 aligns them). Light email validation. Docs are disabled in production but not authenticated in other environments. Clients can still bypass the gateway and call services directly until Brick 2 adds routing (and network isolation in Docker in Brick 16).

### Q41. How did you decide what *not* to build in this brick?

I followed the brick boundaries strictly: no request forwarding, authentication, Redis or database. I added only what the foundation needs, plus minimal business endpoints so Brick 2 has something real to route to. I avoided speculative abstractions such as an abstract repository interface or a plugin system until a second implementation exists.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Gateway purpose | One entry point; centralizes routing, auth, rate limits, resilience, observability |
| ASGI vs WSGI | Async callable interface vs one-thread-per-request synchronous interface |
| `async def` rule | Never block the event loop; use `def` or `to_thread` for blocking code |
| Config | Environment variables, typed with pydantic-settings, prefixed per service, validated at startup |
| Precedence | Constructor args > environment > `.env` > defaults |
| Pydantic gotcha | Redeclaring a field replaces it; put constraints in an `Annotated` type |
| App factory | Fresh, configurable app per call, so tests are isolated |
| DI | `Depends(get_repository)` reads from `app.state`; routes are decoupled from storage |
| Repository | Domain methods hide storage; raises domain errors, not HTTP errors |
| No lock needed | Cooperative asyncio + no `await` inside methods = atomic per request |
| Breaks when | an `await` is added mid-operation, `def` endpoints, multiple workers, multiple instances |
| Liveness / readiness | Restart if dead / remove from traffic if not ready (503) |
| Uptime clock | `time.monotonic()` (can't jump backwards) |
| Error envelope | `{"error": {status_code, message, details}}` for every non-2xx |
| 422 safety | Don't echo input; keep location, message, type |
| 500 safety | Log the traceback server-side; return a generic message |
| Status codes | 201 created, 202 accepted (async), 409 conflict, 422 invalid content, 503 not ready |
| Logging | One `dictConfig`; Uvicorn loggers propagate; `service` filter; stdout |
| `disable_existing_loggers` | Must be False, or import-time loggers go silent |
| Lifespan | Setup before `yield`, teardown after; replaces `on_startup` |
| Money | `Decimal` (or integer cents), never float; serialized as a string |
| IDs | int (readable), UUID4 (no coordination), UUIDv7 (ordered + unique) |
| Pagination | Bounded limit/offset now; cursor for large feeds |
| Secure defaults | 127.0.0.1 bind, docs off in prod, `.env` ignored |
| Stdlib shadowing | Never name a top-level package `queue`, `logging` or `json` |
