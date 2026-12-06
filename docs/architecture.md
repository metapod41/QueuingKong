# Architecture

This document describes QueuingKong as it currently exists. It is updated as each brick lands.

## Foundation (Brick 1)

```mermaid
flowchart TB
    subgraph core["core (shared library, not a process)"]
        CFG[config.py<br/>BaseServiceSettings]
        LOG[logging.py<br/>configure_logging]
        ERR[errors.py<br/>exception handlers]
        HLT[health.py<br/>health router]
        FAC[app_factory.py<br/>create_app]
        SRV[server.py<br/>run_server]
        FAC --> CFG & LOG & ERR & HLT
    end

    GW["gateway<br/>:8000"]
    US["user_service<br/>:8001"]
    PS["product_service<br/>:8002"]
    NS["notification_service<br/>:8003"]

    GW & US & PS & NS -- "build app with" --> FAC
    GW & US & PS & NS -- "run with" --> SRV
```

There are four **independent processes**. They share code through the `core` package, but no runtime state. Each one has its own port, configuration, memory and lifecycle, and stopping one has no effect on the others (an integration test checks this).

### Why a shared `core` package?

Every process needs the same plumbing. Duplicating it in four places would let the copies drift apart: one service's errors would look different from another's, or its logs would lack the service name. With `core`, a single change (for example, the switch to JSON logs in Brick 9) reaches every application at once.

`core` only holds code that is genuinely the same everywhere. Each application keeps its own business logic and its own settings class.

### Anatomy of an application

Each backend service uses the same layered layout:

| File | Responsibility |
|---|---|
| `config.py` | Settings subclass with the service's env prefix and default port |
| `schemas.py` | Pydantic models for request and response bodies |
| `repository.py` | Storage. In-memory for now, PostgreSQL in Brick 7 |
| `routes.py` | HTTP layer: validation, status codes, mapping domain errors to HTTP |
| `main.py` | `build_app()` factory plus a module-level `app` and `__main__` runner |

Routes never touch storage directly. They receive the repository through a FastAPI dependency (`Depends(get_repository)`), which reads it from `app.state`. Two consequences:

- Every `build_app()` call gets its **own** repository, so tests are isolated without any global reset logic.
- Replacing the in-memory repository with a database-backed one in Brick 7 changes `repository.py` and `main.py`, but not the routes.

### Request lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant U as Uvicorn
    participant F as FastAPI app
    participant R as Route handler
    participant Repo as Repository

    C->>U: HTTP request
    U->>F: ASGI call
    F->>F: Match route, validate input (Pydantic)
    alt validation fails
        F-->>C: 422 {"error": {...}}
    else valid
        F->>R: call handler with dependencies
        R->>Repo: create/get/list
        Repo-->>R: domain object or None / DomainError
        alt not found / conflict
            R-->>C: 404 / 409 {"error": {...}}
        else success
            R-->>C: 200 / 201 / 202 JSON
        end
    end
    Note over F: Any unhandled exception → logged with traceback,<br/>client receives a generic 500 envelope
```

### Application lifecycle

`create_app()` configures logging immediately and builds the app. The FastAPI `lifespan` context logs startup and shutdown. Later bricks will open and close Redis pools, database engines and HTTP clients there, which is why lifespan (rather than import-time setup) is the extension point. Starlette 1.x has removed the old `on_startup`/`on_shutdown` hooks, so lifespan is also the only supported mechanism.

### Health model

| Endpoint | Question it answers | Fails when |
|---|---|---|
| `GET /health` | Is the process alive and serving? | Never, if it can respond at all |
| `GET /health/ready` | Can it do useful work right now? | Any registered readiness check fails or raises (→ 503) |

Keeping the two apart matters for orchestrators and load balancers. A failed *liveness* probe leads to a restart. A failed *readiness* probe only means "don't send traffic". If a service's database is down, restarting the service does not help, but routing traffic away from it does. No readiness checks exist yet. Redis (Brick 4) and PostgreSQL (Brick 7) will register them, and the load balancer (Brick 5) will consume them.

### Error contract

Every non-2xx response from every application has the same body:

```json
{"error": {"status_code": 404, "message": "User 7 not found", "details": null}}
```

- **404/405** from unknown routes or wrong methods use the same envelope (Starlette's own `HTTPException` is handled, not just FastAPI's).
- **422** `details` lists the location, message and type of each failed field. The submitted input is deliberately **not** echoed back, so a mistyped secret is not reflected into responses or logs.
- **500** is always the generic `"Internal server error"`. The traceback goes to the server log only.

A uniform contract will let the gateway (Brick 2+) treat errors from any service the same way, and pass them through unchanged.

## Reverse proxy and routing (Brick 2)

Clients now talk only to the gateway. It decides which service owns a request's path and forwards the request over a pooled async HTTP client.

```mermaid
flowchart LR
    C([Client]) -->|"GET /api/users/7"| GW
    subgraph GW["Gateway :8000"]
        direction TB
        R["Starlette router<br/>(gateway routes first)"] --> PR["ProxyRoute.matches()<br/>asks the registry"]
        PR --> REG[("ServiceRegistry<br/>longest-prefix match")]
        PR --> RP["ReverseProxy.forward()<br/>headers, timeout, errors"]
        RP --> POOL["httpx.AsyncClient<br/>connection pool"]
        ADM["/admin/services"] --> REG
    end
    POOL -->|"GET /users/7"| US["User Service :8001"]
    POOL --> PS["Product Service :8002"]
    POOL --> NS["Notification Service :8003"]
```

### Components

| Module | Responsibility |
|---|---|
| `gateway/routing/models.py` | `ServiceRoute`: one validated, immutable route definition, used by both the startup config and the admin API |
| `gateway/routing/registry.py` | `ServiceRegistry`: register, replace, deregister, and `resolve(path)` with longest-prefix matching on whole segments |
| `gateway/routing/route.py` | `ProxyRoute`: a custom Starlette route that claims a request only when the registry owns its path; rejects path-traversal attempts |
| `gateway/routing/proxy.py` | `ReverseProxy`: builds the upstream request, streams the response back, maps transport failures to 502, 503 and 504 |
| `gateway/routing/admin.py` | `/admin/services` CRUD API for runtime registration |
| `gateway/main.py` | Wiring: registry from settings, shared HTTP client opened and closed in the lifespan, proxy route appended last |

### Routing rule

The matched prefix is **replaced** by the upstream URL's path, and the rest of the path and the raw query string are appended unchanged:

| Request | Route | Forwarded to |
|---|---|---|
| `GET /api/users/7?x=1` | `/api/users` -> `http://127.0.0.1:8001/users` | `GET http://127.0.0.1:8001/users/7?x=1` |
| `GET /api/users` | same | `GET http://127.0.0.1:8001/users` |
| `GET /api/usersx` | none (prefixes match whole segments) | gateway 404 |

When prefixes are nested (`/api/users` and `/api/users/admin`), the longest one wins, whatever the registration order.

### Request flow

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Router
    participant P as ProxyRoute
    participant X as ReverseProxy
    participant U as Upstream

    C->>R: GET /api/users/7
    R->>R: gateway routes (/, /health, /admin) - no match
    R->>P: matches(scope)?
    P->>P: registry.resolve(raw path) -> RouteMatch
    P-->>R: FULL (+ match in scope)
    R->>P: handle()
    P->>P: reject dot segments / backslash / NUL -> 400
    P->>X: forward(request, match)
    X->>X: strip hop-by-hop, set Host + X-Forwarded-*, pick timeout
    X->>U: GET /users/7 (pooled connection)
    alt connect refused
        X-->>C: 502 envelope
    else timeout
        X-->>C: 504 envelope
    else pool exhausted
        X-->>C: 503 envelope
    else response
        U-->>X: status + headers
        X->>X: strip hop-by-hop, rewrite Location
        X-->>C: status + headers, body streamed chunk by chunk
    end
```

### Why a custom route rather than a catch-all endpoint

A `/{path:path}` catch-all would also match `DELETE /health`, turning the correct 405 into a proxy 404, and it would pull every unknown path into the proxy. `ProxyRoute.matches()` returns `Match.FULL` only for registered prefixes. Everything else falls through to Starlette's normal 404/405 handling. The match result is stored in the request scope, so `handle()` doesn't resolve it again; the registry could change between the two calls.

### Header handling

| Direction | Removed | Set by the gateway |
|---|---|---|
| Client to upstream | hop-by-hop headers (`Connection`, `Keep-Alive`, `TE`, `Upgrade`, `Proxy-*`, `Transfer-Encoding`, `Trailer`, plus anything named in `Connection`), `Host`, `Content-Length`, client-supplied `X-Forwarded-Host/Proto/Prefix` | `Host` (upstream), `X-Forwarded-For` (appended), `X-Forwarded-Host`, `X-Forwarded-Proto`, `X-Forwarded-Prefix` |
| Upstream to client | hop-by-hop headers | `Location` rewritten when it points inside the route's upstream space |

Repeated headers such as multiple `Set-Cookie` lines are preserved.

### Bodies

- **Request bodies are buffered.** They have a known length and can be replayed by Brick 6's retries. Bounding the buffer's size is Brick 19's job.
- **Response bodies are streamed** with `aiter_raw()`, unmodified (a gzip body stays gzip). The upstream connection is released in a `finally` block, so it's returned to the pool even when the client disconnects mid-download.
- **An upstream failure after the headers have been sent can't become a 502.** The gateway aborts the connection, so the client sees a truncated response instead of a falsely complete one.

### Failure mapping

| Upstream failure | Gateway response |
|---|---|
| Connection refused or DNS failure | 502 `Service '<name>' is unavailable` |
| Malformed response or connection reset | 502 `Service '<name>' returned an invalid response` |
| Connect, read or write timeout | 504 `Service '<name>' did not respond in time` |
| Local connection pool exhausted | 503 `Gateway is at capacity for service '<name>'` |
| Upstream 4xx/5xx | Passed through unchanged |

Error messages name the service but never its internal address.

### State and concurrency

The registry is in-memory and per process; each gateway instance has its own copy. Routes are immutable, and registry methods never `await`, so a lookup is atomic, and an in-flight request keeps the route it resolved even if that route is replaced. Sharing the registry between instances needs persistent storage (Brick 7).

## Planned evolution

| Brick | Architectural change |
|---|---|
| 3–6 | Auth, rate limiting, load balancing and circuit breaking added to the gateway's request pipeline |
| 7 | Repositories move to PostgreSQL |
| 10–15 | A job queue package and worker processes are added alongside the gateway |

## Naming note: no top-level `queue` package

The original target layout includes a top-level `queue/` directory. A top-level package called `queue` would **shadow Python's standard-library `queue` module**, which `logging.handlers`, `concurrent.futures` and many third-party libraries import. This breaks things in confusing ways. When the job queue is introduced (Brick 10) it will live in `job_queue/` instead.
