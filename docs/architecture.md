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

## Authentication and authorization (Brick 3)

The gateway is now the single place where callers are identified and permissions are checked. Backend services receive a verified identity in headers and never see credentials.

```mermaid
flowchart LR
    C([Client]) -->|"Bearer JWT or X-API-Key"| GW
    subgraph GW["Gateway"]
        direction TB
        A["authenticate_headers()<br/>exactly one credential"] --> S["AuthService<br/>verify JWT or API key<br/>load current user"]
        S --> P["authorize_route()<br/>public / roles / write_roles"]
        P --> X["ReverseProxy<br/>strip credentials<br/>add X-User-*"]
        S --- U[("Users")]
        S --- K[("API keys<br/>SHA-256 of secret")]
    end
    X -->|"X-User-Id, X-User-Roles, ..."| SVC["Service"]
```

### Components (`gateway/auth/`)

| Module | Responsibility |
|---|---|
| `models.py` | `Role` (admin implies user), `UserRecord`, `ApiKeyRecord`, `Principal` (the authenticated caller of one request) |
| `schemas.py` | HTTP bodies; password rules (12-128 characters, must not contain the username) |
| `passwords.py` | Argon2id via pwdlib, run in worker threads behind a `CapacityLimiter`; dummy-hash timing equalization |
| `tokens.py` | JWT issue and verify: pinned algorithm, required claims, `iss`/`aud` checks, 5 s clock-skew leeway |
| `api_keys.py` | `qk_<key_id>_<secret>` format; SHA-256 storage; constant-time comparison |
| `repository.py` | In-memory users and API keys (PostgreSQL in Brick 7) |
| `service.py` | `AuthService`: register, login, authenticate, manage keys and users |
| `dependencies.py` | `authenticate_headers()` (the one credential parser), `get_current_principal`, `require_roles(...)` |
| `policy.py` | `authorize_route()`: route-level RBAC for proxied requests |
| `errors.py` | Domain errors mapped to 401/403/404/409 with `WWW-Authenticate` (RFC 6750) |
| `routes.py`, `admin_users.py` | `/auth/*` and `/admin/users` endpoints |

### Two kinds of credentials

| | JWT access token | API key |
|---|---|---|
| Obtained from | `POST /auth/token` (username and password) | `POST /auth/api-keys` (requires a JWT) |
| Sent as | `Authorization: Bearer <token>` | `X-API-Key: qk_<id>_<secret>` |
| Lifetime | 15 min (configurable) | Until revoked, or optional expiry (1-365 days) |
| Stored by the gateway | Nothing (signed, self-contained) | SHA-256 of the secret only |
| Revocation | Disable the user (checked on every request) | `DELETE /auth/api-keys/{id}` |
| Intended for | Interactive sessions | Scripts, CI, service-to-service |

A request must carry **exactly one** credential; sending both is rejected rather than guessing which identity to use.

### Request flow on a proxied route

```mermaid
sequenceDiagram
    participant C as Client
    participant P as ProxyRoute
    participant A as AuthService
    participant Pol as authorize_route
    participant U as Upstream

    C->>P: GET /api/products (Bearer ...)
    P->>A: authenticate_headers()
    alt bad or expired credential
        A-->>C: 401 + WWW-Authenticate: Bearer error="invalid_token"
    end
    A->>A: verify signature/claims, load user (must exist and be enabled)
    A-->>P: Principal(roles = current roles, expanded)
    P->>Pol: authorize(principal, route, method)
    alt anonymous on private route
        Pol-->>C: 401 + WWW-Authenticate: Bearer
    else missing role
        Pol-->>C: 403
    end
    P->>U: forward without Authorization/X-API-Key, plus X-User-Id/Name/Roles, X-Auth-Method
    U-->>C: response
```

### Design decisions

- **Current roles, not token roles.** The JWT carries roles for information only; authorization uses the user's current record, so disabling a user or removing a role takes effect on their next request, not when the token expires. The cost is one in-memory lookup per request (a cached database lookup later).
- **API keys are bounded by their owner.** A key's effective roles are `key roles ∩ owner's current roles`. Demoting or disabling the owner narrows or kills every key they created.
- **Keys can't mint keys.** Creating a key requires a JWT, so a leaked key can't create replacements that would survive its own revocation.
- **Uniform failure messages.** Every credential failure answers "Invalid or expired credentials"; login failures answer "Incorrect username or password". The specific reason is logged for operators, never returned.
- **Hash before check.** Registration hashes the password first, then checks for duplicates and inserts with no `await` in between, so concurrent sign-ups for one username can't both succeed.
- **Credentials stop at the gateway.** `Authorization` and `X-API-Key` aren't forwarded; services receive `X-User-*` headers instead, and client-sent copies of those are discarded. Services can trust these headers only because, from Brick 16, nothing but the gateway can reach them.
- **The last admin is protected.** Removing the admin role from, or disabling, the last active admin returns 409.

### Route policy

| Field | Effect |
|---|---|
| `public: true` | No credentials needed. Credentials that are sent are still validated (bad ones give 401). |
| (default) | Any authenticated caller |
| `roles: [...]` | Caller needs at least one of these, for every method |
| `write_roles: [...]` | Caller *also* needs one of these for POST, PUT, PATCH and DELETE |

Default: `/api/products` has `write_roles: [admin]`; the other routes require authentication only.

### Endpoint protection

| Path | Who |
|---|---|
| `/`, `/health`, `/health/ready`, `/docs` | Anyone |
| `/auth/register`, `/auth/token` | Anyone (registration can be disabled) |
| `/auth/me`, `/auth/api-keys` | Any authenticated caller |
| `/admin/users`, `/admin/services` | `admin` |
| `/api/...` | Per route policy |

## Distributed rate limiting (Brick 4)

Every gateway instance enforces the same limits, because the counters live in a shared Redis and every check is a single atomic Lua script.

```mermaid
flowchart LR
    C1([Client]) --> G1["Gateway A"]
    C2([Client]) --> G2["Gateway B"]
    G1 -->|"EVALSHA (atomic)"| R[("Redis<br/>qk:rl:* keys with TTL")]
    G2 -->|"EVALSHA (atomic)"| R
    G1 --> S["Services"]
    G2 --> S
```

### Components

| Module | Responsibility |
|---|---|
| `core/redis.py` | Pooled async Redis client with short timeouts; password-safe URL description; ping |
| `gateway/rate_limiting/rates.py` | `Rate` parsed from `"600/minute"`, `"5/m"`, `"100/15m"` |
| `gateway/rate_limiting/algorithms.py` | Fixed window, sliding window and token bucket as Lua scripts; `RateLimitResult` |
| `gateway/rate_limiting/identity.py` | Client IP behind trusted proxies, IPv6 /64 grouping, identity tiers, hashed account keys |
| `gateway/rate_limiting/service.py` | Policies, fail-open/closed, `X-RateLimit-*` headers, 429/503 handlers |
| `gateway/rate_limiting/dependencies.py` | `enforce_rate_limit` for the gateway's own endpoints |

### Where limits apply

| Request | Limited by | Order |
|---|---|---|
| Proxied `/api/...` | Caller tier: API key, else user, else client IP | After authentication, before authorization |
| `/auth/me`, `/auth/api-keys`, `/admin/*` | Same caller tier, same budget | FastAPI dependency |
| `POST /auth/token` | Per IP **and** per account (hashed username) | Before the password hash |
| `POST /auth/register` | Per IP | Before hashing |
| `/`, `/health`, `/docs` | Never limited | Probes and load balancers poll these |

Limiting *after* authentication means the limit follows the identity rather than the IP (many users behind one NAT don't starve each other). Limiting *before* authorization means repeated forbidden attempts still use up quota. Login limits come *before* the deliberately slow password hash, so a brute-force attempt costs the attacker a 429 and the gateway almost nothing.

### Algorithms

| Algorithm | Redis type | Memory per client | Behaviour |
|---|---|---|---|
| `fixed_window` | string counter with TTL | O(1) | Simple; allows up to 2x the limit across a window boundary |
| `sliding_window` (default) | sorted set of timestamps | O(limit) | Exact: never more than `limit` in any rolling window |
| `token_bucket` | hash `{tokens, ts}` | O(1) | Bursts up to `limit`, then refills at `limit/period` |

Implementation rules shared by all three:

- **Atomic:** read, decide and write happen in one Lua script; scripts are cached server-side and called with `EVALSHA`.
- **One clock:** scripts use Redis `TIME`, so instances with drifting clocks still agree. Tests inject a clock instead.
- **Bounded memory:** every key gets a TTL, so idle clients cost nothing after their window passes.
- **Denied requests don't consume quota.** A client that keeps retrying at the limit isn't pushed further back.
- **Integer replies:** Redis truncates Lua numbers to integers, so the token bucket stores fractional tokens as strings and replies in whole milliseconds.

Keys: `qk:rl:<algorithm>:<scope>:<identifier>`, for example `qk:rl:sliding_window:user:user:<uuid>`. The algorithm is part of the key, so switching algorithms never misreads another algorithm's data structure.

### Client IP behind proxies

`X-Forwarded-For` is honoured only `GATEWAY_TRUSTED_PROXY_HOPS` entries deep, counted from the right. Entries further left can be spoofed by the client. IPv6 clients are grouped by /64, because a single subscriber typically controls a whole /64.

### Redis failures

| `GATEWAY_RATE_LIMIT_FAIL_OPEN` | Redis down | Readiness |
|---|---|---|
| `true` (default) | Requests allowed without limits; one warning per 30 s | Redis not checked; the gateway stays in rotation |
| `false` | 503 with `Retry-After: 5` | `/health/ready` checks Redis and returns 503 |

Measured with a hung (paused) Redis: requests still succeed under fail-open, but each one waits for the Redis socket timeout (about 0.5 s instead of about 15 ms). Skipping a known-dead Redis for a cooldown period is a circuit breaker, which arrives in Brick 6.

## Traffic management (Brick 5)

A service can run as several instances. The gateway spreads requests across the healthy ones, protects each service with a concurrency cap, serves repeat GETs from a Redis cache, and blocks clients that keep misbehaving.

### The request pipeline

`ProxyRoute` hands every proxied request to `ProxyPipeline` (`gateway/routing/pipeline.py`). Cheap rejections come first:

```mermaid
flowchart TD
    A[Request] --> B{"IP blocked?"}
    B -- yes --> X1["429 blocked"]
    B -- no --> C["authenticate"]
    C -- invalid --> X2["401 (+ strike)"]
    C --> D{"identity blocked?<br/>rate limit"}
    D -- exceeded --> X3["429 (+ strike)"]
    D --> E["authorize"]
    E -- denied --> X4["403"]
    E --> F{"cacheable GET?<br/>cache hit?"}
    F -- hit --> H1["200 from Redis<br/>X-Cache: HIT"]
    F -- miss --> G{"service at<br/>concurrency cap?"}
    G -- yes --> X5["503 Retry-After: 1"]
    G -- no --> I{"healthy<br/>instance?"}
    I -- none --> X6["503 Retry-After: 5"]
    I --> J["forward to chosen instance<br/>stream response back"]
    J --> K["on finish: release in-flight,<br/>passive health, fill cache;<br/>successful write: invalidate"]
```

### Components

| Module | Responsibility |
|---|---|
| `routing/models.py` | `UpstreamInstance(url, weight)`; route fields `instances`, `load_balancing`, `health_check_path`, `max_concurrent_requests`, `cache_ttl_seconds`, `cache_scope` |
| `load_balancing/strategies.py` | Round robin, smooth weighted round robin (nginx), least connections (in-flight divided by weight) |
| `load_balancing/pool.py` | Per-instance health and in-flight counts; `acquire()` returns a `Lease` released when the exchange ends |
| `load_balancing/health.py` | Background active health checks with hysteresis thresholds |
| `caching/cache.py` | Redis response cache: cacheability rules, per-user or shared keys, versioned invalidation |
| `abuse/detector.py`, `abuse/hooks.py` | Strike counting in the 401/429 exception handlers; temporary blocks |
| `routing/pipeline.py` | The ordered steps above |
| `traffic_admin.py` | `/admin/cache/{route}`, `/admin/blocks` |

### Load balancing

| Strategy | Picks | Good for |
|---|---|---|
| `round_robin` (default) | Each healthy instance in turn | Identical instances, uniform requests |
| `weighted_round_robin` | In proportion to `weight`, interleaved (5:1:1 gives a a b a c a a) | Instances of different sizes; gradual canary rollout |
| `least_connections` | Fewest in-flight requests per unit of weight; ties rotate | Uneven request durations, slow instances |

In-flight counts are local to each gateway process, so each gateway balances its own traffic, like nginx. Every request holds a `Lease` on its instance, released exactly once: when the response has finished streaming, when the client disconnects, or when the transport fails. A test checks that in-flight counts return to zero after successes and errors alike.

### Health

- **Active:** every `health_check_interval_seconds`, each instance's `<origin><health_check_path>` (default `/health`) is probed concurrently; any 2xx counts as success.
- **Passive:** a real request that fails to connect or times out counts as a failure for its instance. Upstream 5xx responses don't count here; that's the circuit breaker's job (Brick 6).
- **Hysteresis:** ejection after `unhealthy_threshold` consecutive failures, readmission after `healthy_threshold` consecutive successful probes.
- Instances start healthy (optimistic). If no instance is healthy, the gateway answers **503** instead of sending traffic to known-dead hosts.
- Passive ejection is enabled only when active checks are, because only active checks can readmit an instance.

Measured with three real instances and one killed under traffic: 29 of 30 requests succeeded; one got a 502 before the instance was ejected; the restarted instance was readmitted after two successful probes. Retrying that one failed request on another instance is safe for connection failures, and comes with Brick 6.

### Request throttling

`max_concurrent_requests` caps in-flight requests across all of a service's instances. Beyond it, the gateway answers `503` with `Retry-After: 1` without contacting the service. Unlike per-client rate limits, this protects a service from *aggregate* overload.

### Response caching

| Rule | Detail |
|---|---|
| What | `GET` on routes with `cache_ttl_seconds`; only `200` without `Set-Cookie`, `Cache-Control: private/no-store/no-cache`, or `Vary` beyond `Accept`/`Accept-Encoding`; body at most `GATEWAY_CACHE_MAX_BODY_BYTES` |
| Key | Method, raw path, raw query, `Accept`, `Accept-Encoding`, plus caller identity and roles when `cache_scope="user"` (default) |
| Client control | `Cache-Control: no-cache` refreshes; `no-store` bypasses |
| Headers | `X-Cache: HIT/MISS`, `Age` on hits; rate limits still apply to hits |
| Invalidation | TTL; any successful write (POST/PUT/PATCH/DELETE) through the route; `DELETE /admin/cache/{route}`; route replacement or removal |
| Failure | Redis unavailable: requests go upstream (fail open) |

Invalidation is an O(1) `INCR` of a per-route version embedded in every key. Each fill is stored under the version read at lookup time, so a response that was fetched before an invalidation can't be stored as fresh after it. Keys use a `{route}` hash tag, so a route's keys share one Redis Cluster slot.

### Abusive-client detection

| Strike | Subject |
|---|---|
| Invalid credentials (401, not "no credentials") | Client IP (or /64) |
| Rate limited (429) on its own budget | IP, user or API key; never the per-account login limit, so attackers can't get their victim blocked |

`GATEWAY_ABUSE_STRIKE_THRESHOLD` strikes within `GATEWAY_ABUSE_WINDOW_SECONDS` block the subject for `GATEWAY_ABUSE_BLOCK_SECONDS`. Blocked requests get `429` with the remaining time as `Retry-After`, before authentication runs. An IP block affects everyone behind that IP, including admins. Admins can list and lift blocks.

## Fault tolerance (Brick 6)

Failures in one service, or in Redis, must not spread to the whole platform. Three mechanisms work together on every proxied request: **retries** absorb transient failures, a **circuit breaker** stops calling a service that keeps failing, and **fallbacks** give the best possible answer when the service can't.

### The attempt loop

```mermaid
flowchart TD
    S["request (after auth, limits, cache, throttle)"] --> B{"circuit breaker<br/>admits?"}
    B -- "open" --> F["fallback"]
    B -- yes --> I{"healthy instance<br/>not yet tried?"}
    I -- none --> F
    I --> FW["forward<br/>timeout = min(route timeout, time left)"]
    FW --> C{"result"}
    C -- "2xx-4xx" --> OK["return; breaker: success"]
    C -- "5xx / transport failure" --> R{"retryable for this method?<br/>attempts, budget, deadline left?"}
    R -- yes --> W["backoff with full jitter"] --> B
    R -- no --> F
    F --> F1{"stale cache?"} -- yes --> SC["200 X-Cache: STALE<br/>X-Fallback: stale-cache"]
    F1 -- no --> F2{"static fallback?"} -- yes --> ST["configured response<br/>X-Fallback: static"]
    F2 -- no --> ER["last error, or 503 + Retry-After"]
```

### Components (`gateway/resilience/`)

| Module | Responsibility |
|---|---|
| `circuit_breaker.py` | Closed / Open / Half-Open state machine, consecutive and rate-based tripping, exponential recovery backoff, permits with generations |
| `retry.py` | Which failures are safe to retry for which methods; full-jitter backoff; retry budget |
| `registry.py` | One breaker and one retry budget per route, plus named breakers (Redis); rebuilt when the route's settings change |
| `redis_guard.py` | Circuit breaker around every hot-path Redis call (rate limits, cache, abuse) |

### Circuit breaker

```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open: N consecutive failures, or failure rate >= threshold (after minimum calls)
    Open --> HalfOpen: recovery timeout elapsed
    HalfOpen --> Closed: success_threshold probes succeed
    HalfOpen --> Open: a probe fails (recovery timeout doubles, up to the max)
```

- **Per service**, not per instance. Instance failures are handled by health checks (Brick 5); a route breaker catches every instance failing together (for example a shared database outage).
- **Failure classification:** connect errors, timeouts, broken responses and `failure_status_codes` (default 500, 502, 503, 504) count as failures. 4xx, client disconnects and the gateway's own pool exhaustion don't.
- **Open:** requests fail immediately (no upstream call) with `503 Service '<name>' is temporarily unavailable` and `Retry-After`, or a fallback.
- **Half-open:** at most `half_open_max_calls` probes at a time; all others keep failing fast.
- **Generations:** an outcome reported by a call admitted under an earlier state is ignored, so a slow request that started while closed can't close an open breaker by succeeding late.
- **No locks:** every method is synchronous and never awaits, so each check-and-update is atomic on the event loop.

Measured against a real upstream that took 1 s and then returned 500: three slow 500s, then 503 in 8-31 ms instead of 1 s; after the 5 s recovery period one probe succeeded and the breaker closed.

### Retries

| Failure | Possibly processed by the service? | Retried for |
|---|---|---|
| Connect error, connect timeout | No | Every method |
| Read/write timeout, broken response | Maybe | Idempotent methods (GET, HEAD, OPTIONS, TRACE, PUT, DELETE) |
| Status in `retry_on_status` (default 502, 503, 504) | Maybe | Idempotent methods |
| 500 and other statuses, 4xx | | Never |
| Gateway pool exhausted | No, but retrying won't help | Never |

- A retry goes to a **different healthy instance** when one exists.
- **Backoff** is exponential with full jitter (random delay between 0 and `min(max, initial x 2^(n-1))`), so clients that failed together don't retry in lockstep.
- The **retry budget** (per route, rolling 10 s) allows retries for at most `budget_ratio` of requests (plus a small floor), so a failing service sees at most about 1.2x its normal load, not `attempts` times.
- **`total_timeout_seconds`** bounds the whole exchange: each attempt's timeout is capped by the time left, and no retry starts past the deadline.
- Retrying is possible only because request bodies are buffered (a Brick 2 decision). A 5xx response that will be retried is discarded before anything reaches the client.

Measured: killing one of three product instances during 30 requests gave **30/30 successes** (in Brick 5, without retries: 29 successes and one 502).

### Fallbacks

Used when the service can't give an answer: circuit open, no healthy instance, or every attempt failed.

1. **Stale cache** (`cache_stale_if_error_seconds`): the last cached copy, even past its TTL (RFC 5861 stale-if-error; also applies when the final attempt returned a 5xx). Marked `X-Cache: STALE` and `X-Fallback: stale-cache`.
2. **Static fallback** (`fallback`): a configured status, JSON body and headers, marked `X-Fallback: static`. It's never used to mask a response the service actually gave.
3. Otherwise the last error (502/504), or `503` with `Retry-After`.

### Redis circuit breaker

Every hot-path Redis call (rate limiting, cache, abuse detection) goes through `RedisGuard`. After `GATEWAY_REDIS_CIRCUIT_FAILURE_THRESHOLD` consecutive connection errors or timeouts, Redis is skipped entirely until the recovery period passes. The components then behave exactly as during an outage (fail open, or fail closed for the rate limiter if so configured), but without waiting for timeouts. Script errors (`ResponseError`) don't count, because they say nothing about availability.

Measured with a paused (hung) Redis: Brick 4 paid about 0.53 s on every request; now the first request pays about 1.5 s (three timed-out calls trip the breaker) and every following request takes about 10 ms.

### Admin

`GET /admin/circuits` lists every breaker (state, failure counts, current recovery timeout, times opened); `POST /admin/circuits/{name}/reset` forces one closed.

## Persistence (Brick 7)

Users, API keys, the service registry and API usage history now live in PostgreSQL, so they survive restarts and are shared by every gateway instance. Without `GATEWAY_DATABASE_URL`, in-memory implementations of the same interfaces are used (development and testing only).

### Data model

```mermaid
erDiagram
    users ||--o{ user_roles : has
    users ||--o{ api_keys : owns
    users |o--o{ api_usage : "made (SET NULL)"
    api_keys |o--o{ api_usage : "used for (SET NULL)"
    users {
        uuid id PK
        varchar username UK "lowercase (CHECK)"
        varchar password_hash
        bool disabled
        timestamptz created_at
        timestamptz updated_at
    }
    user_roles {
        uuid user_id PK,FK "ON DELETE CASCADE"
        varchar role PK "CHECK admin|user"
    }
    api_keys {
        varchar key_id PK
        uuid owner_id FK "ON DELETE CASCADE"
        varchar secret_hash "CHECK length 64"
        jsonb roles
        timestamptz expires_at
        timestamptz revoked_at
        timestamptz last_used_at
    }
    service_routes {
        varchar name PK
        varchar prefix UK
        jsonb definition
    }
    gateway_config {
        varchar key PK
        jsonb value
        bigint revision
    }
    api_usage {
        bigint id PK
        timestamptz occurred_at
        varchar route_name "no FK: history outlives routes"
        varchar method
        varchar path "never the query string"
        smallint status_code "CHECK 100-599"
        int duration_ms
        uuid user_id FK
        varchar api_key_id FK
    }
```

Indexes: `api_keys(owner_id, created_at)` for "my keys"; `api_usage(occurred_at)`, `(user_id, occurred_at)` and `(route_name, occurred_at)` for time-range analytics (Brick 9).

Modelling decisions:

- **Roles are a join table, not a column:** it's relational, constrained by a CHECK, and cascades with the user. API-key roles are a JSON array, because they're always read with the key and never queried on their own.
- **Routes are a hybrid:** `name` and `prefix` are real columns, so the database can enforce uniqueness across gateway instances; the rest of the definition (instances, policies, breaker, retry, cache...) is a JSONB document, validated as a whole by Pydantic and always read and written whole.
- **Usage keeps its history:** deleting a user or key sets its usage rows' links to NULL; there's deliberately no foreign key from `api_usage` to `service_routes`.
- **Fixed constraint names** (`pk_`, `uq_`, `ck_`, `fk_`, `ix_` conventions) keep migrations deterministic across databases.

### Components

| Module | Responsibility |
|---|---|
| `database/models.py`, `database/types.py` | ORM models; UTC-aware timestamps and JSONB/JSON types that behave the same on PostgreSQL and SQLite |
| `database/engine.py` | Async engine and pool, session factory, availability check, schema-version check |
| `database/migrations/` | Alembic environment and versions (`0001` = initial schema) |
| `database/migrate.py` | `python -m database.migrate`; programmatic upgrade and downgrade |
| `gateway/auth/repository.py` | Repository interfaces (`Protocol`) and in-memory implementations |
| `gateway/auth/sql_repository.py` | PostgreSQL user and API-key repositories |
| `gateway/routing/store.py` | Route store (in-memory and SQL) and `RegistrySynchronizer` |
| `gateway/usage/recorder.py` | Batched usage recording |
| `gateway/storage.py` | Backend selection; database outages mapped to 503 |

### Connections, sessions and transactions

- **One `AsyncEngine` per gateway process** owns a pool (`pool_size` + `max_overflow` connections, `pool_timeout`, `pool_pre_ping`, `pool_recycle`). The server-side `statement_timeout` stops runaway queries, and `application_name` makes connections visible in `pg_stat_activity`.
- **Every repository method is one unit of work:** `async with sessions.begin()` commits on success and rolls back on any exception. Methods return plain records, never ORM objects.
- **Uniqueness is enforced by constraints** (usernames, route names and prefixes); violations are translated into the same domain errors the in-memory implementation raises.
- **Last-admin protection under concurrency:** a demotion locks every active admin row (`SELECT ... FOR UPDATE`, ordered by id to avoid deadlocks), then counts admins in a *separate* statement. Under READ COMMITTED a statement that waited for a lock still sees other tables as of its own start, so counting in the locking statement let two concurrent demotions both succeed. A test reproduced it on PostgreSQL.

### Keeping the hot path fast

| Concern | Approach |
|---|---|
| Routing | The in-memory registry still decides; `RegistrySynchronizer` polls the `service_registry` revision every `GATEWAY_REGISTRY_SYNC_INTERVAL_SECONDS` and reloads only when it changed. Admin changes bump the revision in the same transaction. |
| Authentication | User and API-key lookups are cached per process for `GATEWAY_AUTH_CACHE_SECONDS` (misses too). Changes via this process invalidate immediately; other instances see them within the TTL. |
| `last_used_at` | Written at most once a minute per key, so reads don't become writes. |
| Usage history | Appended to a bounded buffer; a background task inserts batches; buffered rows survive a short outage and are flushed at shutdown. |

### Migrations and startup

- Schema changes are Alembic migrations (`alembic upgrade head`), a deliberate deployment step.
- At startup each gateway checks that the database is at the code's expected revision, and refuses to start otherwise ("Database schema is at revision none, expected 0001. Run: alembic upgrade head").
- The first start against an empty registry seeds it from `GATEWAY_SERVICES`; after that the database wins. Concurrent first starts are safe: exactly one seeds and creates the bootstrap admin.
- With a database configured, readiness includes a `database` check. When the database is unreachable, requests that need it get `503 Service temporarily unavailable` with `Retry-After: 5`, and liveness stays 200.

## Concurrency (Brick 8)

The gateway is one asyncio event loop per process. Everything it does is I/O (sockets to clients, upstreams, Redis and PostgreSQL), so a single thread can hold thousands of requests open at once, as long as **nothing blocks the loop** and **nothing grows without bound**. Brick 8 makes both properties explicit and measurable.

### Request lifecycle

```
client -> uvicorn -> ProxyRoute.handle
            |
            +- admission.slot()         at most MAX_IN_FLIGHT_REQUESTS; FIFO queue of ADMISSION_QUEUE_SIZE,
            |                           each waiting at most ADMISSION_QUEUE_TIMEOUT_MS; else 503 + Retry-After
            +- ProxyPipeline.handle
                 auth -> rate limit -> cache lookup
                 +- single-flight      cache miss on a cacheable entry: one leader fetches, followers wait,
                 |                     then read the cache (or fetch themselves after COALESCING_WAIT_SECONDS)
                 +- race_disconnect(   the upstream call races the client's http.disconnect message;
                 |    _call_upstream)  disconnect cancels the call -> 499 (logged, nothing sent)
                 |      deadline       asyncio.timeout(remaining) around every attempt, backoff and
                 |                     fallback; expiry -> 504
                 +- stream response    admission slot and load-balancer lease held until the last byte
```

### Components

| Component | Module | Role |
|---|---|---|
| `ConcurrencyLimiter` | `gateway/concurrency/limiter.py` | Admission control: counter plus FIFO queue of futures. Bounded queue and wait timeout turn overload into fast `503`s instead of unbounded latency. A slot handed to a waiter that is cancelled at the same moment is passed on, never lost. |
| `race_disconnect` | `gateway/concurrency/cancellation.py` | Runs the upstream call and a watcher of the ASGI `receive` channel; whichever finishes first wins, the other is cancelled and awaited. |
| `SingleFlight` | `gateway/concurrency/singleflight.py` | Per-process request coalescing for cacheable misses (thundering-herd protection). Stale flights are taken over after 30 s, so a stuck leader can't block a key forever. |
| `LoopLagMonitor` | `gateway/concurrency/loop_monitor.py` | Sleeps 250 ms in a loop and records how late it wakes up. Lateness is time the loop spent running something else without yielding: blocking code. Exposed as p50/p99/max at `/admin/runtime`. |
| `UpstreamClients` | `gateway/routing/proxy.py` | `UPSTREAM_CLIENT_SHARDS` independent httpx clients, used round-robin, with connection limits divided between them. |
| Background logging | `core/logging.py` | Log records go to a bounded in-memory queue; a `QueueListener` thread writes them. A slow or blocked console never stalls the loop; when the queue is full, records are dropped and counted. |
| Graceful shutdown | `core/server.py` | Uvicorn stops accepting, then gives in-flight requests `GRACEFUL_SHUTDOWN_SECONDS` before cancelling them. |

### Shared state

All of it lives on one event loop, so plain Python operations between two `await`s are atomic. The rules followed:

- Check-then-act sequences must not `await` in between (limiter, single-flight, load-balancer leases).
- Read-modify-write that spans an `await` takes a lock: `RegistrySynchronizer.reload()` runs under an `asyncio.Lock` and ignores snapshots older than the one already applied (two overlapping reloads could otherwise apply an older revision last).
- asyncio primitives are bound to the loop they are first used on. The ones created at import or build time are created lazily per loop.
- Cross-process state (rate limits, cache, abuse, breakers' Redis guard) stays in Redis and PostgreSQL. Brick 8's limits are per process.

### Blocking work found and removed

| Problem | How it was found | Fix |
|---|---|---|
| Logging to an undrained pipe blocked the loop (integration test hung) | Test timeout, then thread dumps | Background `QueueListener`, bounded queue |
| Building the TLS context parsed the CA bundle on the loop (~0.4 s) | Loop monitor warning at startup | Built in `build_app`, before the loop starts |
| `import sniffio` failing inside httpcore on every lock: a `sys.path` search per call, ~40% of CPU | cProfile under load | `sniffio` pinned in `requirements.txt`; startup warning if missing |
| Keep-alive pool (20) smaller than concurrency: about one new TCP connection per request | cProfile (`ConnectEx` calls) | Default `UPSTREAM_MAX_KEEPALIVE_CONNECTIONS` = 100 |
| One httpx client degrades as concurrency grows (all requests share one pool and its lock; the exact cost inside httpcore was not isolated) | Benchmark: one client vs eight | `UPSTREAM_CLIENT_SHARDS` |

### Benchmarks

`python scripts/benchmark.py` starts a test upstream and a gateway as separate processes and drives them with a raw-socket keep-alive load generator. Results and the exact method are written to [benchmarks/brick-08-concurrency.md](benchmarks/brick-08-concurrency.md). They are measured on one development machine, so compare scenarios with each other, not against other systems.

## Observability and analytics (Brick 9)

Three kinds of record, each answering a different question:

| Record | Question | Where | Written |
|---|---|---|---|
| Logs | What happened inside this process, and why? | stdout, JSON lines (or text) | Background thread, bounded queue (Brick 8) |
| Usage history (`api_usage`) | What traffic flowed, how fast, and how did it end? | PostgreSQL | Batched in the background; best effort |
| Audit log (`audit_log`) | Who changed what, and who tried to get in? | PostgreSQL + a log line | Synchronously after the action; never silently dropped |

### Following one request

```
client --X-Correlation-ID: checkout-42--> gateway                      --> user-service
                                          request_id  = 6f1c...(new)       request_id  = a083...(new)
                                          correlation = checkout-42  ----> correlation = checkout-42
                                          logs, access line, api_usage     logs, access line
                                          error envelope + X-Request-ID
```

- `RequestContextMiddleware` (plain ASGI, in `core/`, used by every application) creates the request ID, adopts or creates the correlation ID, stores both in context variables, adds `X-Request-ID` and `X-Correlation-ID` to every response, and writes one access-log line (method, path without query, route, status, duration, bytes, client IP, user, API key, error code). Health probes log at `DEBUG`.
- Context variables follow the request into every coroutine and task it starts, so any `logger.info(...)` anywhere carries the IDs without passing them around. A filter copies them onto each record in the caller's thread, before the record crosses to the background log writer (which can't see the caller's context).
- The gateway forwards only a validated correlation ID upstream; services adopt it, so `grep correlation_id=checkout-42` finds every line from every service.
- Error responses include `request_id`, so a user can quote it.

### Structured logging and redaction

- `LOG_FORMAT=json` writes one object per line: `timestamp` (UTC, ms), `level`, `service`, `logger`, `message`, `request_id`, `correlation_id`, any `extra=` fields, and `exception` as one field. `auto` picks text in development, JSON elsewhere.
- Nothing sensitive is logged by design: no bodies, no headers, paths without query strings, no passwords or keys in audit details.
- As a backstop, every log line passes through `core/redaction.py`: values under credential-like keys (`password`, `token`, `authorization`, `api_key`, `secret`, `cookie`...) and credential patterns in text (bearer tokens, JWTs, `qk_` key secrets, `?token=`-style parameters, passwords in URLs) are replaced with `[REDACTED]`.

### Usage history and analytics

Each proxied request (including rejections: 400, 401, 403, 429, 503) becomes one `api_usage` row. Brick 9 adds:

| Column | Purpose |
|---|---|
| `endpoint` | Path template (`/api/users/{id}`): numeric, UUID, long hex and long mixed tokens become `{id}`, so statistics group by endpoint, not by user |
| `error_code` | Why the request failed, in a stable machine-readable form (`rate_limited`, `upstream_timeout`, `circuit_open`, ...); kept when a fallback hid the failure |
| `request_id`, `correlation_id` | Link the row to the logs and to other services |

`gateway/analytics/` aggregates these rows in the database: summary with percentiles, per endpoint, per user, status codes, time series and error groups, plus keyset-paginated history. Two implementations of one interface (SQL and in-memory) are held to identical results by a shared test suite on in-memory, SQLite and PostgreSQL.

- **Percentiles** are nearest-rank, computed with window functions (`ROW_NUMBER() OVER (PARTITION BY ... ORDER BY duration_ms)` and `COUNT(*) OVER (...)`), which work unchanged on PostgreSQL and SQLite and match the Python implementation exactly.
- **Time buckets** compile per dialect (`extract(epoch ...)` on PostgreSQL, `strftime('%s', ...)` on SQLite); empty buckets are filled in, so charts show quiet periods as zero.
- **Bounded cost**: every query has a time window (default 24 h, at most `ANALYTICS_MAX_WINDOW_DAYS`), served by the `occurred_at` indexes; result sizes are capped. Server-error views use a partial index (`WHERE status_code >= 500`), and correlation lookups an index of their own.
- **Pagination** is keyset (`id < cursor ORDER BY id DESC`): constant cost per page and no skipped or repeated rows while new ones arrive.

### Audit log

`gateway/audit/log.py`. Events: logins (success and failure), registration, API key creation and revocation, user, service-registry and traffic administration, and `403`s on the admin API. Each has the actor (user id, username and API key as a snapshot), the target, redacted details, client IP, request and correlation IDs.

- **Append-only**: no update or delete API, and no foreign keys (`ON DELETE SET NULL` would rewrite history when a user is deleted).
- **Written after the action succeeds, synchronously.** If the insert fails, the event is logged at `ERROR` with all its fields and the request still succeeds (the change already happened). A transactional outbox would make the audit row atomic with the change; that is a listed improvement.
- **Also logged** at `INFO` on the `audit` logger, so log-based alerting sees every event.

## Job queue messaging (Brick 10)

The job queue lives in `job_queue/` (not `queue/`, see the naming note below). Brick 10 is its transport layer: how a message gets from a producer to exactly one consumer, and what happens when things go wrong. Task registration, job status, workers, retries, scheduling and crash recovery build on it in Bricks 11-15.

```
client --POST /jobs--> gateway (producer; Brick 11 adds the job record first)
                                              | XADD (bounded, Lua)
                                              v
                              Redis stream qk:queue:{default}      consumer group "workers"
                                              | XREADGROUP >
                       +----------------------+----------------------+
                       v                                             v
              consumer "worker-1"                            consumer "worker-2"
              decode -> handle -> XACK + XDEL                (each message goes to one of them)
              malformed -> qk:queue:{default}:malformed (atomic move)
              handler error -> stays in the pending entries list (PEL)
```

### Choosing the Redis primitive

| | List (`LPUSH`/`BRPOP`) | List, reliable (`BLMOVE` to a processing list) | Pub/Sub | Sorted set | **Stream + consumer group** |
|---|---|---|---|---|---|
| Message kept if no consumer is running | Yes | Yes | **No** | Yes | Yes |
| Consumer crash after receiving | **Lost** (removed on read) | Kept in processing list | Lost | Depends on design | Kept in the PEL |
| Acknowledgement | None | Hand-written (`LREM`) | None | Hand-written | `XACK` |
| Several consumers share work | Yes | Yes | No (fan-out) | Needs locking | Yes (group) |
| Delivery count, idle time per message | No | Hand-written | No | No | Built in (`XPENDING`) |
| Take over a dead consumer's work | n/a | Hand-written scanner | n/a | Hand-written | `XCLAIM`/`XAUTOCLAIM` |
| Inspection | `LLEN`, `LRANGE` | Partly | None | `ZRANGE` | `XLEN`, `XINFO`, `XPENDING`, `XRANGE` |
| Natural fit | Simple best-effort queues | Reliable queues on old Redis | Live notifications | "What is due?" (retry delays) | **Reliable work queues** |

Streams give at-least-once delivery with acknowledgement, per-message bookkeeping and recovery primitives natively, so the queue uses streams only. A sorted set holds waiting retries (a different job: ordering by due time) and feeds into these same streams.

### Design

| Concern | Decision |
|---|---|
| Wire format | Stream entry `{v: "1", body: <JSON envelope>}`: `id`, `task`, `payload` (JSON object), `queue`, `created_at`, `correlation_id`, `submitted_by`. JSON, not pickle: language-neutral, readable with `redis-cli`, and decoding can't execute code. Unknown fields are ignored (newer producers); unknown versions are refused. |
| Keys | `qk:queue:{default}` and `qk:queue:{default}:malformed`. The `{...}` hash tag keeps both in one Redis Cluster slot, so the multi-key scripts remain valid on a cluster. |
| Consumer group | One per queue (`workers`), created at id `0` with `MKSTREAM`, so messages published before the group existed are still delivered. Work-queue semantics: each message to one consumer. |
| Acknowledgement | `XACK` then `XDEL` in one Lua script, and only if this call acknowledged it. The stream therefore holds exactly waiting + in-flight messages, and `XLEN` is the queue depth. |
| Backpressure | `QUEUE_MAX_LENGTH` (default 100,000): the length check and `XADD` run in one Lua script, so concurrent producers can't overshoot. In-flight messages count. A full queue answers `503 Retry-After: 5`. |
| Message size | `QUEUE_MAX_MESSAGE_BYTES` (64 KiB), checked on the encoded message (and early, from `Content-Length`, on the API). Large data belongs in object storage, with a reference in the payload. |
| Malformed messages | Anything that fails to decode (missing fields, bad JSON, unknown version, invalid envelope, not UTF-8, too large) is moved to the quarantine stream in one Lua script (copy, `XACK`, `XDEL`) with the reason, the consumer and the original fields, and never retried: it can never succeed (a poison message). The quarantine is capped (`MAXLEN ~`). |
| Ordering | Strict FIFO per consumer (one message at a time). With several consumers, messages *start* in order but may finish out of order. |
| Correlation | The envelope carries the submitting request's correlation ID; the consumer processes each message under it (with a fresh request ID), so a job's logs join its request's logs. |
| Separate Redis client | `QUEUE_REDIS_URL` is independent of `GATEWAY_REDIS_URL`: a cache or rate-limit Redis may evict keys under memory pressure, which must never happen to queue data. Production: `maxmemory-policy noeviction` and AOF persistence. |

### Delivery guarantees

**At-least-once.** A message is removed only after `XACK`. The failure cases:

| What happens | Result |
|---|---|
| Consumer crashes before or during the task | Message stays pending for that consumer name; delivered again when it restarts with the same name. (Taking it over from a consumer that never returns, by idle time, is Brick 15.) |
| Consumer crashes after the task, before `XACK` | **The task runs twice.** Handlers must be idempotent (idempotency keys: Brick 15). |
| Handler raises | Not acknowledged; stays pending with its delivery count (job failures are handled by the runner: see Brick 13). The consumer moves on to the next message. |
| Shutdown (Ctrl+C) mid-task | Task cancelled, not acknowledged, delivered again later. |
| Redis unreachable | Producers get `503`; consumers log, back off and keep retrying. |
| Redis itself loses data | Only as durable as Redis persistence: with AOF `everysec`, up to about a second of acknowledged writes can be lost on a crash. |

Exactly-once processing of arbitrary side effects is not possible with any broker; the design target is at-least-once plus idempotent handlers.

### Interfaces

- **HTTP**: `GET /admin/queues[/{queue}[/messages|/pending|/malformed]]`. (Brick 10's raw `POST /queues/{queue}/messages` was replaced by the job API in Brick 11.)
- **CLI** (`python -m job_queue`): `stats`, `peek`, `pending`, `malformed`.
- **Library**: `StreamBroker`, `QueueConsumer(handler).run`, `QueueInspector`.

Readiness doesn't include the queue's Redis: an outage there degrades submission (503) but the gateway keeps serving everything else.

## Job engine (Brick 11)

Brick 11 turns the message queue into a job engine: named tasks with typed payloads, durable job records with a lifecycle, priority lanes, and an API to submit and follow jobs.

```
POST /jobs {task, payload, priority?}
   |  registry: task exists? caller has its roles? payload valid for its Pydantic model?
   |  1. INSERT jobs (status = pending)                       PostgreSQL: source of truth
   |  2. XADD qk:queue:{default}[:high|:low]  {job id, ...}   Redis: "this job should run"
   v
202 + Location: /jobs/{id}

worker (python -m job_queue worker)
   reads lanes high, normal, low (weighted, or strict priority)
   job row?            no  -> quarantine (unknown_job)
   already finished?   yes -> skip (duplicate delivery), acknowledge
   task registered, payload valid?  no -> FAILED (unknown_task / invalid_payload)
   UPDATE ... SET status = running, attempts = attempts + 1 WHERE status IN (pending, running)
   run the function (async, or sync in a thread) under its timeout
   UPDATE ... SET status = completed|failed, result|error WHERE status = running
   XACK + XDEL
```

### Components

| Module | Role |
|---|---|
| `job_queue/registry.py` | `TaskRegistry` and the `@task(name, payload=Model, queue, priority, timeout_seconds, roles)` decorator; `JobContext` passed to tasks that take two arguments |
| `job_queue/jobs.py` | `JobStatus` and the allowed transitions; `Job`; `JobView` (API shape) |
| `job_queue/ids.py` | UUIDv7 job ids (time-ordered) |
| `job_queue/store.py` | `JobStore` (in-memory and PostgreSQL): create, conditional transitions, keyset queries, stats |
| `job_queue/manager.py` | `QueueManager`: validates, records, picks the lane, publishes; marks jobs `enqueue_failed` when Redis refuses |
| `job_queue/runner.py` | `JobRunner`: executes jobs through the lifecycle on top of `QueueConsumer` |
| `job_queue/tasks/demo.py` | Built-in tasks: `demo.echo`, `demo.sleep` (low priority), `demo.fail`, `demo.word_count` (sync) |
| `gateway/jobs.py` | `/tasks`, `/jobs`, `/admin/jobs` |
| `jobs` table (migration 0003) | Indexes `(status, id)`, `(submitted_by, id)`, `(task, id)`: ids are time-ordered, so "newest first per filter" is an index range scan |

### Lifecycle and consistency

| From | To | When |
|---|---|---|
| (new) | `pending` | Recorded at submission |
| `pending` | `running` | A worker starts it |
| `running` | `running` | Redelivered after a worker died mid-task (`attempts` + 1) |
| `running` | `completed` / `failed` | The task returned / failed for good |
| `running` | `retrying` | A transient failure with attempts left (Brick 13) |
| `retrying` | `running` | The delay is over |
| `failed` | `pending` | An administrator requeued it |
| `pending` | `failed` | Couldn't be queued, or can never run (unknown task, invalid payload) |

- **Conditional transitions.** Every update has `WHERE status IN (allowed sources)` and `RETURNING`; a transition that matches no row changes nothing. Two workers finishing the same job: exactly one wins (tested with concurrent updates on PostgreSQL).
- **Redelivery is harmless to the record.** A message delivered again after its job finished (crash between the database commit and `XACK`) is recognised and skipped. The task's *external* side effects are another matter: at-least-once delivery still means a task can run twice if a worker dies mid-task, so tasks should be idempotent (Brick 15).
- **Dual write.** Row first, then message. If publishing fails, the row becomes `failed` (`enqueue_failed`) and the client gets `503` with the job id. A crash between the two writes leaves a `pending` row with no message; an outbox or a reconciler that re-publishes stale pending jobs closes that gap (Brick 15). Publishing first would let a worker see a job before its row exists.
- **Results** are stored as JSON up to `QUEUE_MAX_RESULT_BYTES`; anything unstorable becomes a `{"_omitted": ...}` note without changing the outcome. Errors keep the type, message and the last 4,000 characters of the traceback, credentials masked.

### Priority-based queue selection

Each queue has three lanes (`qk:queue:{default}:high`, `qk:queue:{default}` and `qk:queue:{default}:low`, one hash tag, so one `XREADGROUP` can wait on all three). The job's priority (the task's default, or the caller's choice) selects the lane. Workers check the lanes without waiting, in the order of the priority policy (see [Sharing workers between priorities](#sharing-workers-between-priorities)), and block on all three only when all are empty. Length limits apply per lane, so a full normal lane doesn't block urgent jobs.

### Where code runs

Only task *names* travel through Redis. A worker runs only functions its own deployment registered (`QUEUE_TASK_MODULES`), whatever a message says. The gateway imports the same task modules to validate payloads, but never calls the functions. Sync task functions run in a thread (`asyncio.to_thread`) so they can't block the worker's event loop; a timeout stops *waiting* for a thread but can't kill it.

## Distributed workers (Brick 12)

```
                 Redis (queue + worker registry)                      PostgreSQL (jobs)
   gateway ----> qk:queue:{default}[:high|:low]  <----+-----+-----+       ^
   /admin/workers  qk:queue:workers (zset)            |     |     |       |
       |           qk:queue:worker:<id>      (status) |     |     |       |
       +---------> qk:queue:worker:<id>:command       |     |     |       |
                   qk:queue:worker:<id>:lock          |     |     |       |
                                                 fleet-1 fleet-2  solo ---+
                                                 (supervisor: --processes 2)
```

### A worker

`job_queue/worker.py`. One process, one asyncio event loop, up to `concurrency` jobs at once.

| Concern | Design |
|---|---|
| Identity | The worker's name is its consumer name in the queue's consumer group and its key in the registry. Default `<hostname>-<pid>`; pass `--name` for a stable name, so a restart resumes the predecessor's unacknowledged messages. |
| Registration | A **name lock** (`SET NX PX` with a random per-process token, renewed by each heartbeat, TTL = `QUEUE_WORKER_STALE_AFTER_SECONDS`). A second live process with the same name is refused: two processes sharing one consumer name would share one pending list. Release and renewal compare the token (Lua), so a process never touches a successor's lock. |
| Capacity | The worker claims only as many messages as it has free slots (`XREADGROUP COUNT = free`), and none when full. Messages stay in the stream for whichever worker is free: the queue load-balances (pull model), and a slow worker never hoards work. |
| Consumption | Priority lanes (Brick 11) with short blocking reads (at most 1 s), so a stop request is noticed quickly without cancelling a read that may already have claimed messages. |
| Heartbeat | Every `QUEUE_WORKER_HEARTBEAT_SECONDS`: renew the name lock, pick up a pending command, publish the status record (state, active jobs, completed and failed counts, concurrency, host, pid, version). |
| Health | `healthy` while the last heartbeat is younger than `QUEUE_WORKER_STALE_AFTER_SECONDS`, else `stale` (crashed, frozen or partitioned). The record expires after `QUEUE_WORKER_RECORD_TTL_SECONDS`. Ages are measured on the **Redis server's clock** (`TIME`), for writing and judging heartbeats, so clock skew between machines doesn't matter. |
| Commands | `pause` (stop claiming; running jobs continue), `resume`, `drain` (graceful stop). Left in a per-worker key by the management API and applied on the next heartbeat: a key survives a brief disconnection, Pub/Sub wouldn't. A read already waiting when `pause` arrives may still deliver one batch, which is then processed. |
| Shutdown | Signal (first Ctrl+C/SIGTERM), `drain`, or a lost name lock: stop claiming, let running jobs finish for up to `QUEUE_WORKER_SHUTDOWN_TIMEOUT_SECONDS`, cancel the rest (they stay `running` with their messages pending and run again later), deregister, release the name. A second signal aborts at once. |
| Being replaced | If a heartbeat finds another token in the name lock (this process was presumed dead after being frozen or unreachable for longer than the stale timeout), it stops claiming and exits. Without fencing tokens, a frozen worker that wakes up could still finish a job it had started; leases and fencing are Brick 15. |

### Many workers

- **Separate processes** share the queue through the consumer group: each message goes to one of them, and every job ran exactly once in the multi-process test (attempts = 1 for all 27 jobs across three workers).
- **`--processes N`** (`job_queue/supervisor.py`) starts N workers named `<name>-1..N` with the `spawn` start method (fresh interpreters; `fork` would copy the parent's threads and sockets). Processes give CPU parallelism that asyncio tasks can't (the GIL).
- **Restarts**: a child that exits with code 0 stopped on purpose (drained) and isn't restarted; a crashed child is restarted under the same name (resuming its pending messages), at most 5 times a minute, then given up on. Ctrl+C or SIGTERM drains every child; stragglers are terminated after the shutdown timeout.

### Management

`GET /admin/workers` and `/admin/workers/{id}` (with health and heartbeat age), `POST /admin/workers/{id}/pause|resume|drain` (202: delivered on the next heartbeat; 409 for a stale worker), `DELETE /admin/workers/{id}` (forget a stale worker; 409 if it's alive). Each action is audited (`worker.pause`, `worker.resume`, `worker.drain`, `worker.remove`). The CLI has `workers` and `worker-control`.

### Not yet

Reclaiming a dead worker's pending messages (`XAUTOCLAIM` by idle time), visibility timeouts and fencing are Brick 15. Until then, a crashed worker's in-flight jobs run again only when a worker with the same name starts.

## Retries and the dead-letter queue (Brick 13)

```
RUNNING --error--> classify
   permanent (bad data, bug, PermanentError) ------------------------+
   transient, attempts left                                          |
      PostgreSQL: status = retrying, next_attempt_at, job_failures   |
      Redis (one Lua script): XACK + XDEL + ZADD ...:delayed         |
      ... delay ... every worker, each second: promote_due (Lua)     |
      ZRANGEBYSCORE due -> XADD to its priority lane -> RUNNING      |
   transient, attempts used up --------------------------------------+
                                                                     v
                        PostgreSQL, one UPDATE: status = failed, dead_lettered_at
                        admin: fix the cause, then requeue (fresh attempts) or discard
```

### Deciding

`job_queue/retry.py`. A task declares `retry=RetryPolicy(max_attempts, base_seconds, factor, max_seconds, jitter, retry_on, give_up_on)`; tasks without one use the `QUEUE_*` defaults (3 attempts, 2 s base). `NO_RETRY` means one attempt.

| Order | Rule |
|---|---|
| 1 | The task says so: `PermanentError` is never retried; `RetryableError(retry_after=...)` is, optionally with its own delay |
| 2 | The policy's `give_up_on` and `retry_on` exception types |
| 3 | Defaults: errors that mean a bug or bad data (`ValueError`, `TypeError`, `LookupError`, ...) are permanent; everything else (connections, timeouts, unknown exceptions) is transient |

The delay is `base * factor^(n-1)`, capped, with **equal jitter**: half fixed (a guaranteed pause), half random, so jobs that failed together don't return together.

**Retrying repeats side effects.** Retries are on by default, so tasks must be idempotent or registered with `NO_RETRY`.

### Waiting

A waiting retry is in a sorted set (`qk:queue:{default}:delayed`, score = due time on Redis's clock), not in the stream and not in a worker's memory: it holds no slot, survives restarts, and blocks nobody. Every worker moves due retries into their lanes each `QUEUE_RETRY_POLL_SECONDS`; the move is one Lua script, so any number of workers can run it without publishing a retry twice. Promotion ignores the lane length limit, because the job was already accepted. If no worker is running, retries simply wait.

### Crash safety

The failure is committed to PostgreSQL first, then the retry is scheduled in Redis.

| Crash | What happens |
|---|---|
| Before the database commit | Nothing recorded; the message is pending and the job runs again |
| Between commit and scheduling | The message is still pending. On redelivery the job is `retrying` and the message's `retry` counter is behind the job's `failures`, so the runner schedules the missing retry instead of running early. (Redelivery needs a worker with the same name until Brick 15.) |
| During scheduling | Not possible: acknowledge, delete and add-to-delayed are one script |

The counter comparison, rather than comparing `next_attempt_at` with a worker's clock, keeps this correct under clock skew.

**Interruptions are counted separately.** A worker that dies or shuts down mid-job doesn't use up a retry, but a job interrupted more than `QUEUE_MAX_INTERRUPTIONS` times is dead-lettered as `worker_lost` without running: it may be what kills the workers.

### The dead-letter queue

It is a set of rows (`jobs.dead_lettered_at IS NOT NULL`, with a partial index), not a Redis list. Dead-lettering is part of the `UPDATE` that records the final failure, so there is no second write that could be lost, nothing can be evicted, and it can be filtered and grouped with SQL.

- Every failed attempt is kept in `job_failures` (attempt, round, worker, kind, error, traceback, next retry), written in the same transaction as the status change.
- **Requeue** validates the (original or corrected) payload first, then moves `failed -> pending` with a conditional update, so of several simultaneous requeues one wins. The job gets a full set of attempts; `requeues` counts recoveries and the history stays. If publishing fails, the job goes back to the dead-letter queue.
- **Discard** removes it from the queue; the job record stays `failed`.
- Jobs refused at submission (`enqueue_failed`) are not dead-lettered: the client got a 503 and owns the retry.

This differs from the quarantine stream (Brick 10), which holds messages that were never valid jobs.

## Scheduling, cancellation and priorities (Brick 14)

```
POST /jobs {run_at}      POST /schedules {cron}
        |                        |
        v                        v
PostgreSQL: jobs (scheduled)   schedules (next_run_at)
        ^                        |
        |   1. fire: one transaction = lock due schedules (SKIP LOCKED),
        +------ insert one job per occurrence, advance next_run_at
        |
        |   2. promote: lock due jobs (SKIP LOCKED), publish_once to Redis,
        v      status = pending, commit, delete the markers
Redis lanes high / normal / low ---> workers (weighted)

scheduler-1, scheduler-2, ...: identical, stateless, all active
```

### Why PostgreSQL holds what is waiting

| | Redis sorted set | PostgreSQL row + partial index (chosen) |
|---|---|---|
| "What is due?" | `ZRANGEBYSCORE`, very fast | Index scan over waiting rows only, fast enough each second |
| Losing Redis | Every future job is lost, or must be rebuilt | Nothing is lost; jobs are even accepted while Redis is down |
| Cancel, list, filter | A second structure to keep in step | The job row itself |
| Waiting for months | Uses memory all that time | Uses disk |

Retry delays (Brick 13) stay in a sorted set: they are short and frequent, and the database is their backup.

### Atomic promotion

Promotion touches two systems, so it can't be one transaction. Instead the Redis step is made safe to repeat: `publish_once` is a Lua script that adds the message and a marker key (`...:published:<job id>`) together, and does nothing if the marker exists.

| Crash | What happens |
|---|---|
| Before publishing | The transaction rolls back; the job is still `scheduled` and due |
| After publishing, before the commit | The same, but the next scheduler finds the marker and only records `pending`. If a worker was faster, the job has already run and is no longer `scheduled` |
| After the commit, before deleting the marker | The marker expires after 7 days |

A full lane leaves its jobs `scheduled` (and visible as overdue) and doesn't hold up the other lanes.

### Recurring schedules

`job_queue/schedules.py` (pure planning), `schedule_store.py`, `cron.py`. An occurrence becomes a job in the transaction that moves the schedule on, and a unique index on `(schedule_id, scheduled_for)` guarantees one job per occurrence.

- **Cron** is implemented here: lists, ranges, steps, names, shortcuts, the either-day rule. It is evaluated in the schedule's time zone. Across daylight saving changes, a fixed time that doesn't exist runs once, moved by the gap; one that exists twice runs once; expressions with `*` in the hour field keep running every hour.
- **Intervals** are multiples from a fixed anchor, so delays don't add up.
- **Missed runs** follow the schedule's `misfire_policy`: `run_once`, `skip` or `run_all` (bounded). Pausing isn't missing: a resumed schedule continues from now.
- **Overlap**: `allow_overlap: false` skips a run while an earlier job of the schedule is unfinished, and counts it.
- **Rights are checked at every run.** A schedule acts for its owner indefinitely, so if the account is disabled or loses the task's role, the scheduler disables the schedule and records why.
- A schedule that can't be planned (its time zone disappeared) is disabled with the error, and the others continue.

### Availability and recovery

Schedulers keep no state and elect no leader. Run two: they take different rows (`SKIP LOCKED`), and if one dies its locks are released with its connection and the other continues on its next poll. `GET /admin/scheduler` shows live schedulers and how far behind they are; **if none is running, scheduled work waits**. Schedulers use their machine's clock, so keep it synchronised.

### Cancellation

| Status | What cancelling does |
|---|---|
| `scheduled`, `pending`, `retrying` | One `UPDATE` to `cancelled`. Any message stays in Redis and is skipped when it is read |
| `running` | Sets `cancel_requested_at`. The worker asks the database each `QUEUE_CANCEL_POLL_SECONDS` about the jobs it is running, and stops this one |
| `completed`, `failed` | `409` |

The same `UPDATE` decides between the first two rows by the current status, so it can't race with a worker starting the job. An async task is cancelled at its next `await` and can clean up. A thread can't be stopped from outside, so a sync task has to call `ctx.raise_if_cancelled()`. A cancelled job is never retried. If its worker died, it stays `running` until its message is delivered again and is then cancelled instead of run.

### Sharing workers between priorities

With `strict` priority, sustained high-priority work starves the low lane. The default `weighted` policy uses stride scheduling (`LaneScheduler` in `consumer.py`): each lane's position advances by `1/weight` per message, and the lane furthest behind goes first. With weights 8/3/1 and all lanes busy, 12 messages are 8 high, 3 normal, 1 low; unused shares go to the others, and an idle lane can't save up turns. Each worker keeps its own positions, so the shares hold per worker without coordination.

### Limitations

Precision is the poll interval plus queueing time. A job with `allow_overlap: false` whose worker died blocks its schedule until the message is redelivered (Brick 15). Shares count messages, not running time. Old finished jobs are not cleaned up, so a frequent schedule grows the `jobs` table.

## Planned evolution

| Brick | Architectural change |
|---|---|
| 15 | Crash recovery, leases and idempotency, on top of the queue, workers, retries and scheduler |

## Naming note: no top-level `queue` package

The original target layout includes a top-level `queue/` directory. A top-level package called `queue` would **shadow Python's standard-library `queue` module**, which `logging.handlers`, `concurrent.futures` and many third-party libraries import. This breaks things in confusing ways. The job queue (Brick 10 onwards) therefore lives in `job_queue/`.
