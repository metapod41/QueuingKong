# Brick 2: Reverse Proxy and Request Routing
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I built the routing core of an API gateway: a reverse proxy in Python on FastAPI and httpx. A service registry maps path prefixes to upstream services using longest-prefix matching. Services can be registered at startup or at runtime through an admin API. The proxy forwards the method, headers, raw path, query string and body over a pooled async HTTP client. It streams responses back, strips hop-by-hop headers, adds `X-Forwarded-*` headers, and rewrites redirects so internal addresses never leak. Failures map to 502, 503 or 504. I tested it with a recording mock upstream, with the real services in-process, and with real processes over TCP, including a misbehaving upstream that cuts its body short."

### The 2-minute version: talk in this order

1. **Problem:** clients shouldn't know where services live. The gateway gives them one address and decides where each request goes.
2. **Routing:** prefix-to-upstream rules; whole-segment matching; the longest prefix wins; the prefix is replaced by the upstream path.
3. **Proxying:** what is forwarded unchanged, and what a proxy must change (hop-by-hop headers, `Host`, `X-Forwarded-*`, `Location`).
4. **Resilience:** one pooled client, explicit timeouts, clear 502/503/504 errors, connections always released.
5. **Security:** path-traversal rejection, reserved gateway paths, validated upstream URLs, no internal addresses in errors, no secrets in logs.
6. **Two things I found by testing:** the httpx logger was writing query strings (possible API keys) to the logs, and the Starlette streaming response skips its cleanup on client disconnect.

> **Interview tip:** Lead with the trade-offs, not the feature list: buffering request bodies but streaming responses; a custom route instead of a catch-all; rejecting dot segments instead of normalizing them. Trade-offs are what separate an engineer from a tutorial-follower.

## 2. What Was Built

| Component | File | Responsibility |
|---|---|---|
| `ServiceRoute` | `gateway/routing/models.py` | One validated, immutable route: name, prefix, upstream URL, optional timeout |
| `ServiceRegistry` | `gateway/routing/registry.py` | Register, replace, deregister; `resolve(path)` with longest-prefix matching |
| `ProxyRoute` | `gateway/routing/route.py` | Custom Starlette route: claims only registered prefixes; rejects traversal |
| `ReverseProxy` | `gateway/routing/proxy.py` | Builds the upstream request, streams the response, maps failures |
| Admin API | `gateway/routing/admin.py` | `/admin/services`: GET, POST, PUT, DELETE |
| Wiring | `gateway/main.py` | Registry from settings, HTTP client opened and closed in the lifespan, proxy route added last |

Routing rule: the prefix is **replaced** by the upstream URL's path.

| Client request | Route | Upstream request |
|---|---|---|
| `GET /api/users/7?x=1` | `/api/users` -> `http://127.0.0.1:8001/users` | `GET http://127.0.0.1:8001/users/7?x=1` |
| `GET /api/usersx` | no match (whole segments only) | gateway 404 |
| `GET /api/users/../admin` | matched, but unsafe | gateway 400 |

---

## 3. Core Concepts

### 3.1 Reverse proxy vs forward proxy

A **forward proxy** acts for *clients*: it sits on the client side and reaches arbitrary servers for them (corporate proxies, VPN-style egress). A **reverse proxy** acts for *servers*: clients think they're talking to the origin, while the proxy chooses which backend handles each request. A reverse proxy gives you one public address, hides the topology, and is the natural place for TLS termination, auth, rate limiting, caching and load balancing. Nginx, HAProxy, Envoy and Traefik are reverse proxies; an API gateway is a reverse proxy with API-specific features.

### 3.2 Service registry and service discovery

A **service registry** is the gateway's map of where services live. **Service discovery** is how that map is filled in and kept current.

| Approach | How it works | Examples |
|---|---|---|
| Static config | Routes in config files or environment variables, loaded at startup | Our `GATEWAY_SERVICES`, nginx `upstream` blocks |
| Admin API | An operator or deploy pipeline registers routes at runtime | Our `/admin/services`, Kong Admin API |
| Self-registration | Services register themselves at startup and send heartbeats | Eureka, Consul agents |
| Platform-managed | The orchestrator tracks instances; DNS or endpoints resolve them | Kubernetes Services, AWS Cloud Map |

**Server-side vs client-side discovery:** with server-side discovery (ours), clients call the gateway, and the gateway consults the registry. With client-side discovery, each client queries the registry and calls a service directly (Netflix Ribbon-style). That gives one less hop, but puts discovery logic in every client.

Our registry is **in memory and per process** for now. Brick 7 persists it in PostgreSQL, so registrations survive restarts and can be shared between gateway instances.

### 3.3 Path-based routing

- **Whole-segment matching:** `/api/users` matches `/api/users` and `/api/users/...`, but **not** `/api/usersx`. Plain `startswith` would be a bug, because it would let `/api/users-internal` be routed to the users service.
- **Longest prefix wins:** with `/api/users` and `/api/users/admin` both registered, `/api/users/admin/stats` goes to the more specific route, whatever order they were registered in. This is the same rule IP routing tables use.
- **Prefix replacement:** the upstream URL's path replaces the prefix (`/api/users/7` -> `/users/7`). This one rule covers Kong's `strip_path=true` (upstream at root) and `strip_path=false` (upstream path equals the prefix).
- **Other routing keys:** host-based (`users.api.example.com`), header-based (`X-API-Version: 2`), method-based, or weighted canary routing. Path prefixes are the simplest and most common, and they're enough here.
- **Lookup cost:** a linear scan is O(routes). For thousands of routes, a **trie keyed by path segment** makes lookups O(path depth). Kong compiles routes into a router for exactly this reason.

### 3.4 How the proxy plugs into Starlette's router

Starlette's router asks each route `matches(scope)`, which returns `NONE`, `PARTIAL` or `FULL`. PARTIAL means "the path matches but the method doesn't", which the router turns into a 405 if nothing matches fully.

- **A catch-all endpoint (`/{path:path}`) would break that.** `DELETE /health` would fully match the catch-all, so the correct 405 would become a 404 from the proxy, and every typo'd path would go through proxy code.
- **`ProxyRoute.matches()` returns FULL only when the registry owns the path,** and NONE otherwise. Gateway routes are registered first, and the proxy route last.
- **The match result is stored in the scope** (`scope["route_match"]`), so `handle()` uses the same route. Resolving twice could give different answers if an admin call changed the registry in between.
- **Exceptions raised in `handle()`** (such as a 400 `HTTPException`) still reach our error handlers, because the router runs inside Starlette's exception middleware.

### 3.5 Connection pooling with one shared async client

Opening a connection costs a TCP handshake (one round trip), plus a TLS handshake (one to two more) for HTTPS. **Keep-alive** reuses connections across requests. A **pool** holds those reusable connections.

- **One `httpx.AsyncClient` per gateway process,** created at startup and closed at shutdown (the lifespan `resources` hook). A client per request would pay every handshake every time and leave thousands of sockets in TIME_WAIT, which can exhaust ephemeral ports under load.
- **`max_connections` (100)** caps concurrent upstream connections, so the gateway can't open unbounded sockets toward a struggling service. **`max_keepalive_connections` (20)** caps idle connections kept for reuse.
- **Pool exhaustion:** when all connections are busy, a request waits up to the **pool timeout** and then fails with `PoolTimeout`. We map that to **503**, because the gateway itself is at capacity, not the upstream.
- **`trust_env=False`:** httpx otherwise honours `HTTP_PROXY` and `HTTPS_PROXY` environment variables, and internal traffic could silently go through a corporate proxy.
- **`follow_redirects=False`:** a proxy must relay redirects to the client, not follow them itself.

### 3.6 Hop-by-hop vs end-to-end headers

RFC 9110 (section 7.6.1) divides headers into **end-to-end** headers, which belong to the message and must be forwarded, and **hop-by-hop** headers, which describe a single connection and must *not* be forwarded.

- **Always hop-by-hop:** `Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade` (plus the legacy `Proxy-Connection`).
- **Any header named inside `Connection`** is also hop-by-hop for that message: with `Connection: close, X-Foo`, `X-Foo` must be dropped too.
- **Why it matters:** forwarding `Transfer-Encoding: chunked` alongside a recomputed `Content-Length` creates ambiguous framing, which is the root of **HTTP request smuggling**. Forwarding `Connection: close` could close the pooled upstream connection.
- **`Content-Length` and `Host`** are dropped from the client request and recomputed by httpx for the new upstream request.

### 3.7 `X-Forwarded-*` headers and client identity

Behind a proxy, the upstream sees the *gateway* as its client. The proxy passes the original details along:

| Header | Meaning | Our behaviour |
|---|---|---|
| `X-Forwarded-For` | Chain of client addresses | Append the peer address to the existing chain |
| `X-Forwarded-Host` | The Host the client used | Set from the client's Host; a client-supplied value is discarded |
| `X-Forwarded-Proto` | `http` or `https` | Set from the request scheme |
| `X-Forwarded-Prefix` | The prefix that was stripped | Set to the matched prefix, so the upstream can build public URLs |

- **Spoofing:** anyone can send `X-Forwarded-For: 1.2.3.4`. Only entries added by proxies **you control** are trustworthy, so read the chain from the right and skip your own proxies. This matters for IP-based rate limiting (Brick 4): trusting the leftmost value would let attackers pick their own identity.
- **The standard alternative:** RFC 7239 defines `Forwarded: for=...;proto=...;host=...`. The `X-Forwarded-*` headers are the de facto standard, with wider support.
- **Host:** we send the **upstream's** host, like nginx's default (`$proxy_host`). Virtual-hosted upstreams need their own name, and FastAPI builds redirects from it, which our Location rewriting then maps back.

### 3.8 Bodies: buffer the request, stream the response

- **Request: buffered** (`await request.body()`). This gives a known Content-Length (no chunked uploads to upstreams that dislike them), and the body can be replayed when Brick 6 retries an idempotent request. **Cost:** memory is proportional to the upload size, so Brick 19 adds request-size limits. Streaming uploads matter for very large files; that's a later optimization.
- **Response: streamed** chunk by chunk. Memory stays constant however large the download is, and the client starts receiving bytes before the upstream finishes.
- **`aiter_raw()`, not `aiter_bytes()`:** raw bytes are exactly what the upstream sent, so a gzip body stays gzip and matches the relayed `Content-Encoding` and `Content-Length`. Decoding would require changing those headers and spending CPU on recompression.

### 3.9 Always releasing the upstream connection

A streamed httpx response holds its pooled connection until it is closed.

- **Starlette's `StreamingResponse` skips its background task when the client disconnects** mid-stream, because it raises instead of reaching the cleanup code. Closing the upstream there would leak connections, and under load the pool would drain and every request would get a 503.
- **The fix:** a `StreamingResponse` subclass whose `__call__` closes the upstream in `try/finally`. That covers success, client disconnect and upstream failure.
- **Lesson:** read the framework source for the cleanup path. "Use a background task to clean up" is common advice that is wrong for this case.

### 3.10 Timeouts

Every network call needs a timeout. Without one, a hung upstream holds a gateway connection and coroutine forever, and enough of them take the gateway down, even though it's "only waiting".

| httpx timeout | Bounds | Our default |
|---|---|---|
| connect | Establishing the TCP/TLS connection | 3s (never more than the route timeout) |
| read | Waiting for **each** chunk of response data | 10s, or the route's `timeout_seconds` |
| write | Sending **each** chunk of the request | same as read |
| pool | Waiting for a free pooled connection | same as connect |

- **These are per-operation limits, not a total deadline.** An upstream that sends one byte every 9 seconds never trips a 10-second read timeout. A total deadline (`asyncio.timeout` around the whole exchange) comes in Brick 8.
- **Per-route overrides:** a reporting service may legitimately need 60s, while a user lookup should fail fast.
- **Connect vs read failure:** a connect timeout means the request never arrived, so it's safe to retry. A read timeout means it may have been processed, so retrying a POST could duplicate work. That distinction drives Brick 6's retry policy.

### 3.11 Mapping failures to status codes

| Failure | Status | Reasoning |
|---|---|---|
| Connection refused, DNS failure | **502 Bad Gateway** | The gateway, acting as a gateway, got no valid response from upstream |
| Malformed response, connection reset | **502** | An invalid response from upstream |
| Connect, read or write timeout | **504 Gateway Timeout** | Upstream didn't respond in time |
| Gateway's own pool exhausted | **503 Service Unavailable** | The gateway is temporarily overloaded; retry later |
| Upstream returned 4xx or 5xx | **passed through** | The upstream answered; that answer is the truth |
| Failure after headers were sent | **connection aborted** | The status line is already on the wire, so the only honest signal is a truncated response |

Error messages name the service but **never its internal address**, and the details go to the server log. A real-socket test confirmed the last row: curl reported "end of response with 96 bytes missing" instead of accepting a falsely complete 200.

### 3.12 Location rewriting

When an upstream redirects, its `Location` header contains *its own* address (`http://127.0.0.1:8001/users`). Relaying that unchanged leaks internal topology and sends the client somewhere it can't reach. FastAPI does this for trailing slashes: `/api/users/` -> `/users/` -> 307 to `/users`.

The proxy rewrites `Location` values that are inside the route's upstream space (as an absolute URL or an absolute path) to the gateway's public URL plus the prefix. It leaves values outside that space alone, including protocol-relative `//host` values. This is what nginx's `proxy_redirect default` does.

### 3.13 Path safety: traversal and encoding

- **Path traversal:** `/api/users/../../admin` (or `%2e%2e`) could make the *upstream* resolve outside its base path. We **reject** any path whose decoded segments contain `.` or `..`, a backslash (some servers treat it as `/`), or a NUL byte, with a 400 and before anything is forwarded.
- **Why reject rather than normalize:** normalizing means guessing how the upstream will interpret the path, and mismatches between proxy and backend normalization are a classic source of bypasses. Legitimate clients never send dot segments.
- **Forward the raw path:** `scope["raw_path"]` keeps the client's exact percent-encoding. An identifier like `a%2Fb` must stay `%2F`; decoding it would turn it into a real `/` and change the route on the upstream.
- **Double decoding:** we decode once to *check* the path and forward it still encoded, so `%252e%252e` arrives as literal `%2e%2e` text and can't become traversal unless the upstream wrongly decodes twice.

### 3.14 Query strings

The raw `query_string` bytes are forwarded as-is. Parsing and re-encoding would change parameter order, merge repeated keys (`a=1&a=3`), alter encodings (`%20` vs `+`) and drop empty values (`empty=`), any of which can change meaning or break signatures (signed URLs or HMAC-signed requests).

### 3.15 The admin API and its risks

- **Runtime registration** lets a deployment pipeline add or move services without restarting the gateway. Changes apply to the next request; in-flight requests keep the route they resolved, because routes are immutable.
- **Unauthenticated until Brick 3.** Anyone who can reach it can point `/api/users` at an attacker's server (traffic hijacking) or at internal targets (**SSRF**, server-side request forgery). Mitigations now: bind to 127.0.0.1, validate upstream URLs (http/https only, no embedded credentials, no query or fragment). Later: an admin role (Brick 3), network isolation (Brick 16), and possibly allow-listing upstream hosts.
- **Reserved prefixes:** no service may claim `/admin`, `/health`, `/docs`, `/redoc` or `/openapi.json`. Otherwise a registration could hijack the gateway's own health probe or admin API.
- **Conflicts:** the same name gives 409 (use PUT to replace); the same prefix under a different name gives 409. Nested prefixes are allowed on purpose.

### 3.16 Lifespan-managed resources

`create_app()` gained a `resources` hook: an async context manager entered at startup and exited at shutdown. The gateway opens its httpx client there and sets `app.state.proxy`. If a request arrives before startup or after shutdown, the proxy route returns a clean 503 "Gateway is not ready" instead of crashing on a missing client. Later bricks hang Redis pools and database engines on the same hook.

### 3.17 Testing a proxy

| Technique | What it proves |
|---|---|
| **Recording mock transport** (httpx custom transport) | Exactly what was sent upstream: method, URL, raw path, query, headers, body, timeout values |
| **Exception-raising transport** | Each failure (ConnectError, ReadTimeout, PoolTimeout, ...) maps to the right status and message |
| **Host-routing ASGI transport** | End-to-end behaviour with the *real* service apps, in-process, with no sockets |
| **Real processes** over TCP | Entry points, environment config (`GATEWAY_SERVICES`), real networking, and a real 502 after killing a service |
| **Misbehaving raw-socket upstreams** (manual) | A real read timeout (504 after about 2s) and a body cut short over a real socket |

**A pitfall worth telling:** `httpx.Response(content=...)` built by hand is read eagerly, so streaming it fails with `StreamConsumed`. Real transports return unread streams. The test double had to mimic real transports. If a test double behaves differently from the real thing, your tests are testing the double.

### 3.18 Secrets in logs

httpx logs every request at INFO as `HTTP Request: GET <full URL>`, query string included. For a gateway, query strings can hold API keys or tokens (`?api_key=...`). This was found during manual testing and fixed by setting the `httpx` and `httpcore` loggers to WARNING, with a regression test. **Remaining gap:** Uvicorn's access log also records full query strings; redacting it is part of Brick 9's logging work.

---

## 4. Architecture Decisions: Why A, Not B?

### Why httpx instead of aiohttp or requests?

`requests` is synchronous, so it would block the event loop (see Brick 1). `aiohttp` is mature and fast, but httpx has a requests-like API, sync and async in one library, first-class timeouts and pool limits, HTTP/2 support, and, crucially for testing, **pluggable transports** (`MockTransport`, `ASGITransport`, custom). It's also what FastAPI's test tooling is built on. **Trade-off:** aiohttp is often faster in raw benchmarks. The choice can be revisited in Brick 18 with measurements.

### Why build the proxy in Python instead of putting nginx or Envoy in front?

Building the routing and proxy logic is the point of the project. nginx or Envoy would be faster and battle-tested, and in Brick 20 a production reverse proxy will sit *in front* for TLS. Writing it ourselves is how you learn what those tools do: hop-by-hop headers, pooling, timeouts, redirects, path safety.

### Why a custom `ProxyRoute` instead of a catch-all `/{path:path}` endpoint?

A catch-all fully matches everything, which breaks 405 semantics for gateway routes and sends every unknown path through the proxy. `matches()` consulting the registry keeps the router's normal behaviour and makes "is this proxied?" a single, testable decision.

### Why replace the prefix with the upstream path, instead of a `strip_path` flag?

One rule covers both cases. Stripping: upstream at root (`http://svc:9000`), so `/svc/x` -> `/x`. Preserving: upstream path equals the prefix. Kong uses route paths, a service path and a `strip_path` boolean, which is more knobs and more combinations to reason about.

### Why path-based routing instead of host-based?

Path routing works with a single hostname and certificate, and is easy to test locally. Host-based routing (`users.api.example.com`) needs DNS and wildcard certificates, but isolates cookies and CORS per service. Both are valid, and production gateways usually support both. Paths were enough for this brick.

### Why an in-memory registry instead of Consul, etcd, or a database?

Brick scoping: persistence is Brick 7. In-memory is simplest and fastest, and a lookup is a dictionary scan with no I/O on the request path. **Its limits:** registrations are lost on restart and not shared between gateway instances. Even with a database, the gateway would keep an in-memory *cache* of routes and refresh it, rather than query the database on every request.

### Why JSON in an environment variable for startup routes instead of a YAML file?

Environment variables keep a single configuration mechanism (Twelve-Factor) and work in every deployment platform. pydantic-settings parses JSON into validated models for free. **Trade-off:** long JSON in an env var is ugly to edit. A declarative file (like Kong's DB-less `kong.yml`) is friendlier for large route tables and could be added later.

### Why have an admin API at all, instead of only config plus restart?

Runtime registration is a stated requirement, and it mirrors real gateways (Kong Admin API, Envoy xDS). It allows zero-downtime changes. The cost is a new attack surface, which is why it must be authenticated (Brick 3) and kept off public networks.

### Why buffer request bodies instead of streaming them?

Known length, simpler upstream behaviour, and **replayable** for retries (Brick 6). Streaming uploads save memory for huge payloads, but can't be retried and force chunked transfer encoding. Typical API payloads are small; size limits (Brick 19) make buffering safe.

### Why stream responses instead of buffering them?

Responses can be arbitrarily large (exports, file downloads). Streaming keeps gateway memory constant and lowers time-to-first-byte. **Cost:** an upstream failure mid-stream can't become a clean 502, because the status line has already been sent.

### Why one shared HTTP client instead of one per request or one per service?

Per request: no connection reuse, a handshake on every call, port exhaustion. Per service: isolates pools, so one slow service can't use up every connection; that's a real benefit, and the **bulkhead** pattern (Brick 6/8) is a natural evolution. One shared client with a global cap is the simplest correct start.

### Why send the upstream's Host instead of preserving the client's?

Upstreams with virtual hosting or TLS SNI expect their own name, and frameworks build absolute URLs from Host. The client's Host is preserved in `X-Forwarded-Host`. nginx does the same by default. (Some setups do preserve Host, nginx's `proxy_set_header Host $host`, when the backend must see the public name.)

### Why append to X-Forwarded-For instead of overwriting it?

Overwriting loses information when the gateway sits behind another proxy (a cloud load balancer, or nginx in Brick 20). Appending keeps the chain; *trust* is decided by consumers, who count trusted hops from the right. **The counter-argument:** at a true edge with nothing in front, overwriting removes spoofing. Brick 4 will configure trusted proxy hops explicitly.

### Why 504 for timeouts and 503 for pool exhaustion, rather than 502 for everything?

Different causes need different responses. 504 says "upstream was slow": investigate the service, maybe retry. 503 says "the gateway is saturated": back off. 502 says "upstream is broken or down": page whoever owns it. Lumping them together makes dashboards and alerts useless.

### Why rewrite `Location` headers instead of relaying them?

Relaying leaks internal hostnames and ports, and breaks the redirect for external clients, who can't reach `127.0.0.1:8001`. Rewriting only targets inside the route's upstream space and leaves foreign URLs untouched.

### Why reject dot segments instead of normalizing them?

Normalizing assumes you know exactly how every upstream resolves paths. Differences between proxy and backend normalization are a well-known class of access-control bypass. Rejecting is simpler and safer, and no legitimate client sends `..` in an API path.

### Why forward the raw (percent-encoded) path instead of the decoded one?

Decoding and re-encoding isn't lossless: `%2F` (an encoded slash inside an ID) would become a real path separator and route differently on the upstream. Forwarding the raw path preserves the client's exact meaning.

### Why validate upstream URLs strictly (no credentials, query or fragment)?

Credentials in URLs end up in logs and admin responses. A query string on the base URL would collide with the client's query. Restricting the scheme to http/https blocks `file://`-style abuse. Together they reduce the damage a bad (or malicious) registration can do.

### Why frozen (immutable) route objects?

A request resolves its route once. If an admin call mutated that object mid-request, the request could see half-old, half-new values. With immutable routes, a change replaces the object, and in-flight requests keep a consistent snapshot. No locks are needed.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What does a reverse proxy do, and how does it differ from a forward proxy?

A reverse proxy accepts requests on behalf of backend servers and forwards each one to an appropriate backend. Clients see one address. A forward proxy accepts requests on behalf of clients and reaches arbitrary servers for them. Reverse proxies serve the service owner (load balancing, TLS, auth, caching); forward proxies serve the client side (egress control, anonymity, caching).

### Q2. What is service discovery? Client-side vs server-side?

The mechanism by which callers find the current network locations of services. With server-side discovery, clients call a router or gateway that consults the registry (our gateway, AWS ALB, Kubernetes Services). With client-side discovery, each client queries the registry and load-balances itself (Netflix Eureka with Ribbon). Server-side keeps clients simple; client-side removes a hop but spreads discovery logic around.

### Q3. Explain longest-prefix matching, and why segment boundaries matter.

When several prefixes match, the most specific (longest) one wins, so specialized routes can override general ones. Matching must respect `/` boundaries: `/api/users` shouldn't match `/api/usersx`, or a route meant for one service could capture another service's paths. That would be a correctness *and* a security problem.

### Q4. What are hop-by-hop headers? Give examples.

Headers that apply to a single transport connection rather than the whole message, so a proxy must not forward them: `Connection`, `Keep-Alive`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`, `Proxy-Authorization`, `Proxy-Authenticate`, plus any header named in the `Connection` header.

### Q5. What is `X-Forwarded-For`, and can you trust it?

A comma-separated chain of client IPs, appended to by each proxy. You can trust only the entries added by proxies you operate. The client controls everything to the left of them. To find the real client, read from the right and skip your known proxy hops.

### Q6. What's the difference between 502, 503 and 504?

502 Bad Gateway: the proxy got an invalid response, or none, from upstream (connection refused, reset, garbage). 503 Service Unavailable: the server (here, the gateway itself) is temporarily unable to handle the request, for example overloaded; it may include `Retry-After`. 504 Gateway Timeout: the upstream didn't respond in time.

### Q7. Why must every outbound network call have a timeout?

Without one, a hung dependency holds resources (connections, coroutines, memory) indefinitely. Requests pile up until the caller itself fails, and the failure cascades upstream. Timeouts turn an unbounded wait into a bounded, handleable error.

### Q8. Why use connection pooling?

To reuse TCP and TLS connections instead of paying a handshake on every request. That cuts latency and CPU, and avoids exhausting ephemeral ports through sockets stuck in TIME_WAIT. Pool limits also bound how much load the gateway can put on a backend.

### Q9. Why does the gateway reject `..` in paths?

To prevent path traversal. The upstream would resolve `/users/../../admin` to `/admin`, escaping the route's intended base path and possibly reaching internal endpoints. We check the decoded path (which catches `%2e%2e`) and return 400 before forwarding.

### Q10. Why forward the raw query string instead of parsed parameters?

Parsing and re-encoding can reorder parameters, merge duplicates, change encodings, and drop empty values. That can change meaning or invalidate signed URLs. A proxy should be transparent.

#### Intermediate

### Q11. Walk me through what happens for `POST /api/users` through the gateway.

1. Starlette's router checks the gateway's own routes (`/`, `/health`, `/admin/...`). None match.
2. `ProxyRoute.matches()` resolves the raw path in the registry and finds `user-service`. It returns FULL and stores the match in the scope.
3. `handle()` checks the path for traversal and gets the proxy from `app.state` (503 if the gateway hasn't started).
4. `forward()` buffers the body, builds the upstream URL (`http://127.0.0.1:8001/users` plus the raw query), filters the headers, adds `X-Forwarded-*`, and chooses the timeout.
5. The pooled client sends the request with streaming enabled. Transport errors become 502, 503 or 504.
6. Response headers are filtered and `Location` is rewritten. The status and headers go to the client, and the body streams through. The upstream connection is released in `finally`.

### Q12. How did you keep `DELETE /health` returning 405 once a proxy existed?

The proxy is a custom route, not a catch-all. Its `matches()` returns FULL only for registered prefixes, and `/health` is reserved and never registered. So the router sees a PARTIAL match from the `/health` GET route and no FULL match anywhere, and returns 405 with an `Allow` header.

### Q13. Why does the route stash its match in the scope instead of resolving again in `handle()`?

Between `matches()` and `handle()`, an admin request could replace or remove the route. Resolving twice could pick a different upstream than the one that matched, or none at all. Resolving once gives a consistent decision per request.

### Q14. How do you guarantee upstream connections are always returned to the pool?

The streaming response subclass closes the httpx response in a `finally` block inside `__call__`. That runs on normal completion, on client disconnect (when Starlette raises and skips background tasks), and on mid-stream upstream errors. A test with a tracking stream checks that `aclose()` is called in both the success and failure paths.

### Q15. What happens if the upstream dies halfway through sending the body?

The status line and headers have already gone to the client, so the gateway can't send a 502. It logs a warning and re-raises, which makes the server abort the connection. The client sees a truncated response (curl: "end of response with N bytes missing") rather than an apparently complete but corrupt body. Retrying is up to the client.

### Q16. Why `aiter_raw` instead of `aiter_bytes` when relaying?

`aiter_raw` yields the bytes exactly as received, still compressed if the upstream used gzip. That keeps them consistent with the relayed `Content-Encoding` and `Content-Length` headers. `aiter_bytes` would decompress them, so the headers would lie, and the gateway would waste CPU.

### Q17. How are timeouts configured, and what don't they cover?

httpx applies separate connect, read, write and pool timeouts. Read and write apply **per operation** (each chunk), so a slow-drip upstream can exceed the nominal value indefinitely. There's no total deadline yet; that needs an `asyncio.timeout` around the whole exchange (Brick 8). Per-route `timeout_seconds` overrides the default, and the connect timeout is capped at the route's timeout.

### Q18. How do you route the same service at two different paths, or move it without downtime?

Register two routes (different names and prefixes) pointing at the same upstream. To move a service, `PUT /admin/services/{name}` with the new upstream URL. New requests go to the new location immediately, while in-flight requests finish against the old immutable route object.

### Q19. What's the risk of the admin API, and how is it mitigated today?

It's unauthenticated until Brick 3, so anyone who can reach it can redirect traffic or perform SSRF against internal hosts. Today's mitigations: the gateway binds to 127.0.0.1 by default, gateway paths are reserved, and upstream URLs are validated (http/https only, no credentials, no query or fragment). Planned: an admin role and network isolation.

### Q20. How did you test the proxy without running servers?

With httpx's pluggable transports. A **recording transport** captures the exact upstream request (method, raw path, query, headers, body, timeout extension) and returns canned responses, or raises transport exceptions to test error mapping. A **host-routing transport** dispatches to the real service apps through `ASGITransport`, giving real end-to-end behaviour in-process.

### Q21. What subtle bug did the test double have?

`httpx.Response(content=...)` constructed by hand is read eagerly, so the proxy's `aiter_raw()` raised `StreamConsumed`. Real transports return unread streams. The fix was to re-wrap canned bodies as unread streams in the double. The lesson: a double that behaves differently from reality makes tests fail (or pass) for the wrong reasons.

### Q22. What did you find in the logs during manual testing?

httpx logs each request's full URL at INFO, so `?api_key=SUPERSECRET` landed in the gateway log, even though my own code deliberately avoided logging query strings. I raised the `httpx` and `httpcore` loggers to WARNING and added a regression test. Uvicorn's access log has the same problem; redacting it is scheduled for Brick 9.

#### Advanced and system design

### Q23. How would you scale the registry to thousands of routes and many gateway instances?

Lookups: compile the routes into a segment trie (O(path depth)) or a radix tree, and rebuild it atomically on change. Distribution: store routes in a database or etcd, and have each instance cache them in memory and refresh via change notifications (PostgreSQL LISTEN/NOTIFY, etcd watches, or Envoy-style xDS push), with versioning so every instance converges. Never query a database per request.

### Q24. What is HTTP request smuggling, and how does header handling relate to it?

When a proxy and a backend disagree on where a request ends (`Content-Length` vs `Transfer-Encoding`), an attacker can hide a second request inside the first, which the backend then executes, bypassing the proxy's checks. Defences: never forward `Transfer-Encoding` or hop-by-hop headers; let the client library frame the outgoing request (httpx sets one consistent framing header); reject ambiguous requests. Our server (Uvicorn/h11) also rejects malformed framing on the way in.

### Q25. One upstream becomes very slow. What happens to the gateway, and how would you protect it?

Slow requests hold pooled connections and coroutines until they time out. If they're numerous enough, they consume the shared pool (`max_connections`), and requests to *healthy* services start getting 503 from pool exhaustion. Protections: per-service connection pools or semaphores (the **bulkhead** pattern), tighter per-route timeouts, circuit breakers that fail fast when a service keeps failing (Brick 6), and total request deadlines (Brick 8).

### Q26. Should a gateway retry failed requests? When is it safe?

Only when a retry can't cause duplicate side effects: connect failures (the request never reached the upstream) are safe for any method; read timeouts are safe only for idempotent methods (GET, HEAD, PUT, DELETE, OPTIONS) or requests carrying an idempotency key. Retries need backoff with jitter and a retry budget, or they amplify an outage (retry storms). Buffering request bodies is what makes replay possible. This is Brick 6.

### Q27. How would you support WebSockets or Server-Sent Events through this proxy?

SSE already works: it's a long-lived streamed HTTP response, and we stream responses. Only the read timeout must accommodate idle gaps (heartbeats). WebSockets need an `Upgrade` handshake, which our proxy deliberately strips as hop-by-hop. Supporting them means handling the ASGI `websocket` scope, opening an upstream WebSocket, and pumping frames both ways with two concurrent tasks.

### Q28. How would you add HTTP/2 to the upstream side, and is it worth it?

httpx supports HTTP/2 with `http2=True` (it needs the `h2` package). One connection carries many concurrent streams, which reduces connection count and handshakes. Internal hops often stay on HTTP/1.1 with keep-alive because it's simpler and well understood, and gRPC services require HTTP/2 end to end. You'd measure before switching (Brick 18).

### Q29. Where should TLS terminate?

Commonly at the edge (a load balancer, or nginx in front of the gateway in Brick 20), with plain HTTP or mTLS on a private network behind it. Zero-trust environments re-encrypt to upstreams (`https` upstream URLs, which we already allow) or use a service mesh for mTLS between services.

### Q30. What would make this proxy production-grade beyond the remaining bricks?

Per-route header transformation, a request ID propagated end to end (Brick 9), total deadlines and cancellation (Brick 8), per-service pools (bulkheads), streaming uploads with size limits, HTTP/2 and WebSocket support, upstream TLS verification options, structured access logs with redaction, and a trie-based router.

#### Scenario and debugging

### Q31. Users report intermittent 503s from the gateway, but every service is healthy. What would you check?

Pool exhaustion: the 503 message names "at capacity", and logs show "Connection pool exhausted". Compare the concurrent request rate with `max_connections`. Look for a slow upstream holding connections, and for leaked connections (responses never closed; this is why we close in `finally`). Fixes: raise or partition the pool, shorten timeouts, add a circuit breaker.

### Q32. After a deploy, clients get redirected to `http://10.0.3.7:8001/...`. Why?

A redirect from the upstream wasn't rewritten. Either the `Location` points outside the route's upstream path space (so it's deliberately left alone), or the route's `upstream_url` doesn't match the host or port the upstream uses in its redirects (for example, the service now sees a different Host). Check the route definition against the actual Location header, and make sure the upstream builds redirects from the forwarded Host or prefix.

### Q33. A route `/api/users` swallows requests meant for a new service at `/api/users-v2`. What went wrong?

That would be a non-segment-aware prefix match (plain `startswith`). Our registry matches only at `/` boundaries, so `/api/users-v2` is distinct. If it did happen, the matcher regressed, and `test_prefix_matches_whole_segments_only` would catch it.

### Q34. Requests to an upstream hang for exactly 10 seconds and then return 504. What's happening?

The upstream accepts the connection but doesn't respond within the read timeout (10s by default): it's overloaded, deadlocked, or waiting on its own dependency. Check the upstream's latency and logs. If the endpoint is legitimately slow, set that route's `timeout_seconds`; otherwise fix the upstream.

### Q35. Everything returns 502 right after the gateway starts, but the services are up. Why?

Most likely the routes point at the wrong address: a `GATEWAY_SERVICES` override with old ports or hostnames (for example `127.0.0.1` inside a container, where it means the container itself). Check `GET /admin/services` and the startup "Route ... -> ..." log lines, then curl an upstream directly from the gateway host.

### Q36. Uploads larger than a few hundred MB crash the gateway's memory. Why, and what's the fix?

Request bodies are buffered in full before forwarding. Fixes: enforce a maximum request size (Brick 19) and/or stream uploads to the upstream for designated routes (giving up retries for those routes).

#### Project and behavioural

### Q37. What was the most interesting bug in this brick?

The resource-leak risk in streaming. The common advice is "close the upstream response in a background task", but reading Starlette's source showed that background tasks are skipped when the client disconnects mid-stream. Under load, that would slowly drain the connection pool until everything returned 503. The fix was a `finally` block, plus tests that a tracking stream is closed in both the success and failure paths.

### Q38. How did you decide what to leave for later bricks?

By the brick plan: no auth on the admin API (Brick 3), no retries or circuit breaking (Brick 6), no total deadlines or cancellation handling (Brick 8), no request-size limits (Brick 19), no persistence of registrations (Brick 7). Each is documented as a known limitation, and the design leaves room for it: buffered bodies enable retries, and the `resources` hook will host other pools.

### Q39. What are the known limitations right now?

The admin API is unauthenticated. Registrations are in memory per instance. There's no total request deadline. Request bodies are buffered without a size limit. There's no WebSocket support. A single shared pool means no bulkheads. `X-Forwarded-For` isn't yet interpreted with trusted-hop rules. The Uvicorn access log still records query strings. And an upstream failure mid-stream produces noisy error-level tracebacks in the log.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Reverse proxy | Accepts on behalf of servers; one public address; hides topology |
| Registry | Name -> (prefix, upstream URL, timeout); in-memory now, persisted in Brick 7 |
| Matching | Whole segments only; longest prefix wins; linear scan (trie at scale) |
| Prefix rule | Prefix replaced by the upstream URL's path; raw remainder and query appended |
| ProxyRoute | `matches()` returns FULL only for registered prefixes; keeps 404/405 intact |
| Shared client | One pooled `httpx.AsyncClient` per process; opened and closed in the lifespan |
| Pool limits | 100 connections, 20 keep-alive; exhaustion gives 503 |
| Hop-by-hop | Connection, Keep-Alive, TE, Trailer, Transfer-Encoding, Upgrade, Proxy-*, plus Connection-listed |
| Host | Upstream host sent; client host goes in `X-Forwarded-Host` |
| `X-Forwarded-For` | Append; trust only your own hops, counted from the right |
| Request body | Buffered: known length, replayable for retries; needs size limits |
| Response body | Streamed with `aiter_raw` (bytes unchanged); connection closed in `finally` |
| Timeouts | connect 3s, read/write 10s (per operation), pool 3s; per-route override |
| Error mapping | refused or invalid 502, timeout 504, pool 503, upstream errors passed through |
| Mid-stream failure | Abort the connection; the client sees a truncated body |
| Location | Rewrite upstream URLs and paths to gateway + prefix; leave foreign ones alone |
| Path safety | Reject `.`/`..`/`\`/NUL (decoded) with 400; forward the raw encoded path |
| Query | Forward the raw bytes; never parse and re-encode |
| Admin API | Runtime CRUD; reserved prefixes; validated URLs; unauthenticated until Brick 3 |
| Immutability | Frozen routes: in-flight requests keep a consistent snapshot, no locks |
| Test doubles | Recording transport, ASGI routing transport, real processes, raw-socket bad upstreams |
| Log hygiene | httpx/httpcore at WARNING; query strings can hold secrets |
