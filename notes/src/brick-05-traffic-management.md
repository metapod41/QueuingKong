# Brick 5: Traffic Management and Load Balancing
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I added traffic management to my API gateway. A service can run as several instances, and the gateway spreads requests across the healthy ones using round robin, nginx's smooth weighted round robin, or least connections. Background health checks and real request failures eject dead instances, with hysteresis so they don't flap. A per-service concurrency cap protects services from aggregate overload. GET responses can be cached in Redis, per user by default so personalised data never leaks, with O(1) invalidation by versioned keys that is safe against a fill racing an invalidation. Clients that keep hitting rate limits or guessing credentials are temporarily blocked. I verified it with three real instances: killing one under traffic cost exactly one failed request out of thirty, and it was readmitted automatically after restart."

### The 2-minute version: talk in this order

1. **Scaling out:** several instances per service need a load balancer, and the balancer needs to know which instances are alive.
2. **Strategies and trade-offs:** round robin, smooth weighted round robin, least connections (in-flight per weight); what each one sees and ignores.
3. **Health:** active probes plus passive observation, hysteresis thresholds, 503 when nothing is healthy, and leases so in-flight counts can't leak.
4. **Protection:** a concurrency cap per service (throttling) is different from per-client rate limits.
5. **Caching:** strict cacheability rules, a cache key that includes the user, versioned invalidation, and the fill/invalidate race.
6. **Abuse:** strikes from 401s and 429s, a temporary block checked before any real work, and never blocking the victim of an attack.
7. **Evidence:** a kill test (29 of 30 requests succeeded; the single 502 is what Brick 6's retries will absorb), cache 32 ms vs 12 ms, a deterministic and repeatable test suite.

> **Interview tip:** Two answers that stand out in this brick: "least connections needs in-flight tracking, and the hard part is releasing it exactly once when responses stream" and "a shared cache keyed only by URL leaks one user's data to another". Both show you've thought past the happy path.

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `routing/models.py` | `UpstreamInstance(url, weight)`; route fields for instances, strategy, health path, concurrency cap, cache TTL and scope |
| `load_balancing/strategies.py` | `RoundRobin`, `SmoothWeightedRoundRobin`, `LeastConnections` |
| `load_balancing/pool.py` | Instance health, in-flight counts, `acquire()` returning a `Lease` |
| `load_balancing/health.py` | Background active health checker |
| `caching/cache.py` | Redis response cache, cacheability rules, versioned invalidation |
| `abuse/detector.py`, `hooks.py` | Strikes and blocks, recorded in the 401/429 handlers |
| `routing/pipeline.py` | The ordered per-request steps |
| `traffic_admin.py` | `/admin/cache/{route}`, `/admin/blocks` |

| Measured (three real product-service instances) | Result |
|---|---|
| Round robin, 9 uncached GETs | 3 / 3 / 3, from the instances' own access logs |
| Kill one instance during 30 requests | 29 x 200, 1 x 502; instance ejected; readmitted after restart |
| Cache miss vs hit | 32 ms vs 12 ms; 3 GETs produced 1 upstream request |
| Five invalid API keys from one IP | IP blocked for 900 s, even with a valid token |

---

## 3. Core Concepts

### 3.1 Why load balance, and where

Running N instances of a service gives **capacity** (more throughput), **availability** (survive the loss of one) and **zero-downtime deploys** (replace instances one at a time). Something must spread requests across them and avoid dead ones.

| Layer | Sees | Examples |
|---|---|---|
| L4 (transport) | TCP/UDP connections, IPs and ports | AWS NLB, IPVS, HAProxy in TCP mode |
| L7 (application) | HTTP requests: paths, headers, status codes | nginx, Envoy, HAProxy in HTTP mode, our gateway |

L7 balancing can choose per request (not per connection), route by path, read status codes for health, and cache. The costs are parsing overhead, and terminating and re-originating connections.

### 3.2 Strategies

| Strategy | How it picks | Strength | Blind spot |
|---|---|---|---|
| Round robin | Next in a rotation | Simple, fair for identical work | Ignores load and instance size |
| Weighted round robin | Proportionally to weight | Uneven instance sizes; canaries | Still ignores live load |
| Least connections | Fewest in-flight requests per unit of weight | Adapts to slow requests and slow instances | Needs in-flight tracking; local view only |
| Random / power of two choices | Pick 2 at random, take the less loaded | Near-optimal with no global state | Slightly less even than least connections |
| Consistent hashing | Hash of a key (user, URL) maps to an instance | Stickiness, cache locality | Uneven if keys are skewed |
| Latency-aware (EWMA) | Lowest recent latency | Avoids degraded instances | Feedback loops; needs smoothing |

- **Smooth weighted round robin (nginx):** on each pick, every candidate's running weight grows by its weight; the largest wins and gives back the total. Weights 5:1:1 produce `a a b a c a a`, interleaved, rather than `a a a a a b c`, so a heavy instance never takes a burst. Over each cycle the proportions are exact; a test checks 300:100 for weights 3:1.
- **Least connections** divides in-flight requests by weight (a weight-4 instance is expected to handle 4x the concurrency), and rotates ties so idle instances share traffic.
- **Why least connections beats request counting:** two instances can receive equal request counts while one is slow and piling up open requests. In-flight counts *see* that; round robin can't.

### 3.3 Local vs global balancing state

Each gateway process keeps its own rotation counters and in-flight counts. That's what nginx and Envoy do: it needs no coordination, costs nothing per request, and averages out across many gateway instances. A *global* least-connections view would need shared state on every request (a Redis round trip) and would itself be stale by the time it's read. With many independent balancers, **power of two choices** is the robust choice: picking the best of two random instances avoids the herd effect where every balancer stampedes the same "least loaded" instance.

### 3.4 Health checking

| Kind | Signal | Detects | Weakness |
|---|---|---|---|
| Active | Periodic probe of `<origin>/health` | Down instances even with no traffic | Probe load (gateways x instances); `/health` may be fine while real endpoints fail |
| Passive (outlier detection) | Real requests failing (connect errors, timeouts) | Problems on the real data path, instantly | Needs traffic; can't readmit an instance on its own |

- **Hysteresis:** eject after `unhealthy_threshold` consecutive failures, readmit after `healthy_threshold` consecutive successes. One dropped probe shouldn't evict an instance, and one lucky probe shouldn't readmit a broken one. A test walks the exact sequence.
- **Passive needs active:** an ejected instance gets no traffic, so only probes can bring it back. Passive ejection is therefore enabled only when active checks are.
- **Optimistic start:** new instances are assumed healthy, so they serve immediately and probes eject them within seconds if they're down.
- **All instances unhealthy:** we return **503** (no healthy instances). Envoy's alternative is *panic mode*: below a healthy-percentage threshold (default 50%) it ignores health and spreads across all hosts, betting that the health checks themselves are wrong. That's safer when probes are unreliable, worse when hosts really are down.
- **Which endpoint to probe:** liveness (`/health`) or readiness (`/health/ready`), set per route with `health_check_path`. Readiness is better for balancing, because it means "can serve traffic".
- **Probe cost:** with G gateways and I instances there are G x I probes per interval. Keep checks cheap and intervals sensible, and add jitter in large fleets so probes don't synchronise.

### 3.5 In-flight tracking and leases

Least connections and the concurrency cap need an exact in-flight count. The hard part is decrementing it **exactly once** for every way a request can end:

- the response finished streaming;
- the client disconnected mid-stream;
- the transport failed (connect error, timeout, pool exhausted);
- an exception happened between choosing the instance and sending.

`pool.acquire()` returns a `Lease` with an idempotent `release()`. The proxy reports how the exchange ended through `on_finish(outcome, body)`: immediately for transport errors, or in the streaming response's `finally` block. The pipeline also releases in an `except` clause. Tests assert that in-flight returns to 0 after successes and failures alike. A leaked count would slowly make an instance look busier and busier, until least connections stopped using it and the concurrency cap rejected everything.

### 3.6 Throttling vs rate limiting vs load shedding

| Mechanism | Protects | Key | Our implementation |
|---|---|---|---|
| Rate limiting | Fairness between clients | Per client | Brick 4 (Redis, per user, key or IP) |
| Throttling (concurrency cap) | A service from aggregate overload | Per service | `max_concurrent_requests`, 503 + `Retry-After: 1` |
| Load shedding | The gateway itself | Global | Brick 8 |

**Little's Law** links them: concurrency = throughput x latency. A service handling 200 req/s at 50 ms holds about 10 requests in flight. If its latency degrades to 2 s, the same traffic needs 400 concurrent requests. A concurrency cap turns that latency explosion into fast 503s instead of a growing pile-up that exhausts the gateway's connections and memory.

### 3.7 Failover and the one 502

When an instance was killed, exactly one request failed: it was already routed to the dead instance, its connection was refused, and that failure (plus the probes) ejected the instance. A **connection failure means the request never ran**, so it is always safe to retry on another instance, even a POST. A read timeout is different: the request may have run. That distinction drives the retry policy in Brick 6, which will turn this last 502 into a success.

### 3.8 HTTP caching semantics

| Header | Meaning |
|---|---|
| `Cache-Control: no-store` | Never store this response (or for this request) |
| `Cache-Control: no-cache` | May store, but must revalidate before every use. Not "don't cache" |
| `Cache-Control: private` | Only the end user's own (browser) cache may store it; shared caches must not |
| `Set-Cookie` | User-specific; a shared cache that stores it hands one user's session to others |
| `Vary: X` | The response depends on request header X, so X must be part of the cache key |
| `Age` | Seconds the response has been in a cache |

Our gateway is a **shared cache**, so it refuses `private`, `no-store`, `no-cache` (no revalidation support yet), `Set-Cookie`, and any `Vary` on headers outside its key. Clients can send `no-cache` (fetch fresh and refresh the entry) or `no-store` (bypass). Only 200 responses are stored; caching 404s and errors ("negative caching") is a deliberate non-feature for now.

### 3.9 Cache keys: leaking and poisoning

- **Personalised data:** the same URL (`/api/profile`) returns different data per user. A cache keyed by URL alone would serve Alice's profile to Bob, which is a serious breach. The default `cache_scope="user"` adds the caller's id **and roles** (upstreams see `X-User-Roles` and may filter by role). `shared` is opt-in, for genuinely public data such as a product catalogue.
- **Encoding:** the body is relayed exactly as encoded, so `Accept-Encoding` is in the key; otherwise a gzip body could be served to a client that can't decode it.
- **Cache poisoning:** if a response depends on a request header that is *not* in the key (an "unkeyed input", for example `X-Forwarded-Host` used to build links), an attacker can get a malicious variant cached and served to everyone. That's why responses that `Vary` on unknown headers aren't cached, and why identity headers are always set by the gateway, never by clients.
- **Fingerprint:** a SHA-256 of all key parts gives fixed-length keys with no raw user input in key names.

### 3.10 Invalidation

"There are only two hard things in computer science: cache invalidation and naming things." Our layers:

1. **TTL:** every entry expires; this bounds staleness even if everything else fails.
2. **Write-through invalidation:** a successful POST/PUT/PATCH/DELETE through a cached route invalidates that route. It's coarse (all entries) but always correct, while fine-grained invalidation (which list pages contain product 7?) is error-prone.
3. **Explicit:** `DELETE /admin/cache/{route}`, and on route replacement or removal.

**How: namespace versioning.** Keys look like `qk:cache:{route}:v<N>:<sha256>`. Invalidation is one `INCR` of `qk:cache:{route}:version`: O(1), however many entries exist. Old entries become unreachable instantly and age out by TTL. The alternative (`SCAN` plus `DEL` by pattern) is O(keys), slow, and not atomic.

**The fill race:**

```
t0  request A: lookup, miss (version 0) ... asks the upstream
t1  request B: POST succeeds, invalidates (version -> 1)
t2  request A: upstream answers with pre-write data, stores it
```

If A stored under "the current version" (1), stale data would be served as fresh. A stores under the version *it read at lookup* (0), which is already abandoned. A test reproduces exactly this sequence.

**Not handled yet:** a **cache stampede**. When a popular entry expires, many concurrent misses all hit the upstream at once. The fixes are request coalescing (single-flight: one fetch, everyone waits for it), a short lock, early probabilistic refresh, or `stale-while-revalidate`.

### 3.11 Cache patterns

| Pattern | Who loads the cache | Ours? |
|---|---|---|
| Cache-aside (lazy loading) | The caller, on a miss | Yes: the gateway fills after a miss |
| Read-through | The cache layer itself | Effectively, from the client's point of view |
| Write-through | Writes go to cache and store together | No; we invalidate on write instead |
| Write-behind | Writes go to the cache, flushed to storage later | No (risk of data loss) |

### 3.12 Abusive-client detection

- **Strikes:** invalid credentials (401, but not "no credentials") count against the client IP; being rate limited (429) on one's *own* budget counts against that subject (IP, user or API key).
- **Block:** `threshold` strikes within `window` seconds block the subject for `block` seconds, using one atomic Lua script. Blocked requests get 429 with the remaining time, checked **before authentication**, so a blocked client costs one Redis round trip.
- **Never punish the victim:** the per-account login limit is not a strike. Otherwise an attacker failing logins against Alice's account would get *Alice's* identity blocked.
- **False positives:** an IP block hits everyone behind that IP (an office NAT, a carrier NAT). The test suite even showed an admin on the blocked IP being locked out of the unblock endpoint, which is why admins should operate from a separate network. Mitigations: identity-based blocks for authenticated traffic, IPv6 /64 grouping, short blocks, an unblock API, and allow-lists for known partners.
- **Analogy:** fail2ban (ban IPs after repeated failed logins), moved into the gateway and backed by shared Redis state.

### 3.13 Pipeline order and the cost of rejecting

Order the checks by **cost of rejection**: blocked IP (one Redis read), authentication (CPU), identity block plus rate limit (Redis), authorization (in memory), cache (Redis), throttle and instance choice (in memory), and only then an upstream connection. Rejecting a request should never cost more than serving it would.

### 3.14 Testing

- **Deterministic strategies:** exact pick sequences (`aabacaa`), exact weighted proportions, tie rotation.
- **Simulating load:** acquiring leases by hand to hold instances "busy", then checking least connections avoids them and the concurrency cap trips.
- **Running async code on the app's loop:** `client.portal.call(checker.run_once)` runs one health round deterministically on the TestClient's event loop.
- **Simulating separate clients:** `trusted_proxy_hops=1` plus `X-Forwarded-For`, so the attacker and the admin have different IPs.
- **A flaky expectation fixed by asserting invariants:** passive ejection took "1 or 2" failed requests, depending on whether the first background probe had run yet. Instead of controlling timing, the test asserts what must always hold: at most the threshold of failures, then only 200s, and ejected because of real request failures.
- **Two Redis backends:** cache and abuse store tests run against fakeredis and a real Redis.
- **The model_copy trap:** Pydantic's `model_copy(update=...)` skips validators, so a copied route kept its old instance list while a test passed for the wrong reason. Rebuilt with the constructor.

---

## 4. Architecture Decisions: Why A, Not B?

### Why per-gateway (local) balancing state instead of shared state in Redis?

Load decisions happen on every request and must be sub-microsecond; a Redis round trip per pick would double the gateway's overhead, and the shared view would be stale anyway. Local state is what nginx and Envoy use, and it averages out across instances.

### Why smooth weighted round robin instead of naive weighted round robin?

The naive version sends weight-many consecutive requests to one instance (`aaaaabc`), creating bursts. The smooth version interleaves (`aabacaa`) with exactly the same proportions. Same cost, better behaviour.

### Why least connections in addition to round robin?

Round robin is blind to load: a slow or overloaded instance keeps receiving its full share. In-flight counts reflect actual work in progress, so least connections adapts automatically to uneven request durations and degraded instances.

### Why not power of two choices or consistent hashing (yet)?

P2C shines with many independent balancers and large fleets; with few instances, least connections is simpler and just as good. Consistent hashing is for stickiness or cache locality, which we don't need: the cache is in Redis, not on each instance. Both fit the same `Strategy` interface if needed.

### Why both active and passive health checks?

Active checks find dead instances even without traffic, and bring ejected ones back. Passive checks notice real data-path failures immediately, between probes. Each covers the other's blind spot.

### Why hysteresis thresholds instead of acting on every result?

A single dropped probe or packet would make instances flap in and out, causing uneven load and noisy alerts. Requiring consecutive results trades a few seconds of detection time for stability.

### Why 503 when no instance is healthy, instead of Envoy-style panic mode?

When health checks are trustworthy, sending traffic to known-dead hosts just converts a fast, honest 503 into slow timeouts. Panic mode is the better choice when health probes are unreliable; it's a reasonable future option.

### Why a per-service concurrency cap instead of relying on rate limits?

Rate limits are per client; a thousand well-behaved clients can still overload a service. A concurrency cap bounds the service's total in-flight work, and by Little's Law it fails fast when latency explodes, protecting both the service and the gateway's resources.

### Why cache in the gateway instead of only in services or a CDN?

The gateway sees every request, so it can absorb repeat reads before they reach services, using the same Redis it already depends on. CDNs are better for public, geographically distributed content; service-level caches know their own data best. These layers complement each other.

### Why is the default cache scope per user?

A cache keyed only by URL would serve one user's personalised response to another, a data breach. Safe by default; sharing is an explicit opt-in for public data.

### Why invalidate the whole route on any write, rather than precise keys?

Knowing exactly which cached responses a write affects (lists, filters, pages, related resources) is hard and fragile. Route-wide invalidation is always correct, and with versioned keys it costs one `INCR`. Precision can be added for hot routes later.

### Why versioned keys instead of deleting matching keys?

Deleting by pattern needs `SCAN` over the keyspace (O(N), slow, non-atomic, and in a cluster it must run on every node). Bumping a version is O(1) and atomic, and TTLs clean up the orphans.

### Why record abuse strikes in exception handlers instead of in each code path?

Every 401 and 429, whether from a proxied route, login or an admin endpoint, passes through the handlers. One place means consistent counting and no double counting. (The first draft counted in the pipeline too, and would have double-counted proxied requests.)

### Why check blocks before authentication?

A blocked client should cost as little as possible. Checking the IP block first means no token parsing, no key hashing, no rate-limit script: one Redis read, and done.

### Why extract a pipeline class from the proxy route?

The handler grew from 5 steps to 11, each with its own failure mode. A dedicated, ordered pipeline keeps the order explicit and reviewable, and separately testable.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What's the difference between L4 and L7 load balancing?

L4 balances TCP/UDP connections using IPs and ports, without reading the payload: fast, protocol-agnostic, but per connection. L7 parses HTTP and decides per request using paths, headers and status codes; it can route, cache and health-check semantically, at the cost of terminating connections and parsing.

### Q2. Compare round robin, weighted round robin and least connections.

Round robin rotates evenly and ignores load. Weighted round robin sends traffic in proportion to capacity (smooth WRR interleaves picks). Least connections sends each request to the instance with the fewest in-flight requests per unit of weight, adapting to slow requests and degraded instances.

### Q3. What is smooth weighted round robin?

nginx's algorithm. Each pick adds every candidate's weight to its running score, picks the highest, and subtracts the total weight from the winner. It produces exact proportions with maximal interleaving: 5:1:1 gives `a a b a c a a`.

### Q4. Active vs passive health checks?

Active checks probe instances on a timer, so they find failures without traffic and can readmit instances. Passive checks (outlier detection) watch real requests for connect errors and timeouts, so they react instantly on the real data path but need traffic. Use both.

### Q5. Why use thresholds for health state changes?

Hysteresis: consecutive failures before ejecting and consecutive successes before readmitting prevent flapping from transient blips, which would otherwise cause load oscillation and alert noise.

### Q6. What's the difference between rate limiting and throttling?

Rate limiting enforces a per-client budget over time (fairness). Throttling, as built here, caps concurrent work for a service regardless of client (overload protection). Both answer quickly instead of letting work pile up.

### Q7. What does `Cache-Control: no-cache` mean?

Not "don't cache": it means a cache may store the response but must revalidate with the origin before each use. `no-store` means don't store. `private` means only the user's own cache may store it.

### Q8. Why is `Vary` important for a shared cache?

It declares which request headers the response depends on. A shared cache must include them in its key, or it will serve a variant to clients it wasn't meant for (wrong encoding, wrong language, or someone else's data). We refuse to cache responses that vary on headers outside our key.

### Q9. What is cache invalidation by namespace versioning?

Store entries under keys that include a version number, and invalidate by incrementing the version. Old entries become unreachable instantly (O(1)) and expire via TTL, with no key scanning or mass deletion.

### Q10. What's Little's Law, and why does it matter for gateways?

L = lambda x W: items in a system = arrival rate x time in the system. At a fixed request rate, rising latency means proportionally more concurrent requests. Capping concurrency turns a latency spike into fast rejections instead of unbounded queues and memory growth.

#### Intermediate

### Q11. How do you keep in-flight counts correct with streaming responses?

Increment at acquisition; decrement exactly once when the exchange ends, for every ending: stream complete, client disconnect, transport error, or an exception before sending. A lease with an idempotent `release()`, called from the streaming response's `finally` block and from error paths, guarantees it. Tests check the count returns to zero.

### Q12. An instance dies. Walk through what happens.

In-flight and new requests routed to it fail to connect: the client gets a 502 and the lease records a passive failure. Health probes fail too. After `unhealthy_threshold` consecutive failures it's ejected, so new requests go only to healthy instances. Probes continue; after `healthy_threshold` successes post-restart it's readmitted. In our test, 29 of 30 requests succeeded.

### Q13. How could that one 502 be avoided?

Retry on another instance. A connection failure means the request never reached the service, so retrying is safe even for POST. A read timeout is not safe to retry for non-idempotent requests, because the work may have happened. Retries need budgets and backoff to avoid amplifying outages (Brick 6).

### Q14. Why not count passive failures when active checks are disabled?

Because an ejected instance receives no traffic, only active probes can ever readmit it. Without them, a passive ejection would be permanent. So passive ejection is tied to active checking.

### Q15. What happens when every instance is unhealthy?

We return 503 with `Retry-After`, without calling anything. The alternative, panic mode (route to all instances anyway), assumes the health checks might be wrong; it's safer with unreliable probes, worse when hosts really are down.

### Q16. How does the cache avoid leaking one user's data to another?

The default scope is per user: the key includes the caller's id and roles. Responses with `Set-Cookie` or `Cache-Control: private` are never stored, and `shared` scope must be opted into per route, for public data only.

### Q17. Explain the fill/invalidation race and how you solved it.

A miss starts fetching from the upstream; meanwhile a write invalidates the route; then the fetch completes and stores pre-write data. If stored under the new version, it would be served as fresh. We store under the version read at lookup, which the invalidation already abandoned, so the stale fill is unreachable.

### Q18. Why do cache hits still carry rate-limit headers?

Rate limiting runs before the cache lookup: a hit still counts against the caller's budget, because the client is still making a request. Caching saves upstream work, not quota.

### Q19. How do abuse blocks differ from rate limits?

Rate limits throttle *now* ("too fast this minute"). Blocks react to a *pattern* ("this client keeps violating limits or guessing credentials") with a longer exclusion, checked before any other work. They escalate the response to persistent misbehaviour.

### Q20. Why aren't per-account login failures strikes?

Because the attacker controls them: failing logins against Alice's username would get Alice's identity blocked. Strikes only count against the subject making the requests (their IP, their own user or key).

### Q21. How did you test health checks deterministically?

Unit tests call `run_once()` with an httpx `MockTransport` that answers per host. Gateway tests disable background checks by default, enable them with a long interval when needed, and run one round on the app's own event loop via `TestClient.portal.call(checker.run_once)`.

#### Advanced and system design

### Q22. How would you balance across hundreds of gateways and thousands of instances?

Use power of two choices (or EWMA latency) with local state, which avoids the herd effect without coordination. Get instance lists from service discovery (Kubernetes endpoints, Consul) instead of static config, add jitter to health probes, prefer passive outlier detection over very frequent probes, and consider subsetting (each gateway talks to a subset of instances) to bound connection counts.

### Q23. When would you use consistent hashing?

When requests for the same key should land on the same instance: per-instance caches, sticky sessions, sharded state. Use virtual nodes for balance, and bounded-load variants to stop hot keys overloading one node. Adding or removing an instance remaps only about 1/N of the keys.

### Q24. How would you prevent a cache stampede?

Coalesce concurrent misses for the same key (single-flight: one upstream call, everyone awaits it). Or take a short Redis lock so only one filler runs, or refresh entries probabilistically before expiry (XFetch), or serve stale while revalidating in the background. Also add TTL jitter so entries don't expire together.

### Q25. What is cache poisoning, and how does your design resist it?

An attacker makes the cache store a malicious variant: a response influenced by an unkeyed input (for example a header used to build URLs), which is then served to everyone. Defences here: identity headers are set by the gateway and never taken from clients; responses that `Vary` on headers outside the key aren't cached; per-user scope by default; and only 200 responses without `Set-Cookie`.

### Q26. How would you support conditional requests (ETag/304)?

Store the upstream's `ETag`/`Last-Modified`. On a hit, answer `If-None-Match` with 304 directly. On expiry, revalidate upstream with a conditional GET and refresh the TTL on a 304, instead of re-downloading the body. That would also let the gateway honour `no-cache` properly.

### Q27. How would you roll out a new version of a service gradually?

Weighted instances: add the new version with weight 1 against weight 99, watch error rates and latency, then increase step by step. Alternatively, route by header or user cohort. Health checks and passive ejection catch a broken canary automatically; a circuit breaker (Brick 6) catches canaries that return errors.

### Q28. Why might `/health` be the wrong probe target?

Liveness can be OK while the service can't serve real requests (its database is down). Probing readiness (`/health/ready`) aligns load balancing with "can do useful work". The trade-off: a shared dependency failing makes every instance unready at once, so you need a policy for that (503 vs panic).

#### Scenario and debugging

### Q29. Least connections keeps avoiding one healthy instance. What do you check?

A leaked in-flight count: some exit path didn't release its lease, so that instance looks permanently busy. Check `GET /admin/services/{name}/instances` for an `in_flight` value that never drops at idle; then look for new code paths that bypass `on_finish` or the pipeline's `except` release.

### Q30. Users see each other's data. What's the likely cause in this system?

A route configured with `cache_scope="shared"` that serves personalised responses, or an upstream response varying on something not in the key. Switch the route to `user` scope, invalidate it (`DELETE /admin/cache/{route}`), and audit which routes are shared.

### Q31. After a deploy, clients get stale data for 30 seconds after updating it. Why?

The update didn't go through the cached route (for example it was written via another service or route), so write-through invalidation never ran, and entries live until their TTL. Fixes: invalidate explicitly from the writer, shorten the TTL, or invalidate related routes.

### Q32. An instance flaps between healthy and unhealthy every few seconds. What's going on?

Probes are borderline: health responses take about as long as the timeout, or the instance alternates between OK and failing under load. Look at `last_error` and probe latency. Raise the thresholds or the timeout, and check whether the health endpoint does expensive work.

### Q33. A whole office reports 429 "Temporarily blocked". What happened?

They share one public IP (NAT), and some clients behind it accumulated strikes (invalid credentials, or rate limits on anonymous routes), which blocked the shared IP. Lift the block (`DELETE /admin/blocks/ip:...`), consider allow-listing the office, and prefer authenticated access so limits and blocks apply per identity.

### Q34. A route has `max_concurrent_requests=100`, but the service only sees about 60 concurrent requests and clients get 503s. Why?

The cap counts requests until their responses finish streaming to the client: slow clients downloading large bodies hold slots after the service is done. Raise the cap, cache or compress large responses, or count only the upstream phase by buffering small responses.

#### Project and behavioural

### Q35. What did the real three-instance test teach you?

That failover works but isn't free: one request in thirty still failed during the ejection window, because the request was already committed to the dead instance. It made the need for safe retries concrete, and showed a Windows detail: probes to a closed port surfaced as `ConnectTimeout`, not "refused".

### Q36. What design mistake did you catch before it shipped?

Double counting of abuse strikes: the first draft recorded strikes in the pipeline *and* in the exception handlers, so proxied 429s would have counted twice and blocked clients at half the threshold. Moving strike recording into the handlers alone fixed it, and covered gateway endpoints too.

### Q37. What are the known limitations?

Balancing state is per gateway process. No retries or failover yet (Brick 6). No cache stampede protection or conditional revalidation. Route-wide cache invalidation is coarse. IP blocks can catch shared NAT users. Health checks probe from every gateway (load scales with gateway count). Instance data isn't shared between instances until PostgreSQL (Brick 7).

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| L4 vs L7 | Connections and IPs vs HTTP requests, paths and status codes |
| Round robin | Rotate; ignores load and size |
| Smooth WRR | Running weights; 5:1:1 gives aabacaa; exact and interleaved |
| Least connections | Min in-flight / weight; ties rotate; needs exact in-flight tracking |
| P2C | Best of 2 random picks; no herd effect; good for many balancers |
| Consistent hashing | Stickiness and cache locality; ~1/N keys move on change |
| Local state | Each gateway balances its own traffic (like nginx and Envoy) |
| Active health | Timer probes of /health; finds dead instances; readmits them |
| Passive health | Real connect errors and timeouts; instant; needs active checks to readmit |
| Hysteresis | N failures to eject, M successes to readmit; no flapping |
| None healthy | 503 (vs Envoy panic mode: route to all) |
| Lease | Exactly-once release: stream end, disconnect, transport error, exception |
| Throttle | Per-service concurrency cap; 503 + Retry-After: 1 |
| Little's Law | Concurrency = rate x latency; latency spikes mean concurrency spikes |
| Failover | Connection failure: never ran, safe to retry anywhere (Brick 6) |
| Cacheable | GET 200, no Set-Cookie/private/no-store/no-cache, known Vary, size limit |
| Cache key | Method, path, query, Accept, Accept-Encoding (+ user and roles by default) |
| Shared scope | Opt-in; public data only; otherwise cross-user leaks |
| Invalidation | TTL + successful writes + admin; INCR the route version (O(1)) |
| Fill race | Store under the version read at lookup; stale fills are unreachable |
| Stampede | Not handled: single-flight, locks, early refresh, stale-while-revalidate |
| Poisoning | Unkeyed inputs; never cache unknown Vary; identity set by the gateway |
| Abuse strikes | 401 (invalid credentials) on IP; 429 on own subject; never per-account login |
| Block | Checked before authentication; 429 + remaining time; admin list and unblock |
| Pipeline order | By cost of rejection: block, authn, limit, authz, cache, throttle, balance, forward |
