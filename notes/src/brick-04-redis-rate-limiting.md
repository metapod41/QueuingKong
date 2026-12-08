# Brick 4: Redis and Distributed Rate Limiting
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I built distributed rate limiting for my API gateway on Redis. Three algorithms (fixed window, sliding window and token bucket) are implemented as Lua scripts, so each check-and-update is atomic inside Redis, and every gateway instance shares one budget per caller. Limits follow the caller's identity: per API key, per user, or per client IP for anonymous traffic, with client IPs read safely from X-Forwarded-For through a configured number of trusted proxies. Login is limited per IP and per account, before the expensive password hash, which closes the brute-force gap from the auth brick. I tested every algorithm against both an in-process fake and a real Redis, proved that 50 concurrent requests against a limit of 10 admit exactly 10, ran two real gateway processes sharing one Redis, and measured what fail-open really costs when Redis hangs."

### The 2-minute version: talk in this order

1. **Why:** protect backends and cost, stop abuse and brute force, keep usage fair.
2. **Why distributed:** with N gateway instances, per-instance counters allow N times the limit. Shared Redis state fixes that.
3. **Correctness:** read-decide-write must be atomic, so it runs as Lua scripts in Redis, with Redis server time and a TTL on every key.
4. **Algorithms and trade-offs:** fixed window (cheap, boundary bursts), sliding log (exact, O(limit) memory), token bucket (smooth refill with bursts).
5. **Policy:** identity tiers; login per IP and per account; placement after authentication and before authorization; standard 429 and headers.
6. **Failure:** fail-open by default. Measured: requests survive a hung Redis but each one waits the 0.5 s socket timeout, which motivates the circuit breaker in Brick 6.
7. **Bugs found:** rates couldn't be set from environment variables (pydantic-settings JSON-decoded `"600/minute"`); timed-out Redis commands still executed after Redis recovered.

> **Interview tip:** The strongest signal in a rate-limiting answer is naming the race ("two instances both read 9 of 10") and how atomicity fixes it, then the boundary-burst flaw of fixed windows. Most candidates stop at "use INCR with EXPIRE".

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `core/redis.py` | Pooled async Redis client; short timeouts; never logs passwords from the URL |
| `rates.py` | `Rate` parsed from `"600/minute"`, `"5/m"`, `"100/15m"` |
| `algorithms.py` | Three Lua-script limiters returning `{allowed, remaining, reset_ms, retry_ms}` |
| `identity.py` | Trusted-proxy client IP, IPv6 /64 buckets, identity tiers, hashed account keys |
| `service.py` | Policies, fail-open/closed, headers, 429 and 503 handlers |
| `dependencies.py` | `enforce_rate_limit` for the gateway's own endpoints |

| Scope | Default |
|---|---|
| Anonymous (per IP or /64) | 60/minute |
| User (JWT) | 600/minute |
| API key (per key) | 1200/minute |
| Login, per IP | 20/minute |
| Login, per account | 5/minute |
| Registration, per IP | 10/hour |

---

## 3. Core Concepts

### 3.1 Why rate limit, and related terms

- **Protect capacity:** one client (buggy or malicious) mustn't exhaust shared resources and degrade everyone else.
- **Security:** slow down brute force, credential stuffing, scraping and enumeration.
- **Fairness and cost:** stop one tenant consuming the budget; enforce plan tiers.

| Term | Meaning |
|---|---|
| Rate limiting | Reject requests beyond N per period (our 429) |
| Throttling | Often used loosely for the same thing; strictly, slowing (delaying) requests instead of rejecting them |
| Quota | Large budgets over long periods (requests per month), usually for billing |
| Load shedding | The *server* drops work when it is overloaded, regardless of who sent it (Brick 8) |

### 3.2 Why the limit must be distributed

With three gateway instances behind a load balancer, per-instance in-memory counters allow up to **3x** the intended limit, and the effective limit changes as you scale. Alternatives:

- **Sticky routing** (always send a client to the same instance): brittle. It breaks when instances come and go, and anonymous clients have no stable key.
- **Divide the limit by N:** wrong as soon as traffic is uneven or N changes.
- **Shared state (Redis):** one budget, whatever the instance count. The cost is a network round trip (sub-millisecond on a LAN) and a dependency.

### 3.3 Redis concepts used

- **Single-threaded command execution:** Redis runs one command (or script) at a time, which is what makes scripts atomic. (Redis 6+ uses I/O threads for networking, but execution is still serial.)
- **Data structures:** string (counter), hash (`{tokens, ts}`), sorted set (timestamps scored by time).
- **TTL/expiry:** `PEXPIRE` makes Redis delete keys automatically, so memory is bounded by *active* clients only.
- **Persistence isn't needed:** losing rate-limit counters on a Redis restart just gives clients a fresh budget, so this workload needs no durability.

### 3.4 Atomicity: the core problem

A limiter is read, then decide, then write. Done as separate commands:

```
Gateway A: GET count -> 9        Gateway B: GET count -> 9
Gateway A: 9 < 10, allow         Gateway B: 9 < 10, allow
Gateway A: SET count 10          Gateway B: SET count 10   (11 requests allowed)
```

| Approach | Verdict |
|---|---|
| `INCR` alone | Atomic, but can't express "only if under the limit", and the separate `EXPIRE` has its own race |
| `MULTI/EXEC` | Runs commands atomically, but you can't read a value *inside* the transaction to decide what to do |
| `WATCH` + `MULTI` | Optimistic locking: retry on conflict. Correct, but wasteful under contention, which is exactly when a rate limiter is busiest |
| **Lua script** (chosen) | The whole read-decide-write runs atomically in Redis in one round trip |
| Redis Functions (7.0+) | Like scripts, but loaded once as named libraries; a good evolution |

- **`EVALSHA`:** `register_script` sends only the script's SHA1 hash; if Redis replies `NOSCRIPT` (for example after a restart), the client resends the full source once.
- **Keep scripts short:** while a script runs, Redis serves nobody else. Ours are O(1), or O(limit) for the sliding log.

### 3.5 Fixed window

```
GET count; if count + cost > limit: deny
INCRBY count cost; on first hit: PEXPIRE window
```

- **The classic bug (avoided):** `INCR` then `EXPIRE` as two client calls. If the client crashes or times out in between, the key never expires and the client is blocked forever. In a Lua script both run together, and the script also *heals* a key found without a TTL.
- **Boundary burst:** with 100/minute, a client can send 100 at 0:59 and 100 at 1:00, which is 200 in two seconds. A test reproduces it: 10 requests in about 1 s against a 5/second limit.
- **Anchored vs aligned windows:** ours starts at the client's first request (anchored, so clients are spread out); aligned windows (on the clock minute) make everyone reset at once, causing a thundering herd.

### 3.6 Sliding window log

A sorted set per client: score = request timestamp, member = a unique id.

```
ZREMRANGEBYSCORE key -inf (now - window)    drop entries outside the window
ZCARD key                                   requests in the last window
if count + cost > limit: deny, retry = oldest_needed + window - now
else ZADD key now <unique member>; PEXPIRE key window
```

- **Exact:** never more than `limit` requests in *any* rolling window, so no boundary burst.
- **Memory O(limit)** per active client: 1,200 entries for 1200/minute. That's fine for API limits, but not for 1M/day.
- **Unique members:** two requests in the same millisecond would otherwise share a member and count as one. A test checks this.
- **Precise `Retry-After`:** the time until enough of the oldest entries expire.
- **Sliding window counter** (alternative): keep only this window's and last window's counts, and estimate `prev * (1 - elapsed/window) + current`. O(1) memory and nearly exact; Cloudflare describes using it.

### 3.7 Token bucket

A bucket holds up to `capacity` tokens and refills continuously at `capacity / period` tokens per millisecond. Each request takes `cost` tokens, or is denied.

- **Lazy refill:** there's no background timer. Each request computes `tokens + elapsed * rate`, capped at capacity, from the stored timestamp. That's O(1) state per client.
- **Bursts then smooth flow:** an idle client can burst up to capacity, then gets a steady `rate`. That fits real clients well, and Stripe's public write-up describes token buckets in Redis.
- **Fractional tokens** are stored as strings, because Redis truncates Lua numbers to integers in replies (verified: 2.7 came back as 2).
- **A clock moving backwards** must not mint tokens: elapsed time is clamped at 0, and the stored timestamp never decreases. A test covers it.
- **Related algorithms:** the *leaky bucket* drains a queue at a fixed rate, smoothing output instead of allowing bursts. *GCRA* (generic cell rate algorithm) is a token bucket that stores a single timestamp (used by the redis-cell module).

### 3.8 Whose clock?

Gateway machines' clocks drift. If each instance passed its own "now", a fast clock would expire window entries early and a slow one late. The scripts call Redis `TIME` instead: **one clock for every instance**. (Redis 5+ allows non-deterministic commands in scripts by replicating the script's *effects* rather than the script itself; Redis 7 always does that.) Tests inject a controllable clock through the same argument, which makes refill and expiry testable without sleeping.

### 3.9 Key design

`qk:rl:<algorithm>:<scope>:<identifier>`, for example `qk:rl:sliding_window:login-account:4813494d...`

- **Namespaced** (`qk:rl`), so keys are easy to find, measure and delete.
- **The algorithm is in the key:** switching algorithms never runs a string command against an old sorted set (which would fail with `WRONGTYPE`).
- **Usernames are hashed:** a fixed length, no client-controlled characters in key names, and no plaintext usernames in Redis.
- **Redis Cluster:** a script may only touch keys in one hash slot. Each of ours uses exactly one key, so it's cluster-safe. A multi-key script would need hash tags (`{user:42}:a`, `{user:42}:b`).

### 3.10 Who is "the client"? IPs, proxies and identities

- **Prefer identity over IP:** many users share one IP (offices, mobile carrier NAT), and one attacker can rotate IPs. Authenticated traffic is limited per user or per key; IP limits apply only to anonymous traffic and to the login and registration endpoints.
- **Per key, not per user, for API keys:** one runaway CI job shouldn't starve its owner's interactive use or their other keys.
- **`X-Forwarded-For` is client-controlled on the left.** Trust exactly `trusted_hops` entries from the right (the ones your own proxies appended). Trusting the leftmost entry lets an attacker choose a new IP per request, and a test proves spoofing doesn't help.
- **IPv6:** a single subscriber usually controls a whole /64 (2 to the power 64 addresses), so IPv6 clients are limited per /64; IPv4-mapped addresses are unwrapped.

### 3.11 Brute force and credential stuffing

| Attack | Pattern | Limit that stops it |
|---|---|---|
| Brute force | Many passwords against **one account**, possibly from many IPs | Per account (hashed username): 5/minute |
| Credential stuffing | Leaked username/password pairs across **many accounts** from few IPs | Per IP: 20/minute |

- **Checked before the password hash:** a blocked attempt costs the attacker a 429 and the gateway about nothing. A test counts hash calls: five attempts at a limit of one means one Argon2 run.
- **Even the correct password gets 429** once the account limit is hit. That protects the account, but an attacker can deliberately keep a victim locked out (lockout-as-denial-of-service). That's why the window is short (1 minute) rather than a hard lockout; in production you'd add CAPTCHA, MFA, or trusted-device exceptions.

### 3.12 HTTP contract

- **429 Too Many Requests** (RFC 6585) with **`Retry-After`** (seconds), in the standard error envelope.
- **`X-RateLimit-Limit`, `-Remaining`, `-Reset`** on limited responses: the widely used convention (GitHub and others). The IETF httpapi working group is standardizing `RateLimit` and `RateLimit-Policy` fields; a later migration would mean emitting both.
- **Denied requests don't consume quota:** a client that politely retries at the limit isn't pushed further back. Ignoring `Retry-After` and hammering doesn't extend the block either; it just keeps getting 429s cheaply.
- **Never limited:** `/health` (load balancers poll it constantly) and docs.

### 3.13 When Redis fails

| Mode | Redis down | Readiness | When to choose |
|---|---|---|---|
| **Fail-open** (default) | Allow, without limits; warn at most every 30 s | Redis not checked | Availability matters more than strict limits |
| **Fail-closed** | 503 + `Retry-After: 5` | `/health/ready` checks Redis and returns 503 | Abuse is costlier than downtime (expensive downstream calls, strict quotas) |

Measured findings with a paused (hung) Redis:

- **Fail-open isn't free:** every request still waited for the 0.5 s Redis socket timeout. Latency went from about 13 ms to about 530 ms, while the requests themselves succeeded. The fix is to stop calling a known-dead Redis for a cooldown period: a **circuit breaker** (Brick 6). Until then, the socket-timeout setting caps the penalty.
- **A timed-out command may still execute:** after Redis resumed, one "failed" request turned out to have been counted. The command had reached Redis before the client gave up. *Timeout means "unknown outcome"*, the same lesson as upstream read timeouts.
- **Soft vs hard dependency:** with fail-open, Redis is *soft*, so it must not affect readiness; otherwise a Redis outage would pull every gateway out of the load balancer and turn degraded limiting into a full outage.

### 3.14 Placement in the pipeline

1. Path safety, then gateway readiness.
2. **Authentication** (who are you?). Invalid credentials get 401 and aren't counted.
3. **Rate limit** by identity.
4. **Authorization:** forbidden attempts still used quota, so probing admin routes is limited too.
5. Forward the request, and add the `X-RateLimit-*` headers to the upstream response.

The gateway's own endpoints (`/auth/me`, `/auth/api-keys`, `/admin/*`) share the same per-identity budget through a FastAPI dependency. FastAPI caches dependencies per request, so authentication still runs once.

### 3.15 Testing distributed, time-based code

- **fakeredis with Lua** (via `lupa`) runs the real scripts in-process: fast, isolated per test with a fresh `FakeServer`.
- **The same tests run against a real Redis** (parametrized, marked `redis`, skipped when no server is reachable). 30 cases passed on Redis 7.4.
- **An injected clock** tests refill and expiry exactly, with no sleeping. The fixed window depends on real TTLs, so two tests sleep about 1 s.
- **Concurrency:** 50 concurrent hits against a limit of 10 admit exactly 10, for all three algorithms, against both backends.
- **Multi-instance:** two limiter objects on separate connections share one budget; two full gateway apps sharing one fake server; two *real gateway processes* sharing a real Redis.
- **Outages:** `FakeServer.connected = False` simulates Redis vanishing, covering both fail modes, readiness and recovery.
- **A bug the tests missed:** every test set rates through constructor arguments, while operators set them through environment variables, which pydantic-settings tried to JSON-decode, so the gateway refused to start. Found only by running the real process. Fixed with `NoDecode`, plus environment and `.env` tests.

---

## 4. Architecture Decisions: Why A, Not B?

### Why Redis instead of in-memory counters?

In-memory limits are per instance: the effective limit grows with the instance count and resets on every deploy. Redis gives one shared budget with sub-millisecond operations, TTL-based cleanup and atomic scripts.

### Why Redis instead of PostgreSQL for counters?

Rate limiting means a write on almost every request. A relational database would pay durability (WAL writes), row locks and vacuum for data nobody needs to keep. Redis is in memory, single-threaded and atomic per script, a natural fit for short-lived counters.

### Why Lua scripts instead of MULTI/EXEC or WATCH?

MULTI/EXEC can't make decisions based on values read inside the transaction. WATCH-based optimistic locking retries under contention, which is exactly when a limiter is hottest. A Lua script reads, decides and writes atomically in one round trip.

### Why the sliding window log as the default?

It's exact, easy to explain, and has no boundary bursts. Its O(limit) memory is acceptable at API-scale limits (hundreds to thousands per minute). With very high limits, use the token bucket or a sliding window counter. All three are one setting away.

### Why also offer fixed window and token bucket?

They're the standard trade-off points: the fixed window is the cheapest and simplest to reason about; the token bucket allows bursts after idle periods with O(1) state. Offering all three behind one interface (`hit(key, rate, cost)`) makes the trade-off a configuration choice, not a rewrite.

### Why Redis server time instead of the gateway's clock?

Instances' clocks drift, and mixing clocks corrupts window and refill math. Redis `TIME` gives one authoritative clock. The cost is that tests need a way to inject time, which the same script argument provides.

### Why fail open by default?

Rate limiting is protective, not core functionality. Turning a Redis outage into a full API outage is usually worse than briefly running without limits. Fail-closed remains available for deployments where abuse is costlier than downtime.

### Why limit after authentication instead of before?

Limiting by identity needs to know the identity. Limiting before authentication could only be per IP, which punishes NATed users and is easy for attackers to evade. Invalid-credential floods are cheap to reject (signature or hash checks), and a WAF or edge IP limit can handle volumetric floods.

### Why limit before authorization?

So repeated forbidden attempts (probing admin endpoints) also use up budget, instead of being free.

### Why limit API keys per key rather than per owner?

Isolation: one automation going haywire shouldn't lock its owner out of their interactive session or their other integrations. Per-key limits are also what Stripe-style APIs expose.

### Why don't denied requests consume quota?

Counting denials punishes well-behaved clients that retry right at the limit, and creates a feedback loop where a client is never let back in. Not counting them keeps `Retry-After` honest.

### Why hash usernames in keys?

To avoid client-controlled characters and unbounded lengths in key names, and plaintext usernames in a cache. A SHA-256 prefix is fixed-length and still uniquely identifies the account.

### Why put the algorithm in the key name?

Each algorithm uses a different Redis type. Switching algorithms with shared names would hit `WRONGTYPE` errors or misread data. With the algorithm in the key, a switch simply starts fresh counters.

### Why implement this instead of using a library such as slowapi or limits?

The brick's goal is to implement the core algorithm and its distributed correctness ourselves. We still rely on Redis and redis-py for infrastructure. In production, battle-tested libraries or gateway plugins are reasonable choices.

### Why X-RateLimit-* headers rather than the IETF RateLimit fields?

They're what most clients and SDKs recognize today; the IETF fields are still in draft. The header builder is in one function, so emitting both later is a small change.

### Why both fakeredis and a real Redis in tests?

fakeredis makes the suite fast and runnable anywhere. A real Redis catches behavioural differences (script caching, TIME, TTL precision, concurrency over real sockets). Parametrizing the same tests over both gives speed *and* confidence.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. Why does an API gateway need rate limiting?

To protect shared capacity and downstream services from overload, block brute force and scraping, enforce fairness and plan limits, and control cost. It's the first line of defence against both accidental floods (buggy clients) and malicious ones.

### Q2. Compare fixed window, sliding window and token bucket.

The fixed window counts per window: O(1) memory and simple, but it allows 2x bursts across window boundaries. The sliding window log stores timestamps: exact, but O(limit) memory. The sliding window counter interpolates between two windows: O(1) and nearly exact. The token bucket refills continuously: O(1), allows bursts up to capacity, and then gives a smooth rate.

### Q3. What's the boundary-burst problem?

With a fixed window of 100/minute, a client sends 100 requests at 0:59 and 100 more at 1:00. Both windows are within their limit, yet 200 requests arrived in about 2 seconds. Sliding windows and token buckets prevent it.

### Q4. Why must the limiter be atomic?

Because it reads, decides and writes. Two concurrent requests (on one instance or on two) can both read the same count and both be allowed, exceeding the limit. Atomic execution serializes the decision.

### Q5. Why use Lua scripts in Redis?

Redis executes a script as a single atomic unit, with no other command interleaving, and can branch on values it reads, all in one network round trip. `EVALSHA` avoids resending the script each time.

### Q6. What does HTTP 429 mean, and what should accompany it?

"Too Many Requests" (RFC 6585). It should include `Retry-After` (how long to wait), ideally with rate-limit headers showing the limit, remaining requests and reset time, and a clear error body.

### Q7. Why does every rate-limit key need a TTL?

So Redis memory scales with *active* clients rather than every client ever seen, and so a stale counter can't block someone forever. Our fixed-window script even repairs a counter that has lost its TTL.

### Q8. What is X-Forwarded-For, and why is it dangerous for rate limiting?

A list of client and proxy addresses that each proxy appends to, but the client can pre-fill it with anything. If the limiter trusts the leftmost value, an attacker sends a fresh fake IP every request and is never limited. Trust only the entries your own proxies added, counting from the right.

#### Intermediate

### Q9. Walk through the sliding-window-log script.

Remove timestamps older than `now - window` (`ZREMRANGEBYSCORE`). Count what's left (`ZCARD`). If `count + cost > limit`, deny, and compute `retry_after` from the timestamp of the oldest entry that must expire. Otherwise add `cost` unique members scored `now`, and set the key's TTL to the window. Everything runs atomically.

### Q10. How does the token bucket refill without a background job?

Lazily: the state stores `tokens` and the last timestamp. On each request, `tokens = min(capacity, tokens + (now - ts) * rate)`, then the request's cost is deducted if possible. No timers, O(1) state, and idle keys simply expire.

### Q11. Why does the script use Redis TIME instead of a timestamp from the gateway?

Gateway clocks drift. Mixing timestamps from different machines would make windows and refills inconsistent: tokens minted by a fast clock, early expiry. One authoritative clock (Redis's) avoids that. For tests, the script accepts an injected time.

### Q12. What happened when you returned 2.7 from a Lua script?

Redis returned 2: Lua numbers become integer replies, truncated. So the token bucket stores fractional tokens as strings and returns only integers (whole tokens, milliseconds).

### Q13. How do you limit login attempts, and why two limits?

Per account (a hashed username), against brute force from many IPs; and per IP, against credential stuffing across many accounts. Both are checked before the slow password hash, so blocked attempts are nearly free.

### Q14. Can rate limiting on login be abused?

Yes. An attacker can deliberately exceed one account's login limit so the real user is refused even with the right password (lockout-as-DoS). Mitigations: short windows instead of hard lockouts, CAPTCHA or proof-of-work after failures, MFA, trusted-device exceptions, and alerting.

### Q15. What happens when Redis goes down?

With fail-open (default), requests are allowed without limits, a warning is logged at most every 30 s, and readiness is unaffected. With fail-closed, requests get 503 with `Retry-After`, and readiness fails so the load balancer stops sending traffic. Either way, each request currently waits for the Redis socket timeout, which a circuit breaker will remove (Brick 6).

### Q16. Why shouldn't Redis be part of readiness in fail-open mode?

Because then a Redis outage would mark every gateway instance as unready, the load balancer would drain them all, and a degraded state (no limits) would become a total outage. A soft dependency must not fail readiness.

### Q17. How did you prove the limit holds across instances?

Algorithm tests use two limiter objects with separate Redis connections sharing one budget. Gateway tests use two complete gateway apps sharing one fake Redis server. Manually, two real gateway processes on ports 8000 and 8010 used the same Redis: alternating login attempts were blocked on both after the 5th.

### Q18. How did you test concurrency?

`asyncio.gather` fires 50 hits at once against a limit of 10, for each algorithm, against fakeredis and real Redis; exactly 10 are admitted. A non-atomic GET-then-SET implementation fails this test.

### Q19. What was the NoDecode bug?

Rates are a structured type (a dataclass), so pydantic-settings assumed environment values were JSON and tried to decode `"8/minute"`, so the gateway crashed on startup. Every test had set rates through constructor arguments, so it slipped through until the real process ran with environment variables. The fix: mark the field `NoDecode` so the raw string reaches the parser, plus tests that use real environment variables and `.env` files.

### Q20. Why group IPv6 addresses by /64?

ISPs usually assign each subscriber at least a /64, so one user can rotate through 2 to the power 64 addresses. Limiting per address would be meaningless; limiting per /64 approximates "per subscriber".

#### Advanced and system design

### Q21. How would this scale to millions of clients and very high request rates?

Prefer O(1) algorithms (token bucket or sliding window counter) to bound memory. Shard across a Redis Cluster: one key per script keeps scripts cluster-safe. Pipeline or batch where possible, and add replicas for availability. At extreme scale, combine a small local in-process limiter (approximate, no round trip) with periodic synchronization to Redis, trading exactness for latency, as large CDNs do.

### Q22. How would you make Redis highly available for this?

Redis Sentinel (automatic failover of a primary with replicas) or Redis Cluster, with clients that follow failover. Accept that counters may briefly reset during failover (asynchronous replication can lose the latest increments), which is harmless for rate limiting.

### Q23. How would you implement per-route or per-plan limits?

Add an optional rate (and cost) to `ServiceRoute`, or a plan table keyed by tenant, then include the route or plan in the key: `qk:rl:<algo>:route:<name>:user:<id>`. Expensive endpoints can charge a higher `cost`, which all three scripts already support.

### Q24. What's the difference between rate limiting and load shedding?

Rate limiting enforces per-client fairness ("you've had your share"). Load shedding protects the server as a whole ("I'm overloaded, so I'm dropping some work regardless of who sent it"). You need both: a single well-behaved client can't overload you, but a million of them can. Load shedding and concurrency limits come in Brick 8.

### Q25. How would you avoid the latency penalty of a hung Redis?

A circuit breaker around Redis: after N consecutive failures, skip Redis entirely for a cooldown period (fail open or closed immediately), then probe with a single request (half-open). Combine it with tight timeouts and a small local fallback limiter. That's Brick 6.

### Q26. How do clients behave well against your limits?

They read `X-RateLimit-Remaining` to pace themselves, honour `Retry-After` on 429, and use exponential backoff with jitter so many clients don't retry in lockstep. Servers can encourage this by not counting denied requests and by documenting limits.

### Q27. Why are Redis scripts dangerous if written carelessly?

A script blocks the entire Redis server while it runs. A script that scans large structures (for example, a huge sorted set) stalls every client of that Redis. Keep scripts O(1) or bounded, avoid `KEYS`, and remember that Redis kills long scripts only after a configurable threshold.

### Q28. What's GCRA, and why might you choose it?

The generic cell rate algorithm: a token bucket expressed as a single "theoretical arrival time" per key. It's one number of state, needs no refill arithmetic on stored tokens, and handles bursts naturally. It's used by redis-cell and several libraries. It's an elegant O(1) alternative with identical semantics.

#### Scenario and debugging

### Q29. After deploying a third gateway instance, customers say limits got looser. Why?

The limiter is using per-instance state: a missing or wrong `GATEWAY_REDIS_URL`, or different key prefixes per instance. Each instance counts separately, so the effective limit triples. Check the startup log line "Rate limiting with ... via Redis at ..." on each instance, and look at the keys in Redis.

### Q30. All users behind a corporate proxy are getting 429s. What happened?

They're being limited by IP: either they're anonymous, or `GATEWAY_TRUSTED_PROXY_HOPS` is wrong, so every request appears to come from the proxy's address. Authenticate them (per-user limits), or set the trusted hop count correctly if that proxy is yours.

### Q31. Latency jumped from 15 ms to 500 ms for every request, with no errors. What do you check?

Redis health. A hung or overloaded Redis under fail-open makes every request wait for the socket timeout before proceeding. The gateway log has a "Rate limiter unavailable (TimeoutError)" warning. Fix Redis; lower the timeout; add a circuit breaker.

### Q32. A user is locked out of login even with the correct password. Is that a bug?

Not necessarily. The per-account login limit was reached, possibly by an attacker deliberately failing logins against that account. The response is 429 with `Retry-After`; the block lifts when the window passes. Persistent targeting calls for CAPTCHA, MFA or allow-listing trusted devices.

### Q33. Redis memory keeps growing. What could be wrong?

Keys without TTLs (a script path that forgets `PEXPIRE`), very high limits with the sliding log (O(limit) per key), or unbounded key cardinality (for example keys built from unnormalized, client-chosen values). Our tests assert that every algorithm sets a TTL; usernames are hashed and IPv6 is grouped.

### Q34. A client claims they were throttled after only 50 of their 100 allowed requests. How do you investigate?

Check which scope they hit (the 429 log line names it: user, API key, login-ip, ...). Perhaps they share a budget, for example the gateway's own endpoints count against the same per-user budget. Check the algorithm: a sliding log counts the *last* window, not since a clock-aligned reset. And check whether several API keys or users share an IP on anonymous routes.

#### Project and behavioural

### Q35. What was the most surprising thing you measured?

That fail-open is not free. The design said "if Redis fails, allow the request", but a hung Redis doesn't fail fast: each request waited the full 0.5 s timeout. Measuring it turned an abstract property into a concrete requirement for the circuit breaker in Brick 6.

### Q36. What would you improve next?

A circuit breaker around Redis, per-route and per-plan limits with weighted costs, the IETF RateLimit headers, a local plus global hybrid limiter for latency, metrics on allowed and denied counts per scope (Brick 17), and CAPTCHA or MFA escalation for repeated login failures.

### Q37. What are the known limitations?

Fail-open requests still pay the Redis timeout. Login limits can be used to lock a victim out temporarily. The sliding log's memory is O(limit). No per-route limits yet. DELETE endpoints that return their own response don't carry rate-limit headers. Users and keys are still in memory per instance (Brick 7).

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Why distributed | Per-instance counters allow N x limit; Redis gives one shared budget |
| Atomicity | Read-decide-write in one Lua script; EVALSHA; Redis runs scripts serially |
| MULTI/EXEC | Atomic but can't branch on values it reads; WATCH retries under contention |
| Fixed window | INCR + PEXPIRE in one script; O(1); 2x boundary burst |
| INCR/EXPIRE bug | Crash between the two leaves an immortal key; Lua avoids it, and we self-heal |
| Sliding log | ZSET of timestamps; exact; O(limit) memory; unique members |
| Sliding counter | prev x (1 - elapsed/window) + current; O(1), approximate |
| Token bucket | Lazy refill min(cap, tokens + elapsed x rate); bursts; O(1) |
| Clock | Redis TIME: one clock for all instances; tests inject time |
| Lua numbers | Truncated to integers in replies; store floats as strings |
| Keys | qk:rl:algo:scope:id; TTL always; hashed usernames; one key per script (cluster-safe) |
| Tiers | API key > user > IP (anonymous); login per IP + per account; register per IP |
| Client IP | Trust X-Forwarded-For only N hops from the right; IPv6 per /64 |
| Placement | After authentication, before authorization; /health never limited |
| HTTP | 429 + Retry-After; X-RateLimit-Limit/Remaining/Reset |
| Denied requests | Not counted, so Retry-After stays honest |
| Fail-open | Default; Redis is a soft dependency, kept out of readiness |
| Fail-closed | 503; Redis becomes a readiness check |
| Measured cost | Hung Redis: ~530 ms per request vs ~13 ms; a circuit breaker fixes it |
| Timeouts | A timed-out command may still execute: the outcome is unknown |
| Config bug | pydantic-settings JSON-decoded "600/minute"; fixed with NoDecode |
| Testing | fakeredis+Lua and real Redis, same tests; injected clock; 50 concurrent hits admit 10 |
