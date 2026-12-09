# Brick 6: Circuit Breakers and Fault Tolerance
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I made my API gateway fault tolerant. Each service gets a circuit breaker: after repeated failures, or a high failure rate over a sliding window, the gateway stops calling it and answers in milliseconds, then probes it again with exponential backoff. Failed requests are retried on another instance, but only when that can't duplicate a side effect: connection failures for any method, timeouts and 5xx only for idempotent ones. Retries use jittered backoff, a retry budget, and an overall deadline. When a service can't answer, the gateway serves a stale cached copy or a configured fallback. A second breaker guards Redis itself. Measured on real processes: killing an instance under load went from 1 failed request in 30 to zero; a failing service went from 1 s errors to 8 ms fast-fails; and a hung Redis went from 530 ms on every request to 10 ms."

### The 2-minute version: talk in this order

1. **The problem:** in a distributed system, one slow or failing dependency drags everything down through waiting connections, piling latency and retry storms (cascading failure).
2. **Timeouts and deadlines** bound every wait.
3. **Retries** absorb transient failures, but only when safe (idempotency), and with backoff, jitter and budgets so they can't amplify an outage.
4. **Circuit breakers** fail fast when a dependency is clearly down, give it room to recover, and probe carefully.
5. **Fallbacks** degrade gracefully: stale data or a sensible default instead of an error.
6. **The gateway's own dependency** (Redis) gets a breaker too.
7. **Numbers:** the three real-process measurements above.

> **Interview tip:** The answer that separates senior candidates: "Retries and circuit breakers pull in opposite directions; retries add load exactly when a service is struggling. That's why you need idempotency rules, jitter, a retry budget, and a breaker that cuts retries off entirely when the service is down."

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `resilience/circuit_breaker.py` | State machine, consecutive and rate-based tripping, recovery backoff, half-open probes, permits with generations |
| `resilience/retry.py` | Safety rules, full-jitter backoff, retry budget |
| `resilience/registry.py` | One breaker and one retry budget per route, plus the Redis breaker |
| `resilience/redis_guard.py` | Breaker around rate-limit, cache and abuse Redis calls |
| `routing/pipeline.py` | The attempt loop, deadline, fallbacks |
| `routing/proxy.py` | Finer-grained outcomes; `discard()` for retried 5xx |

| Measured on real processes | Before | After |
|---|---|---|
| One of three instances killed during 30 requests | 29 x 200, 1 x 502 (Brick 5) | **30 x 200** |
| Service taking 1 s and then returning 500 | every request waits 1 s | 3 slow failures, then **8-31 ms** 503s; probe after 5 s closes the breaker |
| Redis hung | ~530 ms on every request (Brick 4) | first request ~1.5 s, then **~10 ms** |

---

## 3. Core Concepts

### 3.1 How failures spread

- **Partial failure:** in a distributed system some parts fail while others work. The question is never "is it up?" but "how does the rest behave when part of it isn't?".
- **Cascading failure:** service A waits on a slow B. A's connections and coroutines fill up, A gets slow, and A's callers start waiting too. One slow dependency can take down everything upstream of it.
- **Retry storms:** when B struggles, every caller retries, multiplying B's load at the worst moment. With retries at several layers it multiplies: 3 layers x 3 attempts = 27 requests per user action.
- **Fail fast:** an immediate error is often better than a slow one. It frees resources, gives callers a clear signal, and gives the failing service room to recover.

### 3.2 Timeouts and deadlines

- Every remote call needs a timeout (Brick 2); otherwise one hung dependency holds resources forever.
- **Per-attempt timeout vs overall deadline:** with 3 attempts of 10 s each, a client could wait 30 s plus backoff. `total_timeout_seconds` bounds the whole exchange. Each attempt's timeout is capped by the time left, and no retry starts past the deadline.
- **Deadline propagation** (gRPC carries the remaining time downstream): the callee then knows not to keep working on a request its caller has already abandoned. A natural next step here.
- **Testing:** a scripted upstream advances a fake clock by 3 s per attempt; with a 5 s deadline exactly 2 attempts happen.

### 3.3 The circuit breaker pattern

Popularised by Michael Nygard's *Release It!*, and implemented by Netflix Hystrix (now in maintenance) and Resilience4j.

| State | Behaviour | Leaves when |
|---|---|---|
| Closed | Calls flow; outcomes are counted | Failures exceed a threshold: to Open |
| Open | Calls fail immediately, without touching the service | The recovery timeout passes: to Half-Open |
| Half-Open | A few probe calls are allowed; everything else still fails fast | Probes succeed: Closed. A probe fails: Open again, for longer |

**Two tripping conditions, because they catch different failures:**

- **Consecutive failures** (default 5) catch a hard outage immediately.
- **Failure rate over a sliding window** (default 50% of the last 20 calls, once 10 calls have been seen) catches a service failing intermittently, whose streak keeps resetting. A test reproduces exactly this: alternating failures never form a streak, but trip the rate.
- **Minimum calls** stop one failure out of two calls (50%) from tripping the breaker on low traffic.
- **Evaluate after every call, success included.** A bug the tests caught: my first version only checked after failures, but the window can reach `minimum_calls` on a *success* while already over the rate.

**Recovery details:**

- **Exponential recovery backoff:** each failed probe doubles the open period (10 s, 20 s, 40 s, up to a maximum), so a long outage is probed less and less often. It resets when the breaker closes.
- **Bounded probes:** `half_open_max_calls` (default 1). Without the limit, the moment the timeout expired, every waiting request would rush the barely recovered service.
- **Generations:** each state change increments a counter. An outcome from a call admitted under an earlier state is ignored. Otherwise a slow request that started while Closed could succeed late and wrongly close an Open breaker. A test covers exactly that.
- **Permits** (report exactly once: success, failure, or ignore) make the bookkeeping explicit, like leases in Brick 5.

### 3.4 Granularity and where state lives

- **Per service (route)**, not per instance: instance failures are already handled by health checks and ejection. A route breaker catches what instance health can't, such as every instance failing because of a shared database.
- **Per endpoint** breakers are finer still (one slow report endpoint shouldn't block the whole service), at the cost of more state and more configuration.
- **Local state:** each gateway process keeps its own breakers, as Hystrix and Resilience4j do. A distributed breaker (shared in Redis) reacts with the whole fleet's evidence, but needs a round trip per call and depends on Redis, the very thing that might be failing.

### 3.5 Failure classification

| Counts against the service | Doesn't count |
|---|---|
| Connection refused or reset; connect, read and write timeouts | 4xx: the client's fault (bad input, auth, not found) |
| Broken or malformed responses | The client disconnecting mid-stream |
| Configured 5xx (default 500, 502, 503, 504) | The gateway's own connection-pool exhaustion |

Getting this wrong makes the breaker useless: counting 404s would let a scanner probing random URLs open the breaker for everyone.

Not implemented: **slow-call detection** (Resilience4j can trip on the share of calls slower than a threshold, catching a service that is slow rather than failing).

### 3.6 Retries: when it's safe

| Failure | Did the service possibly run it? | Retry |
|---|---|---|
| Connect error, connect timeout | No: no connection existed | Any method, even POST |
| Read timeout, broken response | Maybe, and you can't tell | Idempotent methods only |
| 502/503/504 | Maybe | Idempotent methods only |
| 500 | Probably a bug, not transient | Never (configurable) |
| Gateway pool exhausted | No, but retrying won't help | Never |

- **Idempotent** (RFC 9110 section 9.2.2): doing it twice has the same effect as once: GET, HEAD, OPTIONS, TRACE, PUT, DELETE. POST and PATCH are not.
- **Never-sent vs maybe-processed** is the key insight. A read timeout on `POST /payments` may mean the payment went through, so a retry could charge twice.
- **Idempotency keys** (Stripe-style `Idempotency-Key` header): the service remembers keys it has processed and returns the stored result for a repeat. That makes POST safe to retry. It's the subject of Brick 15.
- **Retry on a different instance:** the failed one may be the problem. `acquire(exclude=...)` prefers untried instances, and falls back to the same one only if there's no other.
- **Discard before retrying:** a 503 that will be retried is closed without sending anything to the client. Retries are only possible before response headers have gone out, which is why mid-stream failures can't be retried.
- Retrying needs a **re-sendable body**; Brick 2's decision to buffer request bodies pays off here.

### 3.7 Backoff, jitter and budgets

- **Exponential backoff:** wait `initial x 2^(n-1)`, capped, giving the service progressively more time.
- **Full jitter:** wait a *random* time between 0 and that value. Without jitter, every client that failed at the same moment retries at the same moment, in synchronised waves (the AWS Architecture Blog's "Exponential Backoff and Jitter" analysis shows full jitter does best).
- **Retry budget:** per route, retries may be at most 20% of recent requests, plus a small floor for low traffic. A failing service then sees at most about 1.2x its normal load, instead of `attempts` times. This is Envoy's retry budget and gRPC's retry throttling; Google's SRE book recommends per-client budgets of the same kind.
- **Breaker plus retries:** once the breaker opens, retries stop entirely: the next attempt fails fast at `acquire()`.

### 3.8 Fallbacks and graceful degradation

Used when the service can't answer: breaker open, no healthy instance, or every attempt failed. In order of preference:

1. **Stale cache** (`cache_stale_if_error_seconds`, RFC 5861 stale-if-error): yesterday's product list beats an error page. Entries are kept that much past their TTL and served *only* as a fallback, marked `X-Cache: STALE` and `X-Fallback: stale-cache`. Freshness is now judged from the entry's age rather than Redis expiry, which is what makes a "kept but stale" copy possible.
2. **Static fallback:** a configured default (for example `{"recommendations": []}`), marked `X-Fallback: static`.
3. **An honest error:** the last 502/504, or 503 with `Retry-After`.

Rules:

- **Never mask a real answer:** a 503 the service actually returned is passed through (or served stale), never replaced by a static "200 OK" that hides an outage from callers.
- **Fallbacks must not depend on the failing thing:** the stale copy is in Redis, which is protected by its own breaker. The static fallback needs nothing at all.
- **Mark degraded responses** so clients and dashboards can tell.

### 3.9 Bulkheads

Ships are divided into watertight compartments so one breach doesn't sink the vessel. In software: isolate resources per dependency, so one slow service can't consume everything. Brick 5's per-service concurrency cap is a bulkhead for in-flight requests. Separate connection pools per service would be a stronger one (the shared httpx pool is still common to all routes). Brick 8 adds semaphore-based limits.

### 3.10 Protecting the gateway from its own dependency

Brick 4 measured that a hung Redis made *every* request wait the 0.5 s socket timeout, even though the components "fail open". Failing open avoids errors, but not waiting.

- `RedisGuard` wraps every hot-path Redis call. After 3 consecutive connection errors or timeouts, Redis is skipped entirely: calls raise `RedisCircuitOpen` immediately, which subclasses `RedisError`, so the existing fail-open handling works unchanged.
- **Classification again:** a `ResponseError` (say, a Lua script bug) doesn't count. It says nothing about availability, and counting it would turn a code bug into a Redis outage.
- **A test that was right to fail:** making only the rate limiter's Redis call fail didn't open the breaker, because the abuse detector's Redis calls kept succeeding and resetting the streak. Redis really *was* up. The realistic test disconnects Redis for every caller.
- Measured: first request about 1.5 s (three timed-out calls trip the breaker), then about 10 ms per request. After recovery, a probe closes the breaker and limits apply again.

### 3.11 Concurrency without locks

The breaker's check-and-update (is it open? is a probe slot free? record the outcome, maybe transition) runs without any `await`, so on the single-threaded event loop it's atomic. No `asyncio.Lock` is needed, and adding one would only add overhead. If the breaker were shared between threads (or processes), every method would need a lock (or shared atomic state).

### 3.12 Testing fault tolerance

- **Fake clock:** every breaker transition and every deadline is tested without sleeping.
- **Scripted upstreams:** per-host behaviour (refuse, time out, 503, recover) with call recording, so tests assert *how many* upstream calls happened, not just the final status.
- **A safety table:** parametrized tests over method x outcome, so the retry rules are documented by the test suite itself.
- **Updated expectations as progress:** three earlier tests expected 502s that retries now turn into 200s, which is exactly the goal. Each was rewritten to keep checking its real subject (leases released, dead instance ejected), plus a variant with retries disabled.
- **Real processes:** a deliberately flaky HTTP server whose behaviour switches via a file, a paused Redis container, and a killed instance, all measured.

---

## 4. Architecture Decisions: Why A, Not B?

### Why per-service breakers instead of per-instance?

Per-instance failures are already handled by health checks and passive ejection. Duplicating that adds little, while a service-level breaker catches correlated failures (every instance sharing one broken database) that instance health can't see.

### Why both a consecutive-failure threshold and a failure rate?

Each catches what the other misses: the streak reacts instantly to a hard outage; the rate catches intermittent failures that never form a streak. Minimum calls keep the rate from overreacting to small samples.

### Why exponential backoff for the recovery timeout?

A service that is still down after the first probe is probably in a longer outage. Probing it less and less often reduces wasted work and noise; resetting on close keeps recovery fast for short blips.

### Why only one half-open probe at a time by default?

A barely recovered service is fragile. Letting every queued request through the moment the timeout expires can knock it straight back over; one probe at a time is cautious and cheap.

### Why generations instead of simply recording late outcomes?

A late success from a call admitted under an earlier state would carry no information about the service's health now, but could still close an open breaker. Tagging permits with a generation makes stale outcomes harmless.

### Why retry POST at all?

Because a connection failure provably means the request never left the gateway, so retrying can't duplicate anything. Refusing to retry those would leave easy reliability on the table; refusing to retry *anything else* for POST keeps it safe.

### Why not retry 500 by default?

A 500 usually signals a bug or a deterministic failure in the service; retrying just doubles the load and the logs. 502/503/504 typically mean transient unavailability, where a retry, often on another instance, helps.

### Why full jitter instead of fixed or plain exponential delays?

Fixed delays and plain exponential delays keep failed clients synchronised: they all retry at the same instants, in spikes. Full jitter spreads them out, giving the smoothest load on the recovering service.

### Why a retry budget in addition to an attempt limit?

An attempt limit caps one request; a budget caps the *aggregate* extra load. During a broad outage, every request failing and retrying would double traffic; the budget keeps the increase to about 20%.

### Why an overall deadline?

Users care about total latency, not per-attempt timeouts. Without a deadline, attempts x timeout plus backoff can exceed any reasonable wait; with one, the gateway gives up while there's still time to answer.

### Why stale-if-error before a static fallback?

Real (if slightly old) data is usually more useful than a default. A static fallback is the last resort, before an honest error.

### Why not use a static fallback for 5xx responses the service returned?

That would hide a real answer behind a fake success. Callers and monitoring need to know the service is failing; stale data is clearly marked, while a static 200 would look like a normal response.

### Why put a breaker around Redis rather than just lowering its timeout?

A lower timeout still makes every request pay it, and too low a value causes false failures under normal load spikes. A breaker pays the timeout a few times, then not at all until a probe says Redis is back.

### Why implement breakers ourselves instead of using a library such as pybreaker or aiobreaker?

Implementing the core reliability logic is the point of the project, and the state machine is small enough to test exhaustively. In production, a well-tested library is a perfectly reasonable choice.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What problem does a circuit breaker solve?

It stops callers from repeatedly calling a dependency that is failing: no wasted waiting, no resources tied up, no extra load on a service trying to recover. Failures turn into immediate, cheap errors or fallbacks, and the breaker probes periodically to detect recovery.

### Q2. Describe the three states.

Closed: calls flow and outcomes are counted. Open: calls fail immediately for a recovery period. Half-open: a few probe calls test the service; success closes the breaker, failure reopens it (for longer).

### Q3. What counts as a failure?

Signals about the dependency's health: connection errors, timeouts, broken responses and server errors (5xx). Not client errors (4xx), client disconnects, or the caller's own resource limits.

### Q4. When is it safe to retry a request?

When repeating it can't cause an unintended side effect: if it provably never reached the service (connect failure), or the method is idempotent (GET, PUT, DELETE...). Non-idempotent requests that may have been processed need an idempotency key first.

### Q5. What are exponential backoff and jitter, and why are both needed?

Backoff grows the wait between retries so a struggling service gets more time. Jitter randomises the wait so clients that failed together don't retry together. Without jitter, backoff alone still produces synchronised waves.

### Q6. What is a fallback, and what makes a good one?

The response given when the real one isn't available: stale cached data, a sensible default, or an honest error. A good fallback doesn't depend on the failing system, is clearly marked as degraded, and never hides a real error behind a fake success.

### Q7. Timeout vs deadline?

A timeout bounds one operation (one attempt, one read). A deadline bounds the whole task, across retries and backoff. Deadlines express what the user actually experiences.

### Q8. What is a cascading failure?

A failure that spreads: a slow dependency ties up its callers' resources, making them slow, which ties up *their* callers, and so on up the chain. Timeouts, breakers, bulkheads and load shedding each cut a different link of that chain.

#### Intermediate

### Q9. Why trip on both consecutive failures and failure rate?

Consecutive failures react instantly to a hard outage but miss intermittent ones (one success resets the streak). A rate over a window catches "fails half the time". Minimum calls prevent tiny samples from tripping it.

### Q10. What happens in half-open if many requests arrive at once?

Only `half_open_max_calls` probes are admitted; the rest are rejected immediately as if open. This protects the barely recovered service from a thundering herd.

### Q11. How do you stop a late success from wrongly closing an open breaker?

Each permit records the breaker's generation when it was issued. Every state transition increments the generation; outcomes with an old generation are ignored (only their probe slot is freed).

### Q12. Walk through a GET that hits a dead instance.

The breaker admits it, the pool picks node0, and the connection is refused. The proxy reports `connect_error`: the lease is released with a passive health failure, and the breaker records a failure. The failure is never-sent, so it's retryable; the budget and deadline allow it, so the gateway waits a jittered backoff and retries. The pool excludes node0 and picks node1, which answers 200 and is returned to the client. The client never knew.

### Q13. Why aren't 4xx responses counted as breaker failures?

They reflect the client's request (bad input, missing auth, unknown resource), not the service's health. Counting them would let one misbehaving client, or a scanner, open the breaker for everyone.

### Q14. How does the retry budget work?

Per route, over a rolling 10 s window, it counts requests and retries; a retry is allowed only while retries stay under `max(floor, ratio x requests)`. With ratio 0.2, a fully failing service receives at most about 1.2x its normal traffic.

### Q15. How does stale-if-error work in your cache?

Entries are stored with a Redis TTL of `ttl + stale_window`, while freshness is judged from the entry's own `stored_at`. Fresh entries are served normally; past the TTL they're kept aside and served only if the service fails, marked `X-Cache: STALE`.

### Q16. Why does the gateway need a breaker around Redis?

Fail-open logic avoids errors but not waiting: with Redis hung, every request paid the socket timeout (530 ms, measured). The breaker skips Redis after 3 consecutive failures, so requests take about 10 ms, and it probes to detect recovery.

### Q17. Why don't you need locks in the breaker?

All its methods are synchronous with no `await`, and the gateway runs on one asyncio event loop, so each check-and-update completes without interleaving. Multithreaded use would require locks.

### Q18. What bugs did your tests catch in this brick?

The breaker only evaluated trip conditions after failures, but the window can reach `minimum_calls` on a success while already over the threshold (fixed: evaluate after every call). And a Redis breaker test was unrealistic: only one caller's calls failed while others succeeded, so the breaker correctly stayed closed. The realistic test disconnects Redis entirely.

#### Advanced and system design

### Q19. How do retries at multiple layers interact?

They multiply: 3 attempts at the client x 3 at the gateway x 3 in a service = 27 calls to the database for one action. Rules: retry at one layer (usually closest to the failure), use budgets everywhere, propagate deadlines, and have services return "don't retry" signals (for example a 429 with `Retry-After`).

### Q20. How would you make retries safe for POST?

Idempotency keys: the client sends a unique `Idempotency-Key`; the service records it with the result atomically, and a repeated key returns the stored result instead of executing again. Then the gateway can safely retry POSTs that timed out. Brick 15 builds this for the job queue.

### Q21. What is request hedging, and when would you use it?

Send a duplicate request to another instance if the first hasn't answered within, say, the p95 latency, and use whichever answers first ("The Tail at Scale", Dean and Barroso). It cuts tail latency for idempotent reads, at the cost of extra load; it needs budgets just like retries.

### Q22. Local vs distributed circuit breaker state?

Local: no coordination or extra dependency, reacts to what this instance sees; each gateway may open at slightly different times. Distributed (state in Redis): faster fleet-wide reaction, but a network round trip per call and a dependency on the shared store, which might be the thing failing. Most systems use local breakers.

### Q23. How would you detect a service that is slow but not failing?

Count slow calls (above a latency threshold) like failures, and trip on the slow-call rate (Resilience4j does this). Or use latency-aware load balancing (EWMA) and adaptive concurrency limits (Brick 8), so slow instances get less traffic before they time out.

### Q24. What's the difference between a circuit breaker and a bulkhead?

A breaker stops calls to a dependency based on its observed failures. A bulkhead limits the resources any single dependency can consume (connections, concurrency, threads), so one slow dependency can't starve the others, whether or not it's failing. You want both.

### Q25. How would you tune breaker thresholds in production?

From data: per-route baseline error rates and traffic levels (Brick 17 metrics). Set `minimum_calls` high enough for statistical meaning at the route's traffic, the rate threshold well above the normal error rate, and recovery timeouts around how long typical incidents last. Alert on breaker state changes, and review them after incidents.

#### Scenario and debugging

### Q26. A circuit keeps opening although the service looks healthy. What do you check?

Which failures are counted: maybe a 5xx code that is actually normal for this route, or timeouts from too-tight `timeout_seconds` on slow endpoints. Check `GET /admin/circuits` (failure rate, streak) and the gateway logs for the outcomes. Adjust `failure_status_codes`, timeouts, or thresholds for the route.

### Q27. A POST was executed twice by the service. Could the gateway have caused it?

Only if the request was retried after possibly being processed, which the policy forbids for POST (only connect failures, which never reached the service, are retried). More likely the client retried after a timeout, or an upstream layer retried. The real fix is idempotency keys on the service.

### Q28. During an outage, users see `X-Fallback: static` responses with empty lists. Is that right?

Yes, if the route has a configured fallback: the service was unavailable (breaker open, no healthy instance, or every attempt failed) and no stale cache entry existed. The header tells dashboards and clients the data is degraded. Check `/admin/circuits` to see why.

### Q29. After Redis recovered, rate limits stayed off for a few seconds. Bug?

No: the Redis breaker keeps skipping Redis until its recovery period (5 s by default) passes, then a probe closes it. That's the price of not hammering a recovering dependency. Shorten `GATEWAY_REDIS_CIRCUIT_RECOVERY_SECONDS` if needed.

### Q30. Latency doubled during a partial outage, without errors. Why?

Retries: requests that hit failing instances were retried successfully, adding backoff and a second round trip. That's the trade-off of retries; health checks eject the bad instance within seconds, after which latency returns to normal. Look for "Retrying ..." log lines and at the instances endpoint.

#### Project and behavioural

### Q31. Which measurement best shows the value of this brick?

The Redis hang: 530 ms on every request before, about 10 ms after the breaker opened. It's a clean before-and-after on the same experiment, and it closes a problem measured three bricks earlier.

### Q32. What did you deliberately leave out?

Idempotency keys for POST retries (Brick 15), slow-call detection, request hedging, distributed breaker state, deadline propagation to services, per-endpoint breakers, and separate connection pools per service as a stronger bulkhead.

### Q33. What are the known limitations?

Breaker state is per gateway process and in memory. Breakers judge success when response headers arrive, so a failure mid-stream doesn't count. Retries can only happen before headers are sent. Static fallbacks are per route, not per endpoint. Retry budgets reset with the gateway process.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Cascading failure | Slow dependency ties up callers' resources, which slows their callers, and so on |
| Fail fast | Cheap immediate errors free resources and let the dependency recover |
| Breaker states | Closed (count), Open (fail fast), Half-Open (limited probes) |
| Tripping | N consecutive failures OR failure rate over a window (after minimum calls) |
| Evaluate when | After every call, successes included |
| Recovery | Timeout doubles on each failed probe, up to a max; resets when closed |
| Half-open | Bounded probes; success_threshold successes close it; one failure reopens it |
| Generations | Outcomes from calls admitted under an older state are ignored |
| Failures | Connect errors, timeouts, broken responses, chosen 5xx; never 4xx or client aborts |
| Granularity | Per service (instances already have health checks) |
| Safe retry | Never sent: any method; maybe processed: idempotent only |
| Idempotent | GET, HEAD, OPTIONS, TRACE, PUT, DELETE (RFC 9110 9.2.2) |
| 500 | Not retried by default (bug, not transient) |
| Backoff | Exponential, capped, full jitter |
| Retry budget | Retries at most 20% of requests (+ floor), so ~1.2x load, not attempts x load |
| Deadline | total_timeout bounds attempts + backoff; attempt timeout = min(timeout, time left) |
| Different instance | Retries exclude instances already tried |
| Fallback order | Stale cache, then static, then honest error with Retry-After |
| Stale-if-error | Keep entries past their TTL; serve only as fallback; X-Cache: STALE |
| Don't mask | A service's real 5xx is never replaced by a static 200 |
| Redis guard | 3 consecutive availability errors: skip Redis; ResponseError doesn't count |
| Measured | Kill test 30/30; 1 s errors become 8 ms fast-fails; hung Redis 530 ms becomes 10 ms |
| Locks | None needed: no await inside check-and-update on one event loop |
