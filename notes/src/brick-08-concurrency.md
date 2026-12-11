# Brick 8: Asynchronous Programming and Concurrency
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"My API gateway runs on asyncio, so one thread serves thousands of concurrent requests, but only if nothing blocks the event loop and nothing grows without bound. In this brick I made both properties explicit. Admission control caps in-flight requests with a bounded FIFO queue and sheds the rest with fast 503s. Every request gets an overall deadline. Upstream calls are cancelled when the client disconnects. Identical cache misses are coalesced into one upstream call. An event-loop lag monitor detects blocking code. Then I benchmarked with a load generator I validated first, and profiled. That found real problems: a failed import inside httpcore costing about 40% of CPU, a keep-alive pool smaller than the concurrency, and one HTTP client that degraded badly at high concurrency."

### The 2-minute version: talk in this order

1. **Model:** one event loop per process. Concurrency comes from awaiting I/O, not threads. The two failure modes are blocking the loop and unbounded queues.
2. **Admission control:** a limiter in front of the proxy pipeline; a bounded queue with a wait timeout; 503 + Retry-After beyond it. Why shedding beats queueing.
3. **Time:** a hard deadline per request across retries and fallback, using `asyncio.timeout`; it cancels the upstream call.
4. **Cancellation:** race the upstream call against the client's disconnect message; clean up every resource in `finally`.
5. **Coalescing:** single-flight for cacheable misses (thundering herd).
6. **Shared state:** what is atomic on one loop, and where an `await` breaks atomicity (the registry reload race).
7. **Evidence:** loop-lag monitor, benchmark with a validated load generator, cProfile. What each one found.

> **Interview tip:** The strongest part of this brick is not the limiter; it's the measurement story. "My first benchmark was wrong because the load generator was the bottleneck; I proved that by measuring the upstream directly against the theoretical maximum" is a senior-sounding sentence. Say what you measured, how you know the measurement is valid, and what you changed because of it.

## 2. What Was Built

| Component | Module | Role |
|---|---|---|
| `ConcurrencyLimiter` | `gateway/concurrency/limiter.py` | Admission control with bounded FIFO queue, wait timeout, shedding |
| `race_disconnect` | `gateway/concurrency/cancellation.py` | Cancels the upstream call when the client disconnects (499) |
| `SingleFlight` | `gateway/concurrency/singleflight.py` | One upstream fetch for concurrent identical cache misses |
| `LoopLagMonitor` | `gateway/concurrency/loop_monitor.py` | Event-loop lag percentiles; warns about blocking code |
| Deadline | `gateway/routing/pipeline.py` | `asyncio.timeout` across attempts, backoff and fallback; 504 |
| `UpstreamClients` | `gateway/routing/proxy.py` | Several httpx clients used round-robin |
| Background logging | `core/logging.py` | `QueueHandler` + `QueueListener`, bounded, dropping |
| Graceful shutdown | `core/server.py` | Uvicorn drain period for in-flight requests |
| `/admin/runtime` | `gateway/traffic_admin.py` | Live view of all of the above |
| Benchmark | `scripts/benchmark.py` | Raw-socket keep-alive load generator, scenario table |

| Setting | Default | Meaning |
|---|---|---|
| `GATEWAY_MAX_IN_FLIGHT_REQUESTS` | 1000 | Concurrent proxied requests per process |
| `GATEWAY_ADMISSION_QUEUE_SIZE` | 500 | Requests allowed to wait (0 = shed immediately) |
| `GATEWAY_ADMISSION_QUEUE_TIMEOUT_MS` | 1000 | Longest wait before 503 |
| `GATEWAY_REQUEST_TIMEOUT_SECONDS` | 30 | Default overall deadline |
| `GATEWAY_REQUEST_COALESCING_ENABLED` | true | Single-flight for cacheable misses |
| `GATEWAY_UPSTREAM_CLIENT_SHARDS` | 8 | Independent HTTP clients |
| `GATEWAY_UPSTREAM_MAX_KEEPALIVE_CONNECTIONS` | 100 (was 20) | Idle connections kept for reuse |
| `GATEWAY_LOOP_LAG_WARNING_MS` | 100 | Lag counted as a blocked-loop event |
| `*_GRACEFUL_SHUTDOWN_SECONDS` | 30 | Drain period on shutdown |

## 3. Core Concepts

### 3.1 The event loop model

- asyncio runs **one thread**. A coroutine runs until it hits an `await` that can't complete immediately; then the loop runs something else.
- Concurrency (many things in progress) is not parallelism (many things executing at once). An async gateway is concurrent: while request A waits for its upstream, request B is parsed.
- This fits I/O-bound work: a gateway mostly waits on sockets. It does not fit CPU-bound work: CPU work never yields.
- **Cooperative scheduling** means a coroutine that doesn't yield starves everyone. One `time.sleep(0.05)` in a handler serialises the whole process. The benchmark shows this: a blocking upstream at concurrency 10 served about 19 requests/s, about what one request at a time allows (1 / 0.05 s = 20).
- Scale across cores with **more processes** (Uvicorn workers or more instances), not threads.

### 3.2 What blocks the loop

| Blocking | Async alternative |
|---|---|
| `time.sleep` | `await asyncio.sleep` |
| `requests.get` | `httpx.AsyncClient` |
| psycopg2 / sync SQLAlchemy | asyncpg / async SQLAlchemy |
| File I/O, CPU work, hashing | `asyncio.to_thread` / `run_in_executor` / a process pool |
| Logging to a slow stream | `QueueHandler` + background `QueueListener` |
| Building an SSL context (parses the CA bundle) | Build it once, at startup, before the loop |
| A failing `import` inside a function | Import at module level; install the dependency |

The last three were all found in this project, by measurement, not by reading code.

### 3.3 Admission control and load shedding

A server that accepts everything degrades for everyone: queues grow, latency grows past every client's timeout, and the server spends its time on requests whose callers already gave up (**goodput** collapses even though throughput looks fine).

The limiter:

1. Fast path: if fewer than `limit` requests are in flight and nobody is waiting, take a slot.
2. Otherwise, if the queue is full, reject at once (503 + `Retry-After: 1`).
3. Otherwise wait on a future, FIFO, for at most the wait timeout.
4. On release, hand the slot directly to the oldest waiter (the in-use count doesn't change). Direct handoff keeps FIFO order: a newcomer can't jump the queue between release and wake-up.

The subtle race: a waiter is handed a slot (its future resolved) and is cancelled or times out at the same moment. If the code just raises, the slot is gone forever and capacity leaks by one each time. The fix: when a cancelled or timed-out waiter's future was already resolved, it releases the slot on, to the next waiter. There's a test for exactly this.

The slot is held **until the response finishes streaming**, not just until headers arrive, because the upstream connection and memory are in use until then.

### 3.4 Why not just `asyncio.Semaphore`?

A semaphore gives a limit, but no bounded queue (waiters pile up without limit), no wait timeout built in, no rejection and no counters. Wrapping `acquire()` in `wait_for` and checking `locked()` gets close, but the handoff-vs-cancel race and FIFO-under-handoff guarantees are then the caller's problem. Thirty lines of custom code, fully tested, made the behaviour explicit. A per-route `asyncio.Semaphore`-style cap (from Brick 5) still exists for each service; this limiter protects the gateway process as a whole.

### 3.5 Deadlines and timeouts

- **Per-attempt timeouts** (Brick 2/6) bound one upstream call. They don't bound the request: 3 attempts x 10 s + backoff + fallback can be 40 s.
- **A deadline** is an absolute point in time for the whole request: `deadline = now + budget`. Each attempt gets `remaining = deadline - now`, and is wrapped in `async with asyncio.timeout(remaining)`.
- `asyncio.timeout` (3.11) **cancels** the inner work: the upstream request is aborted and the connection released, not left running in the background.
- Budget: the route's `total_timeout_seconds`, or `max(GATEWAY_REQUEST_TIMEOUT_SECONDS, route.timeout_seconds)`, so the global default never cuts a route's own attempt short.
- Expiry gives 504 and counts as a failure for the circuit breaker.
- **Deadline propagation** (sending the remaining budget downstream in a header, as gRPC does) is a natural next step; it isn't done yet.

### 3.6 Cancellation

- In asyncio, cancellation is an exception (`CancelledError`) raised at the task's current `await`. Code must let it propagate and clean up in `finally` / `async with`.
- **Client disconnects:** ASGI delivers `http.disconnect` on the `receive` channel. Starlette doesn't cancel a handler for you while it awaits the upstream. So the pipeline runs the upstream call and a watcher of `receive` as two tasks, with `asyncio.wait(FIRST_COMPLETED)`. If the watcher wins, the upstream call is cancelled and `ClientDisconnected` is raised; the request is recorded as **499** (nginx's "client closed request") and nothing is sent.
- **Read the body first:** the watcher consumes `receive`, so the request body must be read before the race starts, or the watcher would eat body chunks.
- Every resource is released on every path: load-balancer lease, admission slot, single-flight entry, upstream connection. The test drives a raw ASGI call and checks all four.
- `finally` cancels **and awaits** both tasks: an un-awaited cancelled task logs "Task exception was never retrieved" and may still be running.

### 3.7 Request coalescing (single-flight)

- The **thundering herd**: a popular cache entry expires and 500 concurrent requests all miss and all hit the upstream.
- Single-flight: the first miss for a key becomes the **leader** and fetches; others (**followers**) wait on an `asyncio.Event`, then look in the cache again. A hit is served; otherwise (the response wasn't cacheable, or the wait timed out) the follower fetches itself. Correctness never depends on coalescing.
- The key includes the cache version and the request fingerprint (method, path, query, vary headers, scope), so only truly identical requests coalesce.
- A leader that dies leaves a stale flight; after 30 s a new caller takes over.
- Measured in tests: 20 concurrent identical misses gave 1 upstream call (20 with coalescing off).
- It is per process; across instances, each instance still makes one call.

### 3.8 Shared state on one event loop

- Between two `await`s, code runs without interruption: `self.count += 1` is atomic **on one loop**. No lock needed for check-then-act that doesn't await.
- Any `await` in the middle is a point where other coroutines run. That's where async race conditions live.
- **The bug found:** `RegistrySynchronizer.reload()` read the revision, awaited the database for routes, then applied them. Two overlapping reloads (a poll and an admin change) could apply the older snapshot last. Fix: an `asyncio.Lock` around reload, and never apply a revision older than the one applied. A test with a deliberately slow store reproduces it.
- **asyncio primitives belong to one loop.** A `Lock` or `Event` created on one loop and used on another fails. Create them lazily, per loop (relevant in tests that run several loops).
- Cross-process shared state (rate limits, cache, breakers) stays in Redis and PostgreSQL; locks in one process mean nothing to another.

### 3.9 HTTP connection pools

- Opening a TCP connection costs a round trip (and TLS several more). Keep-alive reuses connections.
- httpx limits: `max_connections` (hard cap; extra requests wait for a free connection, up to the pool timeout) and `max_keepalive_connections` (idle connections kept). Connections beyond the keep-alive cap are **closed after each use**.
- **Bug found:** the default keep-alive cap was 20 against 100 max connections. With 8 shards that is 3 idle connections per shard, so under load nearly every request opened a new connection (cProfile showed one `ConnectEx` per request). Default is now 100.
- `keepalive_expiry` closes idle connections before the upstream's own idle timeout does (avoids sending on a connection the server is closing).
- **Sharding:** several independent clients, round-robin. All requests through one client share one pool and its lock; measured, one client degraded sharply as concurrency grew (and 8 shards were several times faster at concurrency 50). Limits are divided between shards.

### 3.10 Non-blocking logging

- `logging` handlers write synchronously. A console that isn't being read (a full pipe, a slow terminal) blocks the writer, and the writer is the event loop.
- This hung the integration test: child processes logged into a pipe nobody drained.
- Fix: the root logger gets a `QueueHandler` (puts records on an in-memory queue, O(1)); a `QueueListener` thread writes them to the real handlers.
- The queue is **bounded** (10,000) and **drops** when full, counting drops. Unbounded would trade a stall for memory exhaustion. Dropping logs is the lesser evil for a gateway; for audit logs you'd choose differently.

### 3.11 Detecting blocking: the loop-lag monitor

- A task sleeps for 250 ms in a loop and measures how late it wakes. Lateness = time the loop was busy with something that didn't yield.
- It reports p50/p99/max and counts events over the threshold (100 ms), logging at most every 10 s.
- It found the TLS context build (486 ms at startup) immediately.
- This is what Node's `perf_hooks.monitorEventLoopDelay` and asyncio debug mode's slow-callback warnings do.

### 3.12 Graceful shutdown

On SIGTERM, Uvicorn stops accepting connections, waits up to `GRACEFUL_SHUTDOWN_SECONDS` for in-flight requests, then cancels the rest; lifespan shutdown then flushes usage rows and closes clients. Combined with readiness checks and a load balancer, this gives zero-dropped-request deploys.

### 3.13 Benchmarking honestly

- **Validate the load generator first.** The first version (httpx-based) reported about 69 requests/s directly against an upstream that could do far more: the generator was the bottleneck. A raw-socket asyncio HTTP/1.1 client reached about 690-740 requests/s (several runs) at concurrency 50 against an upstream with 50 ms of work, close to the theoretical 50 / 0.064 s (about 780).
- **Closed-loop load** (N workers, each sending the next request when the previous returns) measures throughput at a given concurrency; it under-reports latency under overload (coordinated omission). Open-loop (fixed arrival rate) tools such as wrk2 are better for latency SLOs.
- Report p50/p95/p99, not averages; report status codes (a fast 503 is not a success).
- Same-machine runs share the CPU with the generator; compare scenarios, not absolute numbers.
- Re-runs differ: the gateway at concurrency 50 measured 128, 138 and 154 requests/s in three runs.

### 3.14 Profiling found what reading code didn't

cProfile of the gateway under load: the top cost was `nt.stat` and importlib's `find_spec`, about 40% of CPU. Walking up the call graph: httpcore runs `import sniffio` inside a function every time it creates a lock. sniffio wasn't installed (newer anyio no longer depends on it), and **failed imports are not cached**, so every call searched every `sys.path` entry on disk. Making the import fail instantly (in a scratch profile only) raised profiled throughput from 55 to 138 requests/s. Fix: pin `sniffio` in requirements, warn at startup if missing.

## 4. Architecture Decisions: Why A, Not B?

### Why a custom limiter instead of asyncio.Semaphore?

Need bounded waiting, a wait timeout, immediate rejection, FIFO handoff and metrics; a semaphore gives only the limit. The custom version is small, and its tricky race (handoff vs cancellation) is tested.

### Why shed load with 503 instead of queueing everything?

Unbounded queues turn overload into latency for everyone, and most queued work is wasted because clients time out. Rejecting fast keeps latency bounded for admitted requests and gives clients a clear signal (`Retry-After`) to back off or try another instance. The benchmark shows the trade: with no queue, 200 concurrent clients got fast 503s and the admitted requests stayed fast; with a queue, nothing was rejected but p50 latency rose above a second.

### Why a short queue rather than none?

Bursts are normal. A small queue with a short timeout absorbs a spike without rejecting, while the timeout caps how much latency it can add.

### Why limit in-flight requests rather than requests per second?

Concurrency is the resource that actually runs out (sockets, memory, upstream connections), and Little's law ties it to throughput and latency (L = lambda x W). A rate limit protects upstreams per client (Brick 4); a concurrency limit protects the gateway process and adapts automatically when latency rises.

### Why a fixed limit instead of an adaptive one (AIMD, Vegas, gradient)?

Simplicity and predictability for this brick. Adaptive limits (Netflix's concurrency-limits) discover capacity from latency, which is better when capacity varies; it's a listed future improvement.

### Why asyncio.timeout instead of httpx timeouts alone?

httpx timeouts are per operation (connect, read, write, pool); a slow-drip upstream can keep resetting the read timeout. `asyncio.timeout` is a hard wall-clock bound over attempts, backoff and fallback, and cancels the work.

### Why cancel upstream calls on client disconnect?

The work is wasted otherwise, and it holds a connection, an admission slot and upstream capacity. Under overload, clients time out and retry, so abandoned work multiplies; cancelling it is load shedding for free. Caveat: a cancelled non-idempotent request may still have run on the upstream.

### Why 499 instead of 408 or 500?

Nothing is sent (the client is gone). 499 (nginx convention) tells operators the client gave up, not the server failing. 408 means the server timed out waiting for the client's request; 500 would page someone.

### Why single-flight only for cacheable requests?

Coalescing a non-cacheable request would hand one client's personalised or uncached response to another, or require broadcasting the body to followers. For cacheable entries the cache already defines what may be shared; followers just read it.

### Why several httpx clients instead of one?

Measured: one client degraded sharply at high concurrency while eight independent clients didn't. The cause sits in the pool's shared bookkeeping and locking; sharding sidesteps it with no behaviour change. Alternatives considered: aiohttp (a different client with its own pool), or httpx2; neither was evaluated in this brick.

### Why drop log records instead of blocking or buffering without limit?

Blocking stalls every request; unlimited buffering converts a slow disk into an out-of-memory crash. Dropping, with a counter, keeps the gateway serving and makes the loss visible.

### Why a loop-lag monitor rather than asyncio debug mode?

Debug mode is too expensive for production and logs every slow callback. A sampling monitor costs one wake-up every 250 ms, runs always, and exposes percentiles.

### Why raw sockets for the load generator instead of httpx or aiohttp?

The generator must be much cheaper per request than the thing it measures. httpx was measured to be the bottleneck. A minimal HTTP/1.1 client with keep-alive was validated against the theoretical maximum. Production-grade alternatives: wrk, wrk2, k6, vegeta.

### Why are the limits per process, not cluster-wide?

The resource being protected (this process's memory, sockets and event loop) is per process. A cluster-wide limit would need a Redis round trip per request and coordination on release, and is the job of rate limiting.

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What's the difference between concurrency and parallelism?

Concurrency is structuring a program so many tasks make progress over the same period; parallelism is executing several at the same instant on multiple cores. asyncio is concurrency on one thread; parallelism comes from processes.

### Q2. When is async the right choice, and when isn't it?

Right for I/O-bound work with many simultaneous waits (gateways, proxies, chat servers). Wrong for CPU-bound work, which blocks the loop; use processes, or offload to a thread or process pool.

### Q3. What happens if you call time.sleep(1) in an async handler?

The whole event loop stops for a second: every other request on the process stalls. The benchmark's blocking upstream shows the effect: concurrency 10 served about as many requests as concurrency 1.

### Q4. How do you run blocking code from async code?

`await asyncio.to_thread(func, *args)` or `loop.run_in_executor(pool, func)` for blocking I/O; a `ProcessPoolExecutor` for CPU-heavy work (the GIL). Better still, use an async library.

### Q5. What is a semaphore, and how does it differ from a lock?

A lock admits one holder; a semaphore admits up to N. Both block callers beyond the limit. Here a custom limiter adds a bounded queue, timeouts and rejection on top of the semaphore idea.

### Q6. How does cancellation work in asyncio?

`task.cancel()` schedules a `CancelledError` at the task's current `await`. The task can clean up in `finally` and should re-raise. Since 3.11, `asyncio.timeout` and `TaskGroup` build on it, and `Task.uncancel()` tracks nested cancellation.

### Q7. Why do you need to await a task after cancelling it?

Cancelling only requests it. Awaiting lets cleanup finish, surfaces exceptions, and avoids "Task was destroyed but it is pending" or "exception was never retrieved" warnings.

### Q8. Is `counter += 1` safe in asyncio?

Yes, on one event loop, because no `await` happens inside it. It is not safe across threads in general, and a read, `await`, write sequence is not safe even on one loop.

#### Intermediate

### Q9. Walk me through your admission limiter.

Fast path when under the limit and nobody waits; otherwise reject if the queue is full; otherwise wait on a future under a timeout. Release hands the slot to the next waiter. The slot is held until the response finishes streaming. Overflow and timeouts give 503 with Retry-After.

### Q10. What race did you handle in the limiter?

A waiter can be handed a slot and be cancelled (or time out) before it resumes. If it just raised, the slot would leak permanently. It checks whether its future was already resolved and, if so, passes the slot on. A test resolves and cancels in the same tick.

### Q11. Why does FIFO matter for the queue?

Fairness and bounded tail latency: without it, unlucky requests can wait indefinitely while newcomers get through. Direct handoff on release keeps FIFO; "release then let everyone race" doesn't.

### Q12. How does your deadline differ from a timeout?

A timeout bounds one operation; a deadline is an absolute time for the whole request. Each attempt uses the remaining time, so retries and fallback can't push the total past the budget.

### Q13. How do you detect a client disconnect in ASGI?

Read `receive()`: an `http.disconnect` message arrives when the client closes. Race that against the upstream call with `asyncio.wait(FIRST_COMPLETED)`; read the request body before starting, because the watcher consumes `receive`.

### Q14. What is request coalescing, and when is it dangerous?

Combining concurrent identical requests into one upstream call. Dangerous when responses differ per caller (auth, personalisation) or the request has side effects; that's why it's limited to cacheable requests, keyed by the full cache fingerprint.

### Q15. Why did one httpx client perform worse than several?

All requests share one connection pool, whose bookkeeping and lock are contended by every request. Measured: several times lower throughput at concurrency 50 with one client than with eight shards. Sharding avoids the contention without changing behaviour.

### Q16. What do max_connections and max_keepalive_connections control?

The cap on open connections (beyond it, requests wait for one, up to the pool timeout) and how many idle connections are kept. Connections beyond the keep-alive cap are closed after use, so a keep-alive cap below normal concurrency causes constant reconnects, which happened here.

### Q17. Why is logging a concurrency problem?

Handlers do blocking writes. If the destination is slow or blocked, the event loop blocks. QueueHandler moves the write to a thread; the bounded queue prevents memory growth.

### Q18. What's Little's law, and how does it help size limits?

L = lambda x W: in-flight requests = arrival rate x time in system. 500 requests/s at 200 ms means about 100 in flight. Set the in-flight limit a little above normal L; when latency rises, the limit kicks in before memory runs out.

#### Advanced and system design

### Q19. How would you make the concurrency limit adaptive?

Measure latency (or RTT) and adjust the limit: AIMD (increase by 1 on success, halve on timeouts), or Vegas or gradient algorithms that compare current latency with the minimum. Netflix's concurrency-limits library is the reference.

### Q20. How would you propagate deadlines to downstream services?

Send the remaining budget in a header (for example `X-Request-Deadline` or gRPC's `grpc-timeout`); each service uses it for its own timeouts and propagates it further, minus its own elapsed time. Work whose deadline has passed is dropped instead of done.

### Q21. How would you coalesce across multiple gateway instances?

A Redis lock per key (SET NX with expiry): the holder fetches and fills the cache; others poll or subscribe for completion. It costs a round trip per miss and needs a fallback when the leader dies, which is why per-process coalescing is usually enough.

### Q22. How do you choose between shedding and queueing?

Shed when clients have alternatives or will retry (other instances, idempotent requests), and latency matters more than completeness. Queue briefly to absorb bursts. For async work that can wait, a real queue (Bricks 10-15) is the right tool, not an HTTP request held open.

### Q23. What is coordinated omission?

A closed-loop load generator stops sending while the server is slow, so it doesn't record the latency requests would have seen had they kept arriving on schedule. Percentiles look better than reality. Open-loop generators (wrk2, vegeta) fix it by sending at a constant rate.

### Q24. How would you scale this gateway across CPU cores?

Multiple worker processes (Uvicorn workers or more instances) behind a load balancer. Per-process limits then multiply; shared state is already in Redis and PostgreSQL. Each process has its own pools, coalescing and loop.

### Q25. What's the risk of cancelling a request that has side effects?

Cancellation stops the gateway waiting, not the upstream's work: a POST may complete without anyone knowing. Clients should use idempotency keys and retry safely; the gateway already never retries non-idempotent requests (Brick 6).

#### Scenario and debugging

### Q26. p99 latency is spiking but CPU is low. What do you check?

Event-loop lag (something blocking), the admission queue (waiting time), connection pool waits (pool exhausted), upstream latency, and new-connection counts (keep-alive misconfigured). `/admin/runtime` shows the first three directly.

### Q27. Throughput drops as you add concurrency. Why might that happen?

Contention on a shared structure (one HTTP client's pool here), per-request overhead growing with concurrency, connections being opened and closed, or the load generator itself saturating. Profile under load before guessing.

### Q28. Your benchmark shows the gateway slower than expected. How do you check it's real?

Measure the load generator against a trivial target and compare with theory; measure the upstream directly; then measure through the gateway. Only the difference belongs to the gateway. Then profile under load.

### Q29. The profile shows lots of time in importlib. What does that mean?

Something is importing on a hot path, and the import is failing or not cached, so Python searches sys.path on disk each time. Here: httpcore's in-function `import sniffio` with sniffio not installed. Fix the environment, then move imports to module level in your own code.

### Q30. A test hangs only when run with child processes. What's a likely cause?

The children write to a pipe nobody reads; once the OS pipe buffer fills, their writes block, and with logging on the event loop, their servers freeze. Send output to files or drain the pipe.

### Q31. After a deploy, clients see 503 "Gateway is overloaded" bursts. What do you do?

Check `/admin/runtime`: admission in_use, waiting, rejections, loop lag and upstream latency. If upstreams got slower, in-flight grows (Little's law): fix the upstream or add capacity. If the limit is too low for normal traffic, raise it or add instances. If it's a burst, a slightly larger queue may help.

#### Project and behavioural

### Q32. What surprised you most in this brick?

That the biggest performance problem was a missing package nobody imports directly: a failed import inside a library, repeated a few times per request, cost about 40% of CPU. It was invisible in code review and obvious in a profile.

### Q33. What would you do differently with more time?

Adaptive concurrency limits, deadline propagation to upstreams, open-loop benchmarking with latency SLOs, evaluate aiohttp or httpx2 as the upstream client, per-route admission queues, and run the benchmark on Linux on separate machines.

### Q34. What are the known limitations?

Limits and coalescing are per process; the deadline covers the time until response headers, not the streaming body; benchmark numbers come from one Windows machine with everything co-located; cancellation doesn't undo upstream side effects; gateway endpoints like `/admin` aren't admission-controlled.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| asyncio model | One thread; concurrency by awaiting I/O; never block the loop |
| Blocking calls | `to_thread` / executor, async libraries, logging off-loop |
| Admission control | Limit + bounded FIFO queue + wait timeout, else 503 + Retry-After |
| Handoff race | A resolved-but-cancelled waiter passes its slot on |
| Shed vs queue | Shed for bounded latency; short queue absorbs bursts |
| Little's law | In-flight = rate x latency |
| Deadline | Absolute time for the whole request; `asyncio.timeout(remaining)` per attempt |
| Cancellation | `CancelledError` at an await; clean up in finally; await cancelled tasks |
| Client disconnect | Race `receive()` vs upstream call; 499; read body first |
| Single-flight | One leader fetches; followers wait then read cache; cacheable only |
| Atomicity | Atomic between awaits on one loop; lock across awaits |
| Loop-bound primitives | Create Lock/Event per loop |
| Keep-alive cap | Must be >= normal concurrency, or connections churn |
| Client sharding | Several pools avoid contention on one |
| Logging | QueueHandler + QueueListener, bounded, drop and count |
| Loop lag | Sleep, measure lateness; p99 and blocked events |
| Benchmarks | Validate the generator; percentiles; status codes; closed vs open loop |
| Profiling | cProfile under load; walk callers; fix the top cost |
| Graceful shutdown | Stop accepting, drain in-flight, then cancel |
