# Brick 12: Distributed Worker Architecture
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I built the worker side of my job queue: independent worker processes that share one Redis Streams queue through a consumer group. Each worker runs several jobs concurrently with asyncio, but only claims as many messages as it has free slots, so work flows to whoever is free. Workers register in Redis with a name lock that prevents two live processes using the same identity, heartbeat their status and health, take pause, resume and drain commands from an admin API, and shut down gracefully by finishing running jobs before a deadline. A supervisor runs several worker processes per machine with bounded restarts. In a multi-process test, three workers shared 27 jobs and each job ran exactly once; a killed worker showed up as stale, and drained workers let the supervisor exit cleanly."

### The 2-minute version: talk in this order

1. **Model:** pull-based workers on a consumer group; capacity-limited claiming.
2. **Concurrency:** asyncio tasks inside a process for I/O-bound jobs, processes for CPU (the GIL), threads for sync code.
3. **Identity and registration:** name = consumer name; token-checked lock with TTL; why duplicates are dangerous.
4. **Heartbeats and health:** what's published, staleness on the Redis clock, record expiry.
5. **Control:** commands via keys, applied at heartbeat; pause semantics.
6. **Shutdown:** drain with a deadline; what happens to cancelled jobs; stepping aside when replaced.
7. **Supervisor:** spawn vs fork, stable child names, restart policy.
8. **Bugs found:** a hang caused by cancelling a task mid-Redis-command; a pause race with blocking reads; a test that proved nothing until workers were started before the jobs.

> **Interview tip:** Heartbeats are where interviewers probe distributed-systems maturity. Say clearly what a missed heartbeat means ("we don't know": crashed, frozen, or partitioned) and what it doesn't (proof of death). Then explain why that's why Brick 15 needs fencing: a "dead" worker can wake up.

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `job_queue/worker.py` | `Worker`: capacity-limited concurrent claiming, heartbeats, commands, drain, step-aside |
| `job_queue/workers.py` | `WorkerRegistry`: name lock, status records, health, commands (Redis + Lua) |
| `job_queue/supervisor.py` | `--processes N`: spawn children, restart policy, coordinated drain |
| `job_queue/serve.py` | One worker in this process: setup, signals, exit codes |
| `job_queue/consumer.py` | Split into `fetch()` and `process()` for concurrency |
| `gateway/workers.py` | `/admin/workers` management API (audited) |

| Redis key | Purpose |
|---|---|
| `qk:queue:worker:<id>:lock` | Name lock: random token, TTL = stale threshold, renewed by heartbeats |
| `qk:queue:worker:<id>` | Latest status (JSON), TTL = record lifetime |
| `qk:queue:workers` | Sorted set of worker ids by last heartbeat |
| `qk:queue:worker:<id>:command` | Pending `pause` / `resume` / `drain` |

## 3. Core Concepts

### 3.1 Pull-based workers and load balancing

- Workers **pull** from the queue; nobody assigns jobs to them. A consumer group gives each message to exactly one consumer.
- A worker claims messages only up to its free capacity (`XREADGROUP COUNT = free slots`), and none when full. Unclaimed messages wait for whichever worker frees up first: the queue is the load balancer.
- Contrast with **push**: a dispatcher assigning jobs must know every worker's load and handle workers that disappear; prefetch limits (RabbitMQ's `basic.qos`) exist to stop push from overwhelming slow consumers.
- Over-claiming (fetching 100 messages into a worker with 4 slots) would hide work from idle workers and strand it if this worker crashed.

### 3.2 Concurrency inside a worker

- Each claimed message becomes an asyncio task; a set of active tasks enforces the capacity.
- I/O-bound jobs (HTTP calls, database work) overlap on one thread: thousands of waits, one CPU.
- Sync task functions run in threads (`asyncio.to_thread`, Brick 11) so they don't freeze the loop (and the heartbeat with it).
- CPU-bound work needs **processes**: the GIL lets one thread run Python bytecode at a time. Hence `--processes N`.
- Measured in tests: nine 0.2 s jobs at concurrency 3 finished in three rounds, with a peak of exactly 3 running.

### 3.3 Worker identity

- The worker's name is its consumer name in the group and its registry key.
- **Stable names** matter: a restarted worker with the same name re-reads its own pending messages (Brick 10). Random names would strand them until Brick 15's reclaimer.
- **Unique names** matter more: two live processes with one consumer name share one pending list; each would "recover" the other's in-flight messages and run them twice.

### 3.4 The name lock

- `SET lock <token> NX PX <ttl>`: only one holder; the token is random per process.
- Renewed by every heartbeat with a Lua script that extends only if the value is still our token. If the key expired and nobody took it (we were briefly unreachable), take it back. If someone else holds it, we have been replaced: stop.
- Released with compare-and-delete, so a slow process never deletes its successor's lock.
- TTL equals the stale threshold: a worker that stops heartbeating loses its name exactly when it's reported stale, so a replacement can start.
- This is a **lease**: ownership that expires unless renewed. It isn't a fencing mechanism: a process frozen past its lease can wake up and act before it notices (Brick 15).

### 3.5 Heartbeats

- Every few seconds: renew the lock, pick up a command, publish status (state, active jobs, completed and failed counts, concurrency, host, pid, version).
- **A missed heartbeat means "unknown"**: crashed, frozen (GC pause, blocked event loop, swapped out), or partitioned from Redis. You can't tell these apart from outside.
- Heartbeats run on the same event loop as jobs: a job that blocks the loop also stops heartbeats, and the worker correctly looks unhealthy.
- Interval vs threshold trade-off: short intervals detect failures faster but cost more traffic and give more false positives; the threshold should be several intervals (here 3x) to tolerate a late beat.

### 3.6 Health on one clock

- Heartbeat timestamps come from Redis's `TIME`, and staleness is judged with Redis's `TIME` too.
- Comparing a worker's local clock with the API server's clock would make skew (seconds or minutes between machines) look like death or life.
- Health: `healthy` if the last beat is younger than the stale threshold, else `stale`; the record expires later, and listing lazily prunes expired ids from the index.

### 3.7 Commands

- The management API writes `pause`, `resume` or `drain` to a per-worker key; the worker takes it (GET + DEL in Lua) at its next heartbeat.
- A key instead of Pub/Sub: Pub/Sub delivers only to currently connected subscribers, so a command sent during a brief disconnection would be lost.
- Hence 202 Accepted: asked for, applies within one heartbeat interval.
- **Pause semantics:** stop claiming new messages; running jobs continue. A blocking read already in progress may still deliver one batch, which the worker must process (claimed messages are its responsibility). Found by a test that was racing exactly that.

### 3.8 Graceful shutdown

1. Stop claiming (signal, `drain`, or a lost lock).
2. Let running jobs finish for up to the shutdown timeout, still heartbeating as `draining`.
3. Cancel what's left: those jobs stay `running` with messages pending and run again later (at-least-once).
4. Deregister and release the name.

- First Ctrl+C or SIGTERM drains; a second aborts.
- Short blocking reads (at most 1 s) mean a stop is noticed quickly without cancelling a read, because a cancelled `XREADGROUP` may already have claimed messages on the server.
- Kubernetes: `terminationGracePeriodSeconds` must exceed the shutdown timeout, or SIGKILL arrives mid-drain.

### 3.9 Cancellation safety (a real bug)

- The worker originally cancelled its heartbeat task on exit. If cancellation landed in the middle of a Redis command, the connection could be left mid-reply; in tests (fakeredis) the next command then spun forever and the event loop froze.
- Fix: stop the heartbeat loop **cooperatively** (an event it waits on), and cancel only as a last resort after a timeout.
- General lesson: cancelling a coroutine at an arbitrary `await` is safe only if every resource it holds is cancellation-safe. Prefer cooperative shutdown for code doing I/O.

### 3.10 The supervisor

- Starts N children named `<name>-1..N` with the `spawn` start method: fresh interpreters. `fork` copies the parent's memory *including* threads' locks, event loops and open sockets, which can deadlock or corrupt shared connections.
- Child names are stable, so a restarted child resumes its predecessor's pending messages.
- Exit code 0 = intentional stop (drained): not restarted. Non-zero = crash: restarted, at most 5 times a minute, then abandoned (avoid crash loops hammering dependencies).
- Ctrl+C sets a shared `multiprocessing.Event`; children watch it and drain; stragglers are terminated after the timeout.
- In containers you'd usually run one worker process per container and let the orchestrator be the supervisor; `--processes` suits VMs and development.

### 3.11 Exactly once, across processes?

The multi-process test shows every job ran once (attempts = 1 for 27 jobs over three workers). That's the consumer group delivering each message to one consumer, plus the conditional status updates (Brick 11). It's not a guarantee under failures: a worker killed mid-job leaves the job to run again (attempts = 2). Delivery is still at-least-once.

## 4. Architecture Decisions: Why A, Not B?

### Why pull-based claiming instead of a dispatcher assigning jobs?

No central component to scale or fail over, no need to track every worker's load, and idle workers naturally take the next job. Redis consumer groups already guarantee each message goes to one consumer.

### Why claim only free slots instead of prefetching a batch?

Prefetching hides messages from idle workers and strands them in a crashed worker's pending list. Claiming exactly what can start keeps work available to whoever is free.

### Why asyncio concurrency plus processes, instead of a thread pool?

Most jobs are I/O-bound, where asyncio handles high concurrency cheaply on one thread. Threads don't help CPU-bound Python (GIL), so CPU scaling uses processes. Sync code still gets a thread so it can't block the loop.

### Why a token-checked lock instead of just SET with TTL?

A plain SET or DEL can't tell whose lock it is. Comparing a per-process token makes renewal and release safe: a process that lost its lock can't extend or delete its successor's.

### Why Redis for the worker registry instead of PostgreSQL?

Heartbeats are frequent, ephemeral writes with expiry; Redis does TTLs natively and cheaply. PostgreSQL holds durable job history; constant heartbeat updates would cause write load and table bloat there.

### Why judge health on the Redis clock?

So every timestamp comes from one clock. Machine clocks drift and can be seconds or minutes apart; comparing them would misreport health.

### Why commands through keys instead of Pub/Sub?

Pub/Sub is fire-and-forget: a worker disconnected for a moment misses the message forever. A key waits until the worker reads it.

### Why 202 for worker commands?

The worker applies the command at its next heartbeat, so the API can only promise delivery, not completion.

### Why let running jobs finish on shutdown instead of stopping at once?

Stopping mid-job means the job runs again from the start (wasted work, duplicate side effects). A bounded drain finishes most jobs; the deadline keeps deploys from hanging on one slow job.

### Why stop when the name lock is taken over?

The registry has decided this process is dead and a replacement owns the identity. Continuing would mean two processes with one consumer name. Stepping aside limits the damage; fencing tokens (Brick 15) would make stale actions impossible to commit.

### Why spawn instead of fork for worker processes?

Fork copies a process that has threads (logging listener), an event loop and sockets; only the forking thread survives, and inherited locks or connections can break the child. Spawn starts clean, at the cost of slower startup.

### Why restart crashed children only a limited number of times?

A child that crashes immediately (bad config, missing dependency) would otherwise restart forever, flooding logs and dependencies. Giving up surfaces the problem.

### Why not reclaim a dead worker's messages now?

Reclaiming needs a safe definition of "dead" and protection against reclaiming work that's still running on a frozen worker (visibility timeouts, leases, fencing). That's Brick 15's job; doing half of it here would invite duplicate execution.

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. How do multiple workers avoid processing the same job?

They're consumers in one Redis Streams consumer group: each message is delivered to exactly one consumer. Job status updates are conditional, so a duplicate delivery can't overwrite a finished job.

### Q2. What's a heartbeat, and what does a missing one tell you?

A periodic "I'm alive" signal with status. A missing heartbeat means the worker might be dead, frozen or unreachable; you can't distinguish these from outside.

### Q3. What's worker capacity, and how is it enforced?

The maximum number of jobs a worker runs at once. The worker tracks active tasks and claims only as many messages as it has free slots.

### Q4. What does graceful shutdown mean for a worker?

Stop taking new work, let in-flight jobs finish within a deadline, then cancel the rest (which will run again), deregister and exit.

### Q5. Threads, asyncio or processes for job execution?

asyncio for I/O-bound jobs (cheap high concurrency), threads to keep blocking sync calls off the event loop, processes for CPU-bound Python because of the GIL.

### Q6. Why does each worker need a unique name?

The name is its consumer identity: two live processes with the same name would share a pending list and interfere with each other's recovery.

#### Intermediate

### Q7. How does the name lock work?

`SET NX PX` with a random token; heartbeats extend it only if the token matches (Lua); release deletes only our token. Its TTL equals the stale threshold, so a silent worker's name frees up when it's declared stale.

### Q8. Why check the token on release?

If this process was slow and its lock expired and was taken by a replacement, a plain DEL would delete the replacement's lock, letting a third process in.

### Q9. How do you decide heartbeat interval and stale threshold?

Interval: how fast you need to detect failure vs the traffic you accept. Threshold: several intervals (here 3x) so one late heartbeat (a GC pause, network blip) doesn't flap the worker to stale.

### Q10. Why measure heartbeat age on the Redis server's clock?

To avoid clock skew between machines; every timestamp is written and judged on the same clock.

### Q11. How are commands delivered to workers?

The API writes a command key; the worker atomically reads and deletes it at its next heartbeat and applies it. It survives brief disconnections, unlike Pub/Sub.

### Q12. What happens to jobs still running when the shutdown deadline passes?

They're cancelled: their status stays `running` and their messages stay pending, so they run again when a worker with that name restarts (or, later, when another worker reclaims them).

### Q13. Why use short blocking reads in the claim loop?

So a stop request is noticed within a second without cancelling an in-progress read; cancelling `XREADGROUP` might abandon messages the server has already assigned to this worker.

### Q14. What bug did cooperative shutdown fix?

Cancelling the heartbeat task mid-command could leave the Redis connection mid-reply; in tests the next command spun forever and froze the event loop. Now the loop exits on an event, and cancellation is only a last resort.

### Q15. Why spawn rather than fork worker processes?

Fork duplicates a multi-threaded process with an event loop and open sockets; only one thread survives in the child and inherited locks or connections can deadlock. Spawn starts fresh interpreters.

#### Advanced and system design

### Q16. How would you autoscale workers?

Scale on queue lag (age of the oldest waiting message) and depth per lane, not CPU: e.g. Kubernetes KEDA with a Redis Streams scaler, adding workers while lag exceeds a target and removing them (with draining) when idle.

### Q17. How would you handle a worker that's frozen, not dead?

Its lease expires and a replacement may take over its messages, but the frozen worker can wake and finish a job too. Prevent stale writes with fencing tokens: each claim gets an increasing token, and the job store rejects updates carrying an older token (Brick 15).

### Q18. How would you route jobs to specialised workers (GPU, region)?

Separate queues per capability and workers subscribing only to the queues they can serve; or task-level routing in the registry (`queue="gpu"`). Capacity and health stay per worker.

### Q19. How would you implement rate limits per task type across all workers?

A shared token bucket in Redis per task (Brick 4's Lua limiter) checked before starting a job; if no token, delay the job (re-queue with a delay, Brick 14) rather than holding a slot.

### Q20. How do you deploy new worker code without dropping jobs?

Rolling restarts: send SIGTERM (or `drain`) to old workers so they finish running jobs, start new ones in parallel, and keep task payloads backward compatible during the overlap (old and new workers coexist).

### Q21. How would you prevent one tenant from monopolising workers?

Per-tenant queues with fair scheduling across them, per-tenant concurrency limits (counters in Redis), or weighted lanes; plus admission limits at submission.

#### Scenario and debugging

### Q22. A worker shows "stale" but its process is running. Why?

It's not heartbeating: blocked event loop (a CPU-bound or sync call on the loop), Redis unreachable from it, or a long GC pause. Check its logs for heartbeat failures and loop-lag warnings (Brick 8).

### Q23. A new worker exits immediately with "a live worker named X is already running". What now?

Another process holds that name's lock and is heartbeating. Either it's genuinely running (use a different `--name`) or a previous instance is still draining; wait for it to stop.

### Q24. Jobs pile up but workers look idle. What do you check?

Whether workers listen to the right queue, whether they're paused, whether their capacity is full of stuck jobs (active jobs that never finish), and whether jobs are in a lane the workers don't read.

### Q25. After a deploy, some jobs ran twice. Why?

Workers were killed (SIGKILL) before their drain finished, so in-flight jobs were redelivered and restarted; or the grace period was shorter than the shutdown timeout. Make the orchestrator's grace period longer, and make tasks idempotent.

### Q26. The supervisor keeps restarting a child. What's happening?

The child crashes on startup or soon after (bad configuration, database unreachable, schema out of date). After 5 crashes a minute the supervisor gives up; read the child's error before the exit.

#### Project and behavioural

### Q27. What was the hardest bug?

A test run that hung forever: cancelling the heartbeat task in the middle of a Redis command left the connection in a state where the next command spun and froze the event loop. Found by reproducing outside pytest with logging; fixed by cooperative shutdown.

### Q28. What did a failing test teach you about test design?

The first multi-process test passed the "work is shared" check only by luck, then failed: one worker finished everything before the spawned processes had started. Starting all workers and waiting for them to register before submitting, and giving enough work to fill every slot, made the test prove what it claims.

### Q29. What are the known limitations?

No reclaiming of a crashed worker's messages and no fencing (Brick 15); pause can let one in-flight read's batch through; concurrency is per process, not global; sync tasks can't be killed on timeout.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Distribution | Consumer group: each message to one worker |
| Load balancing | Pull; claim only free slots |
| Concurrency | asyncio tasks; threads for sync code; processes for CPU |
| Identity | Name = consumer name; stable and unique |
| Name lock | SET NX PX token; Lua renew/release by token; TTL = stale threshold |
| Heartbeat | Renew lock, take command, publish status |
| Missing beat | Unknown: dead, frozen or partitioned |
| Health clock | Redis TIME for writing and judging |
| Commands | Keys, not Pub/Sub; applied next heartbeat; 202 |
| Pause | Stop claiming; one in-flight read may deliver |
| Shutdown | Stop claiming, drain with deadline, cancel rest, deregister |
| Replaced | Lock taken by another token: step aside (fencing in Brick 15) |
| Cancellation | Cooperative for I/O code; cancel only as last resort |
| Supervisor | spawn, stable names, restart crashes (bounded), drain all |
| Guarantee | Still at-least-once under failures |
