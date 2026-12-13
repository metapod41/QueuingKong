# Brick 11: Custom Job Queue Engine
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I built my own job engine on top of a Redis Streams queue, without Celery. Tasks are Python functions registered with a decorator that declares a Pydantic payload model, a default queue and priority, a timeout and required roles. A client submits a job over HTTP: the gateway validates the payload against the task's model, inserts a job row in PostgreSQL as pending, then publishes a message to the queue lane for its priority, and returns 202 with a Location header. Workers read lanes in strict priority order, move the job to running, run the function under its timeout, and record completed with the result or failed with the error, all with conditional updates so duplicate deliveries and races can't corrupt the record. PostgreSQL is the source of truth for status; Redis only says 'this should run'."

### The 2-minute version: talk in this order

1. **Separation of concerns:** messages (Redis, Brick 10) vs job records (PostgreSQL) vs task code (the registry). Only task names travel.
2. **Registry:** decorator, Pydantic schemas validated at submission *and* execution, roles per task, sync functions in a thread.
3. **Lifecycle:** four states, an allowed-transition table, compare-and-set updates with RETURNING.
4. **Dual write:** row first then message, what each failure leaves behind, and why the opposite order is worse; outbox as the fix.
5. **Duplicates and crashes:** finished jobs skipped on redelivery; interrupted jobs restart with attempts + 1; shutdown leaves them running and pending.
6. **Priority lanes:** three streams with one hash tag, strict priority reading, the starvation trade-off.
7. **Ids and indexes:** UUIDv7 for time order, keyset pagination and index locality.
8. **Evidence:** contract tests on three backends, concurrent completions on PostgreSQL with exactly one winner, a multi-process run where the high-priority job ran first.

> **Interview tip:** When asked "why not just use Celery?", don't say Celery is bad. Say what you learned by building the pieces: where the source of truth lives, how the dual-write problem appears, why conditional state transitions matter, and what at-least-once delivery means for task design. Then say that in production you'd weigh Celery, RQ, Dramatiq, Temporal or a cloud queue against these needs.

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `job_queue/registry.py` | `TaskRegistry`, `@task` decorator, `TaskDefinition`, `JobContext` |
| `job_queue/jobs.py` | `JobStatus`, allowed transitions, `Job`, `JobView` |
| `job_queue/ids.py` | UUIDv7 job ids |
| `job_queue/store.py` | `JobStore` contract; in-memory and PostgreSQL implementations |
| `job_queue/manager.py` | `QueueManager`: validate, record, choose lane, publish |
| `job_queue/runner.py` | `JobRunner`: execute through the lifecycle |
| `job_queue/tasks/demo.py` | Demo tasks (one sync) |
| `gateway/jobs.py` | `/tasks`, `/jobs`, `/admin/jobs` |
| Migration 0003 | `jobs` table with CHECK constraints and three composite indexes |

| Endpoint | Purpose |
|---|---|
| `GET /tasks` | Discover tasks and their payload JSON Schemas |
| `POST /jobs` | Submit: 202 + `Location: /jobs/{id}` |
| `GET /jobs/{id}`, `GET /jobs` | Follow your jobs (404 for other people's) |
| `GET /admin/jobs`, `/stats`, `/{id}` | Everyone's jobs; counts by status and task |

## 3. Core Concepts

### 3.1 Message vs job vs task

- **Task:** a named piece of code (`emails.send`) with a payload schema. Lives in the deployment.
- **Job:** one requested execution of a task with a specific payload, with an id and a status. Lives in PostgreSQL.
- **Message:** the trigger in Redis saying "job X should run". Transient; deleted when acknowledged.
- Keeping them apart means status survives Redis restarts and trimming, job history can be queried with SQL, and the queue stays small.

### 3.2 The task registry

- A decorator registers the function under a name with its options and returns it unchanged.
- **Only names travel**: a message can never make a worker run arbitrary code, only functions its deployment registered. Never put pickled callables on a queue.
- Modules to import are configuration (`QUEUE_TASK_MODULES`); importing registers tasks as a side effect, and Python's module cache makes repeated imports harmless.
- The decorator inspects the signature: one parameter gets the payload; two get the payload and a `JobContext` (job id, attempt, correlation id...).
- Sync functions are detected and run with `asyncio.to_thread`, so a blocking task can't stall the worker's event loop (Brick 8). A timeout stops waiting for the thread but can't kill it.

### 3.3 Typed payloads with Pydantic

- Each task declares a Pydantic model. Submission validates the payload first: a bad request gets 422 with field locations, and nothing is stored or queued.
- The validated payload is normalised (`model_dump(mode="json")`) before storage.
- Workers validate again from the stored row: the model might have changed between submission and execution (a deploy), and the message might come from an older producer. A payload that no longer validates fails the job with `invalid_payload` rather than running with bad data.
- `GET /tasks` publishes each model's JSON Schema, so clients can build forms or validate locally.
- Error responses list where and why, never the submitted values.

### 3.4 The lifecycle as a state machine

| From | To | Why |
|---|---|---|
| new | pending | Recorded |
| pending | running | Worker starts |
| running | running | Redelivered after a worker died (attempts + 1) |
| running | completed / failed | Returned / raised or timed out |
| pending | failed | Couldn't be queued, or can never run |

Terminal states never change. Allowed sources are a table in code, and every store implementation applies the same table.

### 3.5 Compare-and-set transitions

```
UPDATE jobs SET status = 'completed', result = :r, finished_at = :t
WHERE id = :id AND status = 'running'
RETURNING *
```

- Atomic in the database: of two concurrent updates, the second sees the new status and matches nothing.
- `RETURNING` tells the caller whether it won and gives the new row in one round trip.
- `attempts = attempts + 1` is computed in SQL, not read-modify-write in Python (no lost increments).
- Tested: three concurrent terminal updates on PostgreSQL, repeated ten times, exactly one wins each time.
- Optimistic concurrency without a version column: the status itself acts as the condition. Brick 15 adds leases and fencing for stronger guarantees.

### 3.6 The dual-write problem

A job needs a row in PostgreSQL and a message in Redis. No transaction spans both, so a crash can leave one without the other.

| Order | Failure between the writes | Result |
|---|---|---|
| Row, then message (chosen) | Publish fails | Row marked `failed` (`enqueue_failed`), client gets 503 with the job id |
| Row, then message | Process dies | `pending` row with no message: visible, never runs; needs a reconciler |
| Message, then row | Worker is fast | Worker sees a job with no row yet |
| Message, then row | Process dies | Message with no row: a job nobody can track |

Fixes: the **transactional outbox** (insert the job and an outbox row in one transaction; a relay publishes outbox rows to Redis and marks them sent; at-least-once publishing, consumers tolerate duplicates) or a **reconciler** that re-publishes stale `pending` jobs. Both are Brick 15 material.

### 3.7 Duplicate deliveries and crashes

- **Worker dies after committing `completed`, before `XACK`:** the message is redelivered; the runner sees a terminal status and just acknowledges. The record is protected.
- **Worker dies mid-task:** the job stays `running`; when the message is redelivered (same consumer name restarting; takeover is Brick 15), the transition `running -> running` restarts it with attempts + 1 and a warning in the log. The task's partial side effects from the first attempt remain: tasks must be idempotent.
- **Shutdown (Ctrl+C) mid-task:** cancellation propagates, nothing is recorded, the job stays `running` and its message pending: it restarts later.
- **Database down while recording:** the exception reaches the consumer, the message isn't acknowledged, and it's processed again later.
- **Message without a job row:** quarantined as `unknown_job` instead of being run untracked.

### 3.8 Priority-based queue selection

- Three lanes per queue: `qk:queue:{default}:high`, `qk:queue:{default}` (normal, unchanged from Brick 10) and `qk:queue:{default}:low`.
- The job's priority (the task default, or the caller's choice) selects the lane at publish time.
- Workers: non-blocking read of high, then normal, then low; only if all are empty, a single blocking `XREADGROUP` on all three (possible because they share a hash tag, so one slot).
- **Strict priority starves low** under sustained high load. Alternatives: weighted round robin (5 high : 2 normal : 1 low), aging (old low jobs get promoted), or separate worker pools per lane. Brick 14.
- Separate streams instead of one stream with a priority field: a stream is FIFO, so reading "the highest priority first" from one stream would mean scanning.
- Length limits per lane: a flooded normal lane doesn't block urgent jobs.

### 3.9 UUIDv7 job ids

- 48-bit millisecond timestamp, version and variant bits, 74 random bits.
- Sorting by id is sorting by creation time, so "newest first" and keyset pagination need only the primary key, and composite indexes like `(status, id)` serve "newest failed jobs" directly.
- Inserts go to the right edge of the B-tree instead of random pages (UUIDv4), which means fewer page splits and better cache locality.
- Generated anywhere without coordination, unlike database sequences, and not enumerable like integers.
- The creation time is visible in the id: acceptable for jobs.

### 3.10 202 Accepted and polling

- 202 says "accepted for processing", with `Location: /jobs/{id}` to follow it. 201 would claim the resource is complete; 200 would claim the work is done.
- Clients poll `GET /jobs/{id}`; webhooks or server-sent events would push instead.
- Other users' jobs return 404, not 403, so job ids can't be probed for existence.

### 3.11 Results and errors

- Results are stored as JSON (converted with `to_jsonable_python`), capped at `QUEUE_MAX_RESULT_BYTES`. Results that can't be stored become a note; **storage problems never change the outcome**, because the task's side effects already happened.
- Large outputs belong in object storage, with a reference in the result.
- Errors keep the exception type, message and the last 4,000 characters of the traceback, all passed through redaction.
- Engine-level error types: `enqueue_failed`, `unknown_task`, `invalid_payload`, `TimeoutError` (the task's own `TimeoutError` is told apart using `asyncio.timeout(...).expired()`).

### 3.12 Bugs found while building

- **`BLOCK 0` means forever in Redis.** A "process what's there now" helper passed 0 and hung. The broker now treats 0 as non-blocking, documented, with a test.
- **Redaction gap from Brick 9:** `token=...` at the very start of a message, or right after a quote, wasn't masked, because the pattern required a delimiter before the key. A job-failure test with a secret in the exception exposed it; fixed with regression cases.
- **Settings silently ignored an unknown keyword** in a test fixture (pydantic-settings with `extra="ignore"`): the test failed for the wrong reason until the fixture passed the registry explicitly.

## 4. Architecture Decisions: Why A, Not B?

### Why build a job engine instead of using Celery or RQ?

The project's purpose is to understand and own the core mechanics: registry, lifecycle, persistence, delivery semantics. In a product team you'd compare Celery (mature, many brokers, complex), RQ (simple, Redis lists), Dramatiq, Arq (asyncio), Temporal (durable workflows) and SQS/Cloud Tasks (managed).

### Why PostgreSQL for job status instead of Redis hashes?

Durability, constraints, transactions, rich queries ("failed jobs of task X by user Y last week"), joins with users, and long retention at low cost. Redis keeps the hot path (the queue) fast; PostgreSQL keeps the truth.

### Why insert the row before publishing?

A worker must never see a job without a record, and a publish failure can be reported (and recorded as `enqueue_failed`) synchronously. The remaining gap, a crash between the writes, leaves a visible pending row rather than an invisible orphan message.

### Why not a distributed transaction (two-phase commit)?

Redis doesn't participate in XA transactions, 2PC is slow and fragile (blocking coordinator), and the outbox pattern gives the same practical guarantee with ordinary local transactions.

### Why conditional updates instead of row locks (SELECT ... FOR UPDATE)?

A single conditional `UPDATE ... RETURNING` is one round trip, holds a lock only for that statement, and expresses the rule directly ("only if still running"). Explicit locking would need a transaction spanning read and write and adds contention.

### Why validate payloads at both submission and execution?

Submission validation gives clients fast, precise errors and keeps garbage out of the database. Execution validation protects against model changes between deploys and against messages from other producers.

### Why record failures as terminal instead of retrying?

Retry policy (which errors, how often, backoff, dead-letter queue) is Brick 13. Until then a failure is recorded clearly and the message acknowledged, so it doesn't loop.

### Why skip duplicates by status instead of an idempotency table?

The job row already knows whether the job finished, so the duplicate check is free. Idempotency keys for *client* retries (submitting the same job twice) and for task side effects are Brick 15.

### Why strict priority instead of weighted fairness?

It's the simplest correct policy and easy to reason about: urgent work always goes first. Its known weakness, starvation of low priority, is documented and addressed with scheduling in Brick 14.

### Why separate streams per priority instead of a priority field?

Streams are FIFO logs; they can't pop "the highest priority" without scanning. One stream per lane makes each read O(1) and keeps each lane FIFO.

### Why UUIDv7 instead of UUIDv4 or a bigint sequence?

Time-ordered like a sequence (index locality, keyset paging) but generated without a database round trip and not enumerable. UUIDv4 scatters inserts across the index.

### Why does the gateway import task modules it never runs?

To validate payloads, enforce roles and publish schemas at submission. A larger system might split task *definitions* (names and schemas) from *implementations* so producers don't import worker dependencies.

### Why replace the raw message endpoint from Brick 10?

Two submission paths with different guarantees (one tracked, one not) would confuse clients and operators. Raw messages without a job row are now quarantined, so the job API is the only way in.

### Why require PostgreSQL for the worker CLI instead of an in-memory fallback?

Job records must be shared between the gateway and workers; an in-memory store in a separate process would silently show nothing. Failing fast with a clear message is better than a misleading demo.

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What's the difference between a task, a job and a message?

A task is code with a name and schema; a job is one requested execution of it with a payload, an id and a status; a message is the transient trigger in the queue that tells a worker to run the job.

### Q2. Why return 202 for job submission?

The work hasn't happened yet; 202 means accepted for processing. The Location header points to where the client can follow it.

### Q3. What states can a job be in?

Pending, running, completed and failed. Completed and failed are terminal. Running can be re-entered when a job is redelivered after a worker died.

### Q4. Why validate the payload with Pydantic at submission?

To reject bad input immediately with field-level errors and keep invalid jobs out of the system, instead of discovering the problem when a worker runs it.

### Q5. Why shouldn't a queue carry serialized functions?

Anyone who can write to the queue could make workers execute arbitrary code. Carry task names; workers map names to functions they registered themselves.

### Q6. What's a decorator-based registry?

A decorator that records a function in a lookup table under a name (with metadata) at import time and returns the function unchanged, so registration sits next to the code it registers.

#### Intermediate

### Q7. How do you stop two workers from both completing the same job?

Conditional updates: `UPDATE ... SET status = 'completed' WHERE id = :id AND status = 'running' RETURNING *`. Only the first matching update succeeds; the other gets no row back.

### Q8. What happens if a worker crashes after completing a job but before acknowledging the message?

The message is redelivered. The worker sees the job is already completed and just acknowledges it, so the record isn't touched again. If the crash happened mid-task instead, the task runs again, so tasks must be idempotent.

### Q9. Explain the dual-write problem in your design.

Submitting writes a row in PostgreSQL and a message in Redis, which can't be atomic. I write the row first; a failed publish marks the row `enqueue_failed` and returns 503. A crash between the writes leaves a pending row with no message, fixable with an outbox or a reconciler.

### Q10. Why did you choose row-first ordering?

So a worker never receives a job whose record doesn't exist, and every failure leaves something visible in the database rather than an untracked message.

### Q11. How does priority work?

Each queue has three Redis streams (high, normal, low). The job's priority selects the stream. Workers read high, then normal, then low without blocking, and only block (on all three) when everything is empty.

### Q12. What's the downside of strict priority?

Starvation: a constant flow of high-priority jobs means low-priority jobs never run. Weighted round robin, aging or dedicated worker pools fix it.

### Q13. Why run sync tasks in a thread?

A blocking function on the event loop freezes every other coroutine in the worker (heartbeats, other jobs later). `asyncio.to_thread` keeps the loop responsive. A timeout can stop waiting but can't kill the thread.

### Q14. Why UUIDv7 for job ids?

They sort by creation time, so pagination and "newest first" use the primary key and inserts stay at the end of the index, while still being generated without coordination and not guessable.

### Q15. How does a client find out the result?

Poll `GET /jobs/{id}` until the status is terminal; the result or error is in the response. Push alternatives are webhooks or server-sent events.

### Q16. Why return 404 rather than 403 for someone else's job?

403 would confirm the id exists. 404 reveals nothing, which prevents enumeration.

#### Advanced and system design

### Q17. How would you implement a transactional outbox here?

In the submission transaction, insert the job row and an outbox row. A relay process reads unsent outbox rows (in id order, `FOR UPDATE SKIP LOCKED` for several relays), publishes each to Redis and marks it sent. Publishing is at-least-once, and the runner already skips duplicates of finished jobs.

### Q18. How would you design job cancellation?

Add a `cancelled` state reachable from pending (and, cooperatively, from running). Workers check the status before starting and skip cancelled jobs; long tasks check a cancellation flag in their context periodically. The message is acknowledged without running (Brick 14).

### Q19. How would you support job dependencies or workflows?

Store edges between jobs; when a job completes, enqueue dependents whose prerequisites are all complete (in the same transaction as the completion, via the outbox). For complex long-running workflows, a workflow engine like Temporal persists each step's state.

### Q20. How would you scale job history storage?

Partition the `jobs` table by month on created time (UUIDv7 helps), archive or drop old partitions, keep only recent jobs in the hot table, and move analytics to a warehouse.

### Q21. How would you handle a task whose payload schema must change?

Additive changes with defaults are backward compatible. For breaking changes, register a new task version (`emails.send.v2`), keep the old one until its queue drains, then remove it. Execution-time validation catches mismatches as `invalid_payload`.

### Q22. What happens to jobs if Redis loses data?

Their rows stay `pending` (or `running`) with no message. A reconciler can find stale non-terminal jobs and re-publish them; that's why PostgreSQL is the source of truth.

### Q23. How would you prevent duplicate submissions from a client retrying a timed-out POST?

An `Idempotency-Key` header stored with a unique constraint on (user, key): a retry with the same key returns the existing job instead of creating another (Brick 15).

#### Scenario and debugging

### Q24. Jobs stay pending forever. What do you check?

Whether workers are running and reading that queue and lane (`/admin/queues`: consumers, waiting count, lag), whether messages exist at all (a pending row with no message means a lost publish), and whether high-priority load is starving the lane.

### Q25. A job shows attempts = 2. What happened?

It started once, the worker died (or was killed) mid-task, and the message was delivered again. Check the worker logs around the first start time and whether the task's side effects ran twice.

### Q26. A job failed with invalid_payload, but submission accepted it. How?

The task's model changed between submission and execution (a deploy made a field required or stricter). Version breaking changes as new task names, or migrate pending payloads.

### Q27. Clients get 503 with "recorded but could not be queued". What now?

Redis refused the publish (down or the lane full). The job exists as failed with `enqueue_failed`; the client should retry later. Check Redis health and the lane's depth.

### Q28. The worker CLI exits with "QUEUE_DATABASE_URL is not set". Why does it need the database?

Job records live in PostgreSQL and are shared with the gateway; the worker must read and update them. Point it at the same database as `GATEWAY_DATABASE_URL`.

#### Project and behavioural

### Q29. What was the most surprising bug?

A helper meant to process only what was already queued hung forever, because it passed a block time of 0 and Redis interprets `BLOCK 0` as "wait forever". The broker now maps 0 to non-blocking, with a test.

### Q30. What would you do differently with more time?

Transactional outbox, idempotency keys, cancellation, weighted priorities, split task definitions from implementations, push notifications for completion, and partitioning of job history.

### Q31. What are the known limitations?

Single sequential worker loop (Brick 12 adds fleets); no retries (13); strict priority can starve low (14); no takeover of a dead worker's messages and a pending-row gap on crash between writes (15); sync tasks can't be killed on timeout.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Task / job / message | Code / one execution with status / transient trigger |
| Source of truth | PostgreSQL job row; Redis only triggers |
| Registry | Decorator; names travel, never code |
| Payloads | Pydantic at submission and execution; 422 without values |
| Lifecycle | pending -> running -> completed / failed; running -> running on redelivery |
| Transitions | `UPDATE ... WHERE status IN (...) RETURNING` |
| Dual write | Row first; publish failure -> enqueue_failed + 503; outbox closes the gap |
| Duplicates | Terminal status -> skip and acknowledge |
| Crash mid-task | Restart with attempts + 1; tasks must be idempotent |
| Priority | Three lanes, strict order, one blocking read on all; starvation risk |
| Ids | UUIDv7: time-ordered, index-friendly, coordination-free |
| API | 202 + Location; 404 for others' jobs; keyset paging |
| Results | JSON, size-capped; storage problems don't change the outcome |
| Sync tasks | `asyncio.to_thread`; timeout can't kill the thread |
| BLOCK 0 | Means forever in Redis; treat 0 as non-blocking |
