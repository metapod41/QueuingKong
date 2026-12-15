# Brick 13: Retry Mechanism and Dead Letter Queue
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"My job engine handles failure deliberately. When a task raises, the runner classifies the error: bad data and bugs are permanent, connection problems and timeouts are transient. Transient failures are retried with exponential backoff and jitter; the waiting job sits in a Redis sorted set scored by due time, and an atomic Lua script moves it back into its priority lane. Permanent failures, and jobs that use up their attempts, go to a dead-letter queue, which is a flag on the PostgreSQL row set in the same UPDATE that records the failure. Every attempt is kept in a history table. Administrators can requeue a job, optionally with a corrected payload, or discard it, and every action is audited."

### The 2-minute version: talk in this order

1. **Classify first:** retrying a `ValueError` three times wastes work and delays the diagnosis.
2. **Back off with jitter:** why not immediately, why not all at once.
3. **Where a retry waits:** a sorted set, not a sleeping worker and not the stream.
4. **Two systems again:** database first, then one Lua script; how a crash between them is repaired.
5. **Interruptions are not failures:** a dying worker doesn't use up retries, but a job that keeps killing workers is stopped.
6. **The DLQ is data, not a queue:** rows with a partial index; no second write to lose.
7. **Recovery:** validate, conditional update, publish; what happens when each step fails.

> **Interview tip:** Say early that retrying repeats side effects. "Retries make idempotency mandatory, not optional" shows you know the cost of the feature and not just the mechanism.

## 2. What Was Built

| Piece | Where |
|---|---|
| `RetryPolicy`, `PermanentError`, `RetryableError`, classification, backoff | `job_queue/retry.py` |
| Retry or give up; repair after a crash; interruption limit | `job_queue/runner.py` |
| `retry_later` and `promote_due` (Lua) | `job_queue/broker.py` |
| Promotion loop in every worker | `job_queue/worker.py` |
| `retrying` status, failure history, requeue, discard, DLQ queries | `job_queue/store.py`, migration 0004 |
| DLQ API and bulk requeue | `gateway/dead_letters.py` |

| Data | Place | Why there |
|---|---|---|
| Status, attempts, next attempt time | `jobs` row | Source of truth |
| Every failed attempt | `job_failures` | History survives retries and requeues |
| Dead-letter flag | `jobs.dead_lettered_at` + partial index | Atomic with the failure; SQL filters |
| Waiting retry | Sorted set `...:{queue}:delayed` | Cheap "what is due now?" |

## 3. Core Concepts

### 3.1 Transient and permanent failures

- **Transient:** the same call may work later (connection refused, timeout, HTTP 503, deadlock).
- **Permanent:** the same code on the same input gives the same error (validation, missing key, a bug).
- Unknown exceptions count as transient: retrying a few times is cheap, and losing a job that would have worked is worse.
- The task knows best, so `PermanentError` and `RetryableError` override everything.

### 3.2 Exponential backoff and jitter

- Delay before retry n: `base * factor^(n-1)`, capped. 2, 4, 8, 16... seconds.
- Exponential because the longer a dependency has been down, the less likely it is to be back in the next second.
- **Jitter** prevents a thundering herd: 1,000 jobs that failed at 12:00:00 would otherwise all return at 12:00:02.
- **Equal jitter** (half fixed, half random) guarantees a minimum pause. Full jitter (0 to the delay) spreads load better but may retry almost at once.
- `retry_after` uses the dependency's own advice instead.

### 3.3 Delayed delivery with a sorted set

- `ZADD delayed <due-ms> <message>`; due items are `ZRANGEBYSCORE delayed -inf now`.
- Promotion (find due, `XADD` to the lane, `ZREM`) is one Lua script, so it is atomic. Every worker runs it; no leader election needed.
- Times come from Redis's `TIME`, so workers' clocks don't matter.
- A waiting retry uses no worker slot. Sleeping inside the worker would: ten failing jobs with a 5-minute delay would block ten slots.

### 3.4 Keeping PostgreSQL and Redis in step

1. Commit `retrying` and the failure row to PostgreSQL.
2. One Lua script: acknowledge, delete, add to the delayed set.

If the worker dies in between, the message is still pending. On redelivery, the message's `retry` counter is lower than the job's `failures`, which tells the runner that this is the old message and the retry was never scheduled, so it schedules it now. Comparing counters works even when clocks disagree.

### 3.5 Attempts, failures and interruptions

- `attempts`: executions started. `failures`: executions that raised. The difference is interruptions (a worker died or shut down).
- Retries are limited by **failures**, so a deploy doesn't use up a job's chances.
- Interruptions have their own limit. Without it, a job that crashes its worker (out of memory, segfault) would never "fail": it would kill one worker after another forever.

### 3.6 The dead-letter queue

- It holds jobs that need a human. Without one, you either retry forever or lose the job.
- Implemented as a nullable timestamp with a partial index: entering the DLQ is part of the failure UPDATE.
- A DLQ nobody watches is a data leak with a nicer name: alert on its size and on the age of its oldest entry.
- Quarantine (Brick 10) is different: those messages never were valid jobs.

### 3.7 Manual recovery

- Requeue: validate the payload, `UPDATE ... WHERE status = 'failed'`, publish. Two admins clicking at once: one update matches.
- Fresh attempt budget; `requeues` goes up and the history keeps its round number.
- A corrected payload fixes jobs that can never succeed as submitted.
- Bulk requeue needs a filter (task or error type), so nobody replays everything by accident.

### 3.8 Bugs found while building

- **Duplicated CHECK constraint on SQLite.** The migration passed the constraints by hand because batch mode supposedly doesn't reflect them. It does, so the old status rule stayed next to the new one and rejected `retrying`. The drift test passed, because it doesn't compare CHECKs; a test that used the new status caught it.
- **NUL characters.** PostgreSQL text can't store them. An exception message containing one made the failure impossible to record, so the job stayed stuck.

## 4. Architecture Decisions: Why A, Not B?

### Why a sorted set instead of sleeping in the worker?

Sleeping holds a slot and loses the retry's timing if the worker dies. The set is durable, shared and inspectable.

### Why does every worker promote, instead of one scheduler?

The script is atomic, so running it many times is harmless, and there is no single process whose death stops all retries. The cost is one cheap script per worker per second.

### Why is the DLQ in PostgreSQL and not a Redis stream?

Moving a job to a Redis DLQ is a second write that can fail after the first. A column in the same UPDATE can't. It also can't be evicted, and "all KeyErrors of task X" is a query.

### Why record the failure before scheduling the retry?

If scheduling came first, the retry could run before the failure was recorded, and the late update would describe the wrong attempt. With the database first, a crash leaves a state the next delivery can repair.

### Why are retries on by default?

Most failures of background jobs are temporary, and the queue already delivers at least once, so tasks must tolerate a repeat anyway. Tasks that can't use `NO_RETRY`. The opposite default (Celery's) is safer for careless tasks and loses more work.

### Why a separate table for failures instead of a JSON list on the job?

Appending to JSON rewrites the whole row and grows without limit. Rows can be indexed, joined and deleted on their own.

### Why does promotion ignore the queue's length limit?

The limit protects the system from new work. A retry is work already accepted; dropping it would break the promise made with 202.

### Why not dead-letter jobs that could not be enqueued?

The client got a 503 and will probably submit again. Requeueing from the DLQ as well would run the work twice.

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What is a dead-letter queue?

A place for messages or jobs that can't be processed after the allowed attempts, kept for inspection and recovery instead of being lost or retried forever.

### Q2. Why not retry immediately?

The cause usually still exists a millisecond later, and immediate retries add load to a dependency that is already struggling.

### Q3. What is jitter for?

It spreads out retries that would otherwise happen at the same moment because the failures did.

### Q4. Which errors should not be retried?

Those that depend only on code and input: validation errors, missing records, authorization failures, bugs.

### Q5. What must be true of a task before you retry it?

It must be idempotent: running it twice has the same effect as running it once.

#### Intermediate

### Q6. How do you implement delayed jobs in Redis?

A sorted set with the due time as score, and an atomic script that moves due members into the queue.

### Q7. Two workers promote at the same moment. Can a retry be published twice?

No. Redis runs scripts one at a time; the first removes the member, the second doesn't see it.

### Q8. A worker crashes after recording a failure but before scheduling the retry. What happens?

The message was never acknowledged. When it is delivered again, its retry counter is behind the job's failure count, so the runner schedules the retry instead of running the task.

### Q9. Does a deploy use up a job's retries?

No. An interrupted execution counts as an attempt but not as a failure. Too many interruptions have their own limit.

### Q10. How is the retry limit enforced under concurrency?

The failure count is incremented in SQL inside the conditional status update, so an attempt that is no longer current updates nothing.

### Q11. What happens to a retry when its lane is full?

It is added anyway: the limit applies to new submissions only.

#### Advanced and system design

### Q12. A dependency is down for an hour and thousands of jobs are retrying. What would you add?

A circuit breaker per dependency (Brick 6): while it is open, postpone the jobs without spending attempts, or pause the queue. Retries alone would drain every job into the DLQ.

### Q13. How do retries at several layers interact?

They multiply: 3 in the HTTP client times 3 in the gateway times 3 in the queue is 27 calls. Retry at one layer, ideally the one that knows whether the operation is safe to repeat.

### Q14. How would you keep ordering with retries?

Retrying out of line breaks order. If order per key matters, block that key's partition until the job succeeds or is dead-lettered, and accept head-of-line blocking.

### Q15. How would you replay a DLQ of 100,000 jobs?

Fix the cause, try a few, then requeue in batches at a limited rate and low priority while watching the error rate, so the replay doesn't crowd out live traffic.

### Q16. How does SQS do this?

A message not deleted within its visibility timeout becomes visible again; after `maxReceiveCount` receives, the redrive policy moves it to a DLQ. Delays per message are possible, but classification and backoff are up to the consumer.

#### Scenario and debugging

### Q17. Jobs are stuck in "retrying" past their time. What do you check?

Whether any worker is running (workers promote), whether the job is in the delayed set (`/admin/queues/{queue}/delayed`), and whether the worker that handled the failure died before scheduling it.

### Q18. The DLQ suddenly fills with one error type. What do you do?

Look at `/admin/dead-letters/stats`, check what changed (deploy, dependency, data), fix it, then bulk requeue that error type.

### Q19. A job shows attempts 4 but failures 2. How?

Two executions failed and one was interrupted by a worker that died or shut down; the fourth succeeded or is running.

#### Project and behavioural

### Q20. What was the most instructive bug?

The SQLite migration that kept the old constraint. The schema check I trusted didn't compare that kind of object. Now a test writes every new value and some forbidden ones through the migrated schema.

### Q21. What are the known limitations?

Tasks must be idempotent themselves until Brick 15; a retry whose worker died before scheduling it waits for a worker with the same name; there are no alerts on DLQ size yet (Brick 17) and no automatic cleanup of old failures.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Classification | Task's word, then policy, then defaults; unknown = transient |
| Backoff | base * factor^(n-1), capped, equal jitter |
| Waiting | Sorted set by due time; Redis clock |
| Promotion | Atomic Lua; every worker; no leader |
| Order of writes | Database first, then ack + schedule in one script |
| Crash repair | Message counter behind job failures -> schedule now |
| Interruptions | Not failures; separate limit -> worker_lost |
| DLQ | Flag on the row, partial index, same UPDATE |
| Requeue | Validate, conditional update, publish; back to DLQ if that fails |
| Price of retries | Side effects repeat: idempotency is mandatory |
