# Brick 14: Scheduling and Priority Management
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"Jobs can run later, repeatedly, or be cancelled. Everything that waits for a time is a row in PostgreSQL, not an entry in Redis, so it survives a Redis loss and can be cancelled with one UPDATE. Stateless scheduler processes poll for due rows with FOR UPDATE SKIP LOCKED, so I can run several without electing a leader. Moving a job to Redis spans two systems, so I made the Redis step idempotent: a Lua script adds the message and a marker together, and a repeat does nothing. Recurring schedules support cron with time zones, and each one decides what happens to runs missed during an outage. Priorities share the workers by weight, so low-priority work is slow but never starves."

### The 2-minute version: talk in this order

1. **Where waiting jobs live:** PostgreSQL row with a partial index, and why not a sorted set.
2. **Two steps:** fire (schedule -> job row, one transaction) and promote (job row -> Redis message).
3. **Crash between the two systems:** idempotent publish with a marker.
4. **Several schedulers:** SKIP LOCKED instead of leader election.
5. **Time is hard:** missed runs, daylight saving, drift, overlap.
6. **Cancellation:** waiting jobs at once, running jobs cooperatively.
7. **Starvation:** strict priority versus weighted sharing.

> **Interview tip:** Bring up missed runs before you are asked. "What should happen at 9:00 if the scheduler was down until 11:00?" has no single right answer, and saying that the schedule's owner chooses shows you have thought about operations.

## 2. What Was Built

| Piece | Where |
|---|---|
| Cron parser and occurrence calculation | `job_queue/cron.py` |
| Planning: what is due, what was missed, what to create | `job_queue/schedules.py` |
| Firing schedules in one transaction | `job_queue/schedule_store.py` |
| Scheduler process: fire, promote, heartbeat | `job_queue/scheduler.py` |
| Promotion query, cancellation updates | `job_queue/store.py`, migration 0005 |
| Idempotent publish (Lua) | `job_queue/broker.py` |
| Stopping a running task | `job_queue/runner.py`, `job_queue/worker.py` |
| Weighted lanes | `LaneScheduler` in `job_queue/consumer.py` |
| HTTP API | `gateway/schedules.py`, `gateway/jobs.py` |

| New status | Meaning |
|---|---|
| `scheduled` | Waiting for its time, only in PostgreSQL |
| `cancelled` | Final; never retried |

## 3. Core Concepts

### 3.1 Delayed, scheduled, recurring

- **Delayed:** run N seconds from now. **Scheduled:** run at a moment. Both are the same thing: a job with a `scheduled_for`.
- **Recurring:** a separate row that creates one ordinary job per occurrence. Each run then has its own status, retries, result and history.

### 3.2 Fire, then promote

1. **Fire:** lock due schedules, insert the jobs, set `next_run_at`, commit. PostgreSQL only, so it is truly atomic.
2. **Promote:** lock due jobs, publish each to Redis, set `pending`, commit.

Splitting them means recurring and one-off jobs share one path into the queue, and only one place has to deal with two systems.

### 3.3 Idempotent publish

- The dangerous crash is after publishing and before the commit: the row still says `scheduled`, so the next poll publishes again.
- The Lua script does `GET marker`, `XADD`, `SET marker` as one step. The second attempt finds the marker and only the database is updated.
- The marker is deleted after the commit. If that fails too, it expires after 7 days.
- If Redis loses everything, it loses marker and message together, so publishing again is right.

### 3.4 SKIP LOCKED

- `SELECT ... FOR UPDATE` locks rows; `SKIP LOCKED` ignores rows that someone else has locked instead of waiting.
- Several schedulers run the same query and get different rows. All of them are active, so there is no failover delay.
- If a scheduler dies, its connection closes, the transaction rolls back, and the rows are free again.

### 3.5 Missed runs (misfires)

| Policy | After an outage | Good for |
|---|---|---|
| `run_once` | One run now | Syncs, reports, cleanups |
| `skip` | Nothing until the next time | Reminders, anything useless when late |
| `run_all` | One run per missed time, bounded | Hourly billing, per-period work |

- The bound matters: a schedule running every minute, down for a week, missed 10,080 runs.
- Pausing on purpose is not an outage: resuming continues from now.

### 3.6 Daylight saving time

- **Spring:** 02:30 doesn't exist. A daily job at 02:30 runs once, at 03:30.
- **Autumn:** 01:30 happens twice. A daily job at 01:30 runs once, the first time.
- `0 * * * *` means "keep going", so it runs through both changes every real hour.
- Store the time zone **name**, not an offset: 09:00 in Berlin is 08:00 UTC in winter and 07:00 in summer.
- Instants are stored in UTC; only the calculation is local.

### 3.7 Drift

"Now + interval" after each run adds every delay to the rhythm: a job every 10 minutes that starts 2 seconds late each time is 5 minutes off after 150 runs. Computing `anchor + n * interval` avoids it.

### 3.8 Cancellation

- **Not running:** one UPDATE. The message stays in Redis and is skipped when read, because the worker looks at the row first. Removing it from a stream would be a second write that could fail.
- **Running:** the request is a column. The worker polls it for the jobs it is running, then cancels the asyncio task.
- **Threads can't be killed** in Python, so sync tasks check `ctx.raise_if_cancelled()` themselves.
- The result is what happened: a task that finishes before it notices is `completed`.

### 3.9 Priority and starvation

- **Strict:** always the highest non-empty lane. Simple, and the low lane may wait forever.
- **Weighted (stride scheduling):** each lane has a position that grows by 1/weight per message; the lowest position goes next. 8/3/1 gives exactly 8, 3 and 1 of every 12.
- **Idle lanes must not save credit:** otherwise a lane that was empty for an hour would take over completely when work arrives.
- **Aging** (raise the priority of old messages) is the other common answer. Under constant overload everything gets old and the order becomes FIFO.

## 4. Architecture Decisions: Why A, Not B?

### Why PostgreSQL and not a Redis sorted set for scheduled jobs?

They may wait for months, must be listed and cancelled, and must not be lost. With the row as the only copy there is nothing to keep in step. Retry delays are short and frequent and already have the job row as a backup, so they stay in Redis.

### Why polling and not timers or LISTEN/NOTIFY?

A timer in memory dies with its process, and a notification nobody heard is gone. A poll recovers from everything by just running again. One indexed query per second is cheap; the price is up to a second of delay.

### Why no leader election?

A leader needs a lease, fencing and a failover delay. Row locks already divide the work and are released when a process dies.

### Why a separate scheduler process and not a thread in each worker?

Workers scale with load and are drained and replaced often; scheduling needs one or two small, steady processes. They also need different rights: the scheduler reads accounts to check owners.

### Why create a job per occurrence instead of running the schedule directly?

Retries, dead-lettering, priorities, cancellation and history work without any new code. A unique index on (schedule, time) makes duplicates impossible.

### Why write a cron parser?

The rule of this project is to build the core challenge. The hard part isn't parsing; it is daylight saving and bounded searching. In a product I would use a maintained library.

### Why check the owner's rights at every run?

The schedule keeps acting after the person has left. Checking only at creation would leave a disabled account running tasks forever.

### Why poll the database for cancellations and not use Pub/Sub?

Pub/Sub loses messages while a worker is reconnecting. The request is stored on the row, so the worst case is a second of delay.

### Why weighted by default?

Starvation is silent: nothing fails, jobs just never run. Strict order is one setting away for those who want it.

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. How would you implement delayed jobs?

Store the due time where it can be queried in order (an indexed column or a sorted set), poll for what is due, and move it atomically into the work queue.

### Q2. What does SKIP LOCKED do?

It makes a locking SELECT ignore rows locked by other transactions, so several consumers can take different rows from one table without waiting for each other.

### Q3. What is priority starvation?

Low-priority work never runs because higher-priority work never ends. Weighted sharing or aging prevents it.

### Q4. What is a misfire?

A scheduled time that passed without the job starting, usually because the scheduler was down or overloaded.

### Q5. Why store times in UTC?

UTC has no gaps or repeats, so instants can be compared and sorted. Local time is only needed to calculate the next occurrence and to display it.

#### Intermediate

### Q6. The scheduler crashes after publishing to Redis but before committing. What happens?

The row is still `scheduled`. The next scheduler runs the same publish, the script finds the marker and adds nothing, and the row becomes `pending`. If a worker already ran the job, the row isn't `scheduled` any more and is ignored.

### Q7. Two schedulers fire the same schedule at the same moment. Can it run twice?

No. One locks the row; the other skips it. After the commit, `next_run_at` is in the future. The unique index would reject a second job anyway.

### Q8. How do you cancel a job that a worker is about to pick up?

Both are conditional updates on the same row. If cancellation is first, the worker's update to `running` matches nothing and it skips the job. If the worker is first, the same cancel statement sees `running` and records a request instead.

### Q9. Why can't you kill a thread?

It may hold locks or have half-changed shared data; Python offers no safe way to stop one. Cooperative checks or a separate process are the alternatives.

### Q10. How does cancelling an asyncio task work?

`task.cancel()` raises `CancelledError` at its next `await`. The task may clean up in `finally` and should let the error continue.

### Q11. Why does the job's function run in its own asyncio task?

So that cancelling the job can't interrupt the code that records its outcome, and a job's cancellation can be told apart from the worker's shutdown.

### Q12. How does cron treat "0 0 13 * fri"?

When both day fields are restricted, either one is enough: every 13th and every Friday, not only Friday the 13th.

#### Advanced and system design

### Q13. How would this scale to ten million scheduled jobs?

The partial index contains only waiting rows, and only the due end of it is read, so the total matters little. The limit is the rate of due jobs: larger batches, more schedulers, then partitioning by time.

### Q14. Thousands of schedules fire at midnight. What do you do?

Spread them: add a stable per-schedule offset, derived from the id, where exact time doesn't matter. The queue absorbs the rest, and backpressure leaves jobs `scheduled` when a lane is full.

### Q15. Does this give exactly-once execution?

One message per occurrence, yes. The execution is still at least once: a worker can die after the work and before recording it. Tasks must be idempotent, and `(schedule_id, scheduled_for)` is a natural idempotency key.

### Q16. How does Kubernetes CronJob compare?

It has the same ideas: `concurrencyPolicy` (Allow, Forbid, Replace) is overlap protection, and `startingDeadlineSeconds` is the misfire grace. It starts a pod per run, so it suits fewer, heavier jobs.

### Q17. What if the schedulers' clocks disagree?

A fast clock fires early by its error; the row locks still prevent duplicates. Synchronise with NTP, or ask the database for the time.

#### Scenario and debugging

### Q18. A user says their scheduled job didn't run. What do you check?

`/admin/scheduler`: is one running, is there an overdue backlog? Then the schedule: `state`, `last_error`, `missed`, `skipped`, `next_run_at` and its time zone. Then the last job: `failed`, or `pending` because no worker is free?

### Q19. A nightly job ran twice in October. Why?

Typically the clocks went back and the job was set for a time that occurs twice, in a scheduler that doesn't handle it; or two schedulers ran without locking.

### Q20. A schedule with overlap protection has stopped creating jobs. Why?

An earlier job is still unfinished, perhaps because its worker died. `skipped` goes up at each run. Cancel or recover that job; automatic recovery is Brick 15.

#### Project and behavioural

### Q21. What was the riskiest part?

The migration. On SQLite, changing a constraint rebuilds the table, and dropping the old copy would have deleted every failure record through a cascading foreign key. The migration sets them aside and restores them, and a test migrates down and up with data in place.

### Q22. How did you test time?

The planner is a pure function that takes "now", and the scheduler takes a clock, so a year-long outage is tested in milliseconds. Daylight saving is tested with a small hand-written New York time zone, checked against the real zone data. A separate test runs real processes and kills a scheduler.

### Q23. What are the known limitations?

Precision is about a second; if no scheduler runs, scheduled work waits; weights count messages, not running time; finished jobs are not cleaned up; a dead worker's job waits for Brick 15.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Waiting jobs | PostgreSQL row + partial index; cancel is one UPDATE |
| Fire | Schedule -> job row, one transaction |
| Promote | Lock, publish once, mark pending, commit |
| Crash in between | Marker in Redis makes publishing repeatable |
| Many schedulers | FOR UPDATE SKIP LOCKED; no leader |
| Missed runs | run_once, skip or run_all (bounded) |
| One job per occurrence | Unique index (schedule_id, scheduled_for) |
| Daylight saving | Skipped time runs after the gap; repeated time runs once |
| Drift | anchor + n * interval |
| Cancel running | Column on the row; worker polls; sync tasks cooperate |
| Starvation | Stride scheduling 8/3/1; idle lanes save no credit |
| Security | Owner's account and roles checked at every run |
