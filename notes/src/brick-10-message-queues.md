# Brick 10: Message Queues and Producer-Consumer Architecture
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I built the messaging layer of my job queue on Redis Streams. A client submits a job through the API gateway; the gateway validates it, wraps it in a versioned JSON envelope and appends it to a stream with a bounded, atomic Lua script, answering 202 Accepted. Separate consumer processes in a consumer group each receive different messages, process them in FIFO order and acknowledge them; acknowledged messages are deleted, so the stream length is the queue depth. Unacknowledged messages stay in Redis's pending entries list, so a consumer that crashes gets them again on restart: at-least-once delivery. Messages that can't be decoded are moved atomically to a quarantine stream instead of poisoning the consumer. I chose Streams after comparing Lists, Pub/Sub and sorted sets on delivery and recovery semantics."

### The 2-minute version: talk in this order

1. **Why a queue:** decouple slow or unreliable work from the request; absorb bursts; scale consumers independently.
2. **The primitive:** Lists lose messages on consumer crash, Pub/Sub keeps nothing, sorted sets are for scheduling; Streams with consumer groups give acknowledgement, a pending list, delivery counts, claim and inspection natively.
3. **Wire format:** JSON envelope with a version; tolerant reader; strict validation; why never pickle.
4. **Correctness details:** group created at id 0; bounded publish in Lua (check-then-act race); ack plus delete atomically; quarantine atomically; hash-tagged keys for Cluster.
5. **Delivery guarantees:** at-least-once, the exact failure table, why exactly-once isn't on offer, idempotency.
6. **Operations:** separate Redis with noeviction, backpressure with 503, inspection of depth, lag and pending, correlation IDs from request to job.
7. **Evidence:** tests on fakeredis and real Redis, 20 concurrent producers against a bound of 5, crash and restart redelivery, and a two-process test.

> **Interview tip:** The killer question in any queue discussion is "what happens if the consumer crashes after doing the work but before acknowledging?". Answer immediately: "it runs again; delivery is at-least-once, so handlers must be idempotent". Then explain how you'd make them idempotent (Brick 15). Candidates who claim exactly-once lose credibility.

## 2. What Was Built

| Module | Responsibility |
|---|---|
| `job_queue/messages.py` | Envelope (`Message`), `encode`, strict `decode` raising `MalformedMessage(reason)` |
| `job_queue/broker.py` | Streams broker: group setup, bounded publish, read new / own pending, ack, quarantine |
| `job_queue/consumer.py` | Sequential FIFO consumer loop, restart recovery, error backoff, correlation context |
| `job_queue/producer.py` | Queue policy (configured queues only), correlation ID capture |
| `job_queue/inspection.py` | Stats (depth, waiting, pending, consumers, lag), pending details, peek, quarantine |
| `job_queue/__main__.py` | CLI: `submit`, `consume`, `stats`, `peek`, `pending`, `malformed` |
| `gateway/queues.py` | `POST /queues/{queue}/messages`, `GET /admin/queues...` |

| Redis command | Used for |
|---|---|
| `XADD` | Append a message (inside the bounded Lua script) |
| `XGROUP CREATE ... 0 MKSTREAM` | Create the stream and consumer group |
| `XREADGROUP ... >` | New messages for this consumer (blocking) |
| `XREADGROUP ... 0` | This consumer's own unacknowledged messages |
| `XACK` + `XDEL` | Acknowledge and remove (Lua) |
| `XPENDING` | Pending messages, owner, idle time, delivery count |
| `XINFO GROUPS / CONSUMERS` | Last delivered id, consumers and their pending counts |
| `XRANGE` / `XREVRANGE` | Peek and quarantine listing |

## 3. Core Concepts

### 3.1 Producer-consumer architecture

- **Producers** create work; **consumers** do it; a **queue** sits between them.
- Benefits: the request returns fast (202 Accepted) while slow work happens later; bursts are absorbed by the queue instead of overloading workers; producers and consumers scale and deploy independently; a consumer outage delays work instead of failing requests.
- Costs: eventual completion (the client must poll or be notified), more moving parts, duplicate deliveries to handle, and the queue itself becomes critical infrastructure.
- **Point-to-point** (work queue: each message to one consumer) vs **publish-subscribe** (each message to every subscriber). This brick is point-to-point; Streams can do both (one group per subscriber).

### 3.2 Delivery semantics

| Semantics | Meaning | How |
|---|---|---|
| At-most-once | Never duplicated, may be lost | Remove on read (BRPOP), ack before processing |
| At-least-once | Never lost (while the broker is), may be duplicated | Ack after processing |
| Exactly-once | Neither | Only within one transactional system; for external side effects, at-least-once plus idempotency ("effectively once") |

Exactly-once *delivery* is impossible in general: a consumer can always crash between performing a side effect and recording that it did. Kafka's "exactly-once" covers writes back into Kafka within transactions, not emails or payments.

### 3.3 Redis primitives compared

- **List (LPUSH/BRPOP):** simple and fast, but the message leaves Redis the moment it's read. Consumer crash = message lost. At-most-once.
- **Reliable list (BLMOVE to a processing list, LREM on success):** survives crashes, but you hand-write acknowledgement, a scanner to requeue stuck items, delivery counts and visibility.
- **Pub/Sub:** fire-and-forget fan-out with no storage. A message sent while nobody listens is gone.
- **Sorted set:** ordered by score, ideal for "run at time T" (Brick 14), not a FIFO work queue by itself.
- **Stream + consumer group:** append-only log with ids; the group tracks the last delivered id; each delivered message enters the **pending entries list (PEL)** until `XACK`; the PEL records the owner, the idle time and the delivery count; `XCLAIM`/`XAUTOCLAIM` transfer ownership; `XINFO`/`XPENDING` inspect everything. That's a reliable work queue out of the box.

### 3.4 Consumer groups in detail

- A group has a **last-delivered-id**. `XREADGROUP ... >` returns entries after it and advances it: each entry goes to exactly one consumer in the group.
- Each consumer is just a name; it's created on first read.
- `XREADGROUP ... 0` (any id instead of `>`) returns that consumer's own *pending* entries instead: this is how a restarted consumer with the same name finds what it was given.
- Creating the group at id `0` (not `$`) means messages added before the group existed are still delivered; `$` would silently skip them.
- `BUSYGROUP` on create means it already exists; creation is made idempotent by ignoring it.

### 3.5 Acknowledgement and deletion

- `XACK` removes the entry from the PEL but **not from the stream**. Without deletion, a stream used as a queue grows forever.
- Here a Lua script runs `XACK` and, only if it returned 1, `XDEL`. So a duplicate ack (or an ack for a message another consumer since took over) deletes nothing.
- With one group per stream, the stream then holds exactly waiting plus in-flight messages and `XLEN` is the queue depth.
- `XADD MAXLEN` trimming would be wrong for a queue: it deletes the oldest entries whether acknowledged or not. (Redis 8.2 adds `XACKDEL` and trimming that respects acknowledgement; the Lua approach works on 7.x.)

### 3.6 Backpressure: a bounded queue

- An unbounded queue turns a consumer outage into Redis running out of memory, and then every feature using that Redis fails.
- `QUEUE_MAX_LENGTH`: publishing checks `XLEN` and appends **in one Lua script**. Separately, `XLEN` then `XADD` is a check-then-act race: 20 concurrent producers could all see 4 < 5 and all append. Tested: 20 concurrent publishes against a bound of 5, exactly 5 succeed.
- The bound counts in-flight messages too (they're still in memory).
- A full queue gives `503` with `Retry-After`, the same load-shedding idea as Brick 8.

### 3.7 Serialization and schema evolution

- JSON envelope: `id`, `task`, `payload` (object), `queue`, `created_at`, `correlation_id`, `submitted_by`, stored with a version field `v`.
- **Never pickle** untrusted data: unpickling can execute arbitrary code, so anyone who can write to Redis could run code on every worker. It also couples producers and consumers to Python and identical class definitions.
- **Tolerant reader:** consumers ignore unknown fields, so producers can add optional fields first and consumers can be upgraded later.
- **Version field:** a breaking change gets a new version; old consumers refuse it (quarantine) instead of misinterpreting it.
- msgpack or protobuf would be smaller and faster; JSON wins on debuggability (`redis-cli XRANGE` is readable) at this scale.
- Size limit (64 KiB): Redis is memory; large blobs belong in object storage with a reference in the payload.

### 3.8 Malformed (poison) messages

- A message that can never be processed, if retried, fails forever and blocks or burns a consumer: a **poison message**.
- Decoding classifies failures with reason codes: `empty_entry`, `missing_version`, `unsupported_version`, `missing_body`, `invalid_encoding`, `invalid_json`, `invalid_envelope`, `too_large`.
- The consumer **quarantines** them: one Lua script copies the original fields plus reason, consumer and time to `<queue>:malformed`, acknowledges and deletes the original. All or nothing: a crash midway can't lose the entry or leave it to poison again.
- Validation errors report field names and error types, never values (they may contain secrets).
- Different from the dead-letter queue (Brick 13): a DLQ holds *valid* jobs that kept failing after retries; quarantine holds entries that were never valid.

### 3.9 Ordering

- One consumer processing sequentially gives strict FIFO.
- Several consumers: messages *start* in order but finish in any order. Global ordering with parallelism needs partitioning by key (all messages for one account go to one stream or consumer), as Kafka does with partitions.

### 3.10 Keys and Redis Cluster

- In Redis Cluster, a Lua script may only touch keys in one hash slot.
- Keys use a hash tag: `qk:queue:{default}` and `qk:queue:{default}:malformed`. Only the part in braces is hashed, so both land in the same slot and the quarantine script stays valid.

### 3.11 Operating the queue's Redis

- **Never evict:** a cache Redis often runs `allkeys-lru`; a queue Redis must run `maxmemory-policy noeviction` (writes fail loudly instead of jobs vanishing). That's why `QUEUE_REDIS_URL` is separate from the gateway's Redis.
- **Persistence:** AOF with `appendfsync everysec` loses at most about a second of writes on a crash; `always` is safer and slower; RDB snapshots alone can lose minutes.
- **Replication** is asynchronous: a failover can lose recently acknowledged writes. `WAIT` can require replica acknowledgement for critical writes.
- **Timeouts:** blocking reads need a socket timeout longer than the block time, or every idle read looks like a failure. Producers keep short timeouts.

### 3.12 Inspection

- Depth (`XLEN`), waiting vs pending (group's pending count), consumers with pending and idle time (`XINFO CONSUMERS`), **consumer lag** as the age of the oldest undelivered message (first entry after the group's last-delivered-id), the longest-idle pending message (a stuck or slow consumer), per-message delivery counts (`XPENDING`), peek without consuming (`XRANGE`), and the quarantine.
- All from Redis's own bookkeeping: no extra writes on the hot path.

### 3.13 Correlation from request to job

The envelope stores the submitting request's correlation ID (Brick 9). The consumer processes each message under that correlation ID and a fresh request ID, so searching logs for one correlation ID shows the HTTP request and the background job together.

## 4. Architecture Decisions: Why A, Not B?

### Why Redis Streams instead of Lists?

Lists remove a message when it's read, so a consumer crash loses it, and the reliable-list workaround means hand-writing acknowledgements, requeue scanners and delivery counts. Streams provide the pending list, acknowledgement, delivery counts, claiming and inspection natively.

### Why not Pub/Sub?

It stores nothing. If no consumer is connected, or one disconnects briefly, messages are lost. It's for live notifications, not work.

### Why not RabbitMQ, Kafka or SQS?

Redis is already in the stack (rate limiting, cache), and the project's goal is to build the queue engine, not adopt one. RabbitMQ gives richer routing and per-message TTLs; Kafka gives partitioned, replayable, very high-throughput logs; SQS is managed with visibility timeouts. At larger scale or with strict durability needs, those are the right choices, and the concepts (acknowledgement, visibility, DLQ) map directly.

### Why one stream per queue and one group per stream?

Work-queue semantics: each message processed once by one of many consumers. It also makes deleting acknowledged entries safe (no other group still needs them) and keeps `XLEN` equal to the depth.

### Why delete acknowledged messages instead of keeping the stream as a log?

Memory: a queue's history isn't needed in Redis. Job history belongs in PostgreSQL (Brick 11) where it can be queried and retained cheaply.

### Why not trim with XADD MAXLEN?

It deletes the oldest entries regardless of acknowledgement, so unprocessed or in-flight messages could disappear. It's used only for the quarantine stream, where losing the oldest entries is acceptable.

### Why Lua scripts instead of MULTI/EXEC?

The publish bound needs to read `XLEN` and decide before writing; MULTI can't branch on a value read inside the transaction (WATCH-based optimistic retries could, but with retry loops under contention). Lua runs atomically on the server, can branch, and is one round trip.

### Why JSON instead of pickle or msgpack?

Pickle is a remote code execution risk and Python-only. msgpack is smaller but unreadable in `redis-cli`. JSON is safe, portable and debuggable, and fast enough at this scale.

### Why a version field and a tolerant reader?

Producers and consumers deploy separately. Ignoring unknown fields lets additive changes roll out in any order; the version lets incompatible changes be refused safely instead of misread.

### Why quarantine malformed messages instead of acknowledging and dropping them?

Silent drops hide bugs in producers and lose data. Quarantine keeps the evidence (original fields, reason, time, consumer) for inspection, bounded so it can't grow forever.

### Why not retry failed handlers in this brick?

Retries need policy (which errors, how many times, what backoff, where exhausted jobs go). That's Brick 13. Here a failure leaves the message pending, which is safe (nothing is lost) and visible (delivery count, idle time).

### Why is redelivery only to the same consumer name on restart?

That's what `XREADGROUP ... 0` gives natively and is correct for a restarting consumer. Taking over messages from a consumer that never returns needs a policy for "dead" (idle time, heartbeats) and protection against taking over work that's still running. That's leases and visibility timeouts in Brick 15.

### Why 202 Accepted instead of 201 or 200?

The request was accepted for processing that hasn't happened. 201 would claim a resource exists in its final form; 200 would imply the work is done.

### Why restrict producers to configured queue names?

Arbitrary names would let any caller create unbounded numbers of streams (memory exhaustion) and typos would create queues nobody consumes.

### Why keep the queue Redis out of the gateway's readiness check?

A queue outage only affects submission (503). Failing readiness would take the whole gateway out of the load balancer, breaking authentication, proxying and everything else for a non-core feature.

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. Why would you put a queue between an API and the work it triggers?

To respond quickly while slow or unreliable work happens later, to absorb bursts, to retry failures without the client waiting, and to scale and deploy workers independently.

### Q2. What's the difference between at-most-once, at-least-once and exactly-once?

At-most-once may lose messages but never duplicates them; at-least-once never loses them but may duplicate; exactly-once does neither, which is only achievable within one transactional system, so in practice you combine at-least-once with idempotent processing.

### Q3. What happens if a consumer crashes after processing but before acknowledging?

The message is still pending, so it's delivered again and processed twice. That's inherent to at-least-once; the handler must be idempotent.

### Q4. What is a consumer group in Redis Streams?

A named cursor over a stream shared by several consumers: each new entry is delivered to one consumer, and delivered-but-unacknowledged entries are tracked in a pending entries list with owner, idle time and delivery count.

### Q5. What is a poison message?

One that fails every time it's processed (malformed, or triggering a bug). Retried naively, it blocks a consumer or loops forever. It must be detected and isolated: quarantine for undecodable messages, a dead-letter queue after limited retries for valid ones.

### Q6. Why is pickle dangerous for queue messages?

Unpickling can execute arbitrary code, so anyone able to write to the queue can run code on every consumer. Use a data-only format like JSON.

### Q7. What does XACK do, and what doesn't it do?

It removes the entry from the group's pending list. It doesn't delete the entry from the stream; that needs `XDEL` (or trimming).

#### Intermediate

### Q8. Why create the consumer group at id 0 instead of $?

`$` means "only entries added from now on", so messages published before the group existed would never be delivered. `0` delivers everything already in the stream.

### Q9. How do you bound a Redis Streams queue safely?

Check the length and append in one Lua script, so concurrent producers can't all pass the check. Count in-flight messages too, and return a clear "full" error that maps to 503 with Retry-After.

### Q10. Why not use XADD MAXLEN to bound the queue?

Trimming removes the oldest entries regardless of whether they've been processed, so it would silently drop work. It's fine for logs and the quarantine, not for a work queue.

### Q11. How does a restarted consumer get back the messages it had received?

It reads with `XREADGROUP GROUP g <its name> STREAMS key 0`, which returns its own pending entries, processes them, then switches to `>` for new ones. It must reuse the same consumer name.

### Q12. What happens to entries deleted while they were still pending?

They stay in the PEL, and `XREADGROUP ... 0` returns them with no fields. The consumer here acknowledges them to clean up.

### Q13. How do you keep ordering with multiple consumers?

You can't globally; messages start in order but finish in any order. Partition by key (one stream or one consumer per key) for per-key order, or use a single consumer.

### Q14. How do you measure consumer lag?

The age of the oldest message not yet delivered (the first entry after the group's last-delivered-id), plus the count of waiting messages. Rising lag means consumers can't keep up.

### Q15. How would you detect a stuck consumer?

A pending message with a growing idle time and a consumer whose idle time keeps rising (`XPENDING`, `XINFO CONSUMERS`). Recovery by claiming idle messages is Brick 15.

### Q16. Why are the keys written as qk:queue:{default}?

The braces form a hash tag: only `default` is hashed, so the queue stream and its quarantine stream are in the same Redis Cluster slot, which multi-key Lua scripts require.

### Q17. How does a job's processing get linked to the HTTP request that created it?

The envelope carries the request's correlation ID; the consumer binds it (with a new request ID) while handling the message, so both appear under one correlation ID in the logs.

#### Advanced and system design

### Q18. How would you scale this to very high throughput?

More consumers per group (horizontal), batching reads and acknowledgements, sharding a queue across several streams (and Redis nodes) by key, keeping messages small, and moving to Kafka when replay, retention and partition-level ordering matter at very high volume.

### Q19. How would you implement visibility timeouts with Streams?

Periodically `XAUTOCLAIM` entries whose idle time exceeds the timeout, transferring them to a live consumer. Combined with heartbeats or leases so a slow-but-alive consumer isn't robbed of work it's still doing (Brick 15).

### Q20. How would you implement delayed jobs?

A sorted set scored by due time; a scheduler atomically moves due entries into the stream (Lua: `ZRANGEBYSCORE` + `XADD` + `ZREM`). Streams stay the single delivery mechanism (Brick 14).

### Q21. How durable is a Redis-backed queue?

As durable as its persistence: AOF `everysec` can lose about a second of writes on a crash, asynchronous replication can lose recent writes on failover, and eviction must be disabled. For stricter needs: `appendfsync always`, `WAIT` for replicas, or a broker designed for durability.

### Q22. Fan-out with Streams: how?

One consumer group per subscriber (for example "emails" and "analytics"), each with its own cursor and PEL. Then entries can only be deleted once every group has acknowledged them, so you'd trim by the slowest group instead of deleting on ack.

### Q23. Push vs pull consumption?

Pull (consumers ask, as here with `XREADGROUP BLOCK`) gives natural backpressure: consumers take only what they can handle. Push (broker sends) needs prefetch limits and flow control to avoid overwhelming slow consumers.

### Q24. How would you make handlers idempotent?

Give each job an idempotency key, record completion in the same transaction as the side effect (or check before acting), use upserts and conditional updates, and pass idempotency keys to external APIs that support them (Brick 15).

#### Scenario and debugging

### Q25. The queue keeps growing. What do you check?

Consumer count and health (`XINFO CONSUMERS`), lag and processing rate, handler errors (pending entries with high delivery counts), and whether consumers are blocked on a slow dependency. Then add consumers, fix the failing handler, or shed load at the producer.

### Q26. Clients get 503 "queue is full". What does it mean and what do you do?

The queue reached `QUEUE_MAX_LENGTH`: consumers aren't keeping up or are down. Check consumer health and lag; scale consumers. Raising the limit only buys time and memory.

### Q27. One message keeps failing and its delivery count climbs on every restart. Why, and what's the fix?

The handler fails on it deterministically and it stays pending. Brick 10 leaves it visible; Brick 13 adds bounded retries and moves it to a dead-letter queue after the limit.

### Q28. A consumer logs "Quarantined malformed message". What happened?

Something wrote an entry that doesn't decode (wrong version, bad JSON, invalid envelope). `GET /admin/queues/{queue}/malformed` shows the reason, the original fields and the time. Fix the producer; the quarantine keeps the evidence.

### Q29. Consumers log Redis timeout errors every few seconds while idle. Why?

The client's socket timeout is shorter than the blocking read time, so every idle `XREADGROUP BLOCK` times out client-side. The consumer client's timeout must exceed the block time (it does here: the block time is added).

### Q30. After a Redis failover, a few submitted jobs never ran. How?

Replication is asynchronous: writes acknowledged by the old primary hadn't reached the replica. Use `WAIT` for critical submissions, accept the small window, or keep an authoritative job record in PostgreSQL (Brick 11) and reconcile.

#### Project and behavioural

### Q31. What was the subtlest bug in this brick?

Pydantic's `pattern` constraint searches rather than full-matching, so an unanchored task-name pattern accepted "Bad Task!" because "ad" matched. A parametrized malformed-message test caught it; the patterns are now anchored, and I checked the rest of the codebase for the same mistake.

### Q32. What would you do differently with more time?

Concurrent consumers (Brick 12), retries and DLQ (13), delayed jobs (14), idle-message claiming and idempotency (15), plus metrics for depth, lag and throughput, and a load test of the broker.

### Q33. What are the known limitations?

At-least-once only; failed messages stay pending until the same consumer restarts; no takeover of dead consumers' messages yet; ordering only per consumer; durability bounded by Redis persistence settings; raw message submission rather than a typed job API (Brick 11).

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Why a queue | Fast responses, burst absorption, independent scaling, retries |
| Delivery | At-least-once; ack after processing; idempotent handlers |
| Exactly-once | Not for external side effects; at-least-once + idempotency |
| Lists | Lost on consumer crash; reliable variant is hand-built |
| Pub/Sub | No storage; notifications only |
| Sorted sets | Scheduling by time (Brick 14) |
| Streams + groups | PEL, XACK, delivery counts, XCLAIM, XINFO: reliable work queue |
| Group start | id 0, not $, with MKSTREAM |
| Ack | XACK + XDEL in Lua; XLEN = depth |
| Bound | XLEN check + XADD in Lua; 503 Retry-After |
| MAXLEN | Never on a work queue; fine for quarantine |
| Restart | XREADGROUP ... 0 with the same consumer name |
| Poison | Quarantine with reason, atomically; never retry |
| Format | Versioned JSON, tolerant reader, no pickle, size limit |
| Cluster | Hash tags keep related keys in one slot |
| Ops | noeviction, AOF, replica lag, socket timeout > block |
| Lag | Age of the oldest undelivered message |
| Ordering | FIFO per consumer; partition by key for more |
