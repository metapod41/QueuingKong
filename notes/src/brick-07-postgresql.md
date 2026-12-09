# Brick 7: PostgreSQL and Database Engineering
_QueuingKong interview notes: concepts, design decisions, and questions with answers_

## 1. How to Pitch This Brick

### The 30-second version

"I moved my API gateway's state (users, roles, API keys, the service registry and API usage history) from memory into PostgreSQL, using SQLAlchemy 2's async ORM, asyncpg and Alembic migrations. Storage sits behind async repository interfaces with an in-memory and a PostgreSQL implementation, and one contract test suite runs against in-memory, SQLite and PostgreSQL. The hot path stays fast: routing never touches the database (an in-memory registry synced by a revision number), user and key lookups are cached briefly, and usage is written in background batches. Testing on real PostgreSQL found a genuine concurrency bug: under READ COMMITTED, two admins demoting each other could both succeed and leave no admin. I fixed it with ordered row locks and a fresh-snapshot recount."

### The 2-minute version: talk in this order

1. **Why:** in-memory state was lost on restart and different on every gateway instance.
2. **Schema:** a relational core with constraints, plus a JSONB document for rich route definitions; foreign keys with CASCADE versus SET NULL chosen per relationship; indexes for the queries the system actually runs.
3. **Access layer:** async engine and pool, one transaction per repository method, constraints rather than Python checks for uniqueness.
4. **Concurrency:** the READ COMMITTED bug, and lock ordering against deadlocks.
5. **Performance:** an in-memory registry with revision sync, a TTL cache for authentication, throttled `last_used_at` writes, batched usage inserts.
6. **Operations:** reviewed Alembic migrations, a drift check, a startup schema check, 503 plus readiness during outages, verified with real processes (two gateways, a restart, Postgres stopped and started).

> **Interview tip:** Database questions reward precision about *when* a check happens. "Check then insert" is a race; "insert and let the unique constraint decide" isn't. "Lock then count in the same statement" was my bug; "lock, then count in a new statement" is the fix. Say exactly which statement sees which snapshot.

## 2. What Was Built

| Table | Purpose | Key constraints |
|---|---|---|
| `users` | Accounts | PK uuid; unique username; CHECK username is lowercase |
| `user_roles` | Roles per user | PK (user_id, role); FK CASCADE; CHECK role in (admin, user) |
| `api_keys` | API keys | PK key_id; FK owner CASCADE; CHECK hash length 64; index (owner_id, created_at) |
| `service_routes` | Registry | PK name; unique prefix; JSONB definition |
| `gateway_config` | Versioned config | PK key; revision counter (`service_registry`) |
| `api_usage` | Request history | FK user/key SET NULL; CHECK status 100-599; 3 time-based indexes |

| Module | Responsibility |
|---|---|
| `database/models.py`, `types.py` | ORM models; portable UTC timestamps and JSON types |
| `database/engine.py` | Engine, pool, sessions, availability and schema-version checks |
| `database/migrations/` | Alembic environment; `0001_initial_schema` |
| `gateway/auth/repository.py` / `sql_repository.py` | Interfaces + in-memory; PostgreSQL implementations |
| `gateway/routing/store.py` | Route store and `RegistrySynchronizer` |
| `gateway/usage/recorder.py` | Batched usage recording |
| `gateway/storage.py` | Backend selection; outages mapped to 503 |

---

## 3. Core Concepts

### 3.1 Why a relational database here

- **Durability:** data must survive restarts and deploys.
- **One truth for many instances:** with in-memory state, every gateway had its own users and routes.
- **Integrity:** uniqueness, valid roles and owner/key relationships must hold *even under concurrent writes from several processes*, which constraints guarantee and application code can't.
- **Ad hoc querying:** usage analytics (Brick 9) are aggregation queries, which SQL does well.

PostgreSQL also offers JSONB (documents with indexing), transactional DDL (a failed migration rolls back completely), mature locking, and excellent tooling.

### 3.2 Schema design decisions

- **Normalised roles:** a `user_roles` join table with a composite primary key and a CHECK constraint. It's constrained, cascades with the user, and is queryable ("all admins").
- **JSON where it fits:** API-key roles are a small array that is always read with its key and never queried alone, so a JSON column is simpler.
- **The hybrid route model:** `name` and `prefix` are columns (so the database enforces uniqueness across gateway instances); the rest of the definition is JSONB, validated whole by Pydantic and read and written whole. Normalising instances, breaker settings and retry policy into tables would add joins and migrations for no query benefit.
- **ON DELETE semantics are a product decision:** deleting a user *cascades* to roles and keys (meaningless without the owner) but only *nulls* the links in `api_usage` (history must survive). No foreign key from usage to routes at all: a removed route's history is still history.
- **Constraints as the last line of defence:** lowercase usernames, known roles, a 64-character hash, valid status codes, non-negative durations. Application bugs can't write invalid rows.
- **Keys:** a random UUID for users (not guessable, generated anywhere); the natural `key_id` for API keys (already random and public); an auto-incrementing bigint for usage (compact, insertion-ordered, internal only).
- **Time:** `timestamptz` everywhere, UTC-aware in Python. A custom type makes SQLite (which returns naive datetimes) behave the same.
- **Naming conventions:** every constraint gets a deterministic name (`pk_users`, `uq_users_username`, `fk_api_keys_owner_id_users`...), so migrations can reference them identically on every database.

### 3.3 Indexing

- A B-tree index makes equality and range lookups O(log n) instead of scanning the table, but every index slows writes and uses space. **Index the queries you actually run.**
- `api_keys (owner_id, created_at)`: "list my keys, oldest first" is answered by the index alone, filtering and sorting at once.
- **Composite index order matters (leftmost prefix):** `(user_id, occurred_at)` serves "this user's requests in a time range" and "this user's requests", but not "all requests in a time range". That's why `(occurred_at)` has its own index.
- Unique constraints *are* unique indexes, so `uq_users_username` also makes login lookups fast.
- Not used yet, but worth knowing: partial indexes (`WHERE revoked_at IS NULL`), covering indexes (`INCLUDE`), and BRIN for huge append-only time series like usage.

### 3.4 SQLAlchemy 2 with asyncio

- **Core vs ORM:** Core is a SQL expression language; the ORM maps classes to tables and tracks changes (the unit of work). Both are used: ORM for entities, Core-style `update()` and `insert()` for set-based writes (revoking a key, bulk usage inserts).
- **`AsyncEngine` and `AsyncSession`** run on asyncpg without blocking the event loop.
- **Lazy loading is a trap in async:** touching an unloaded relationship would need implicit I/O, which raises `MissingGreenlet`. Relationships that are always needed use `lazy="selectin"` (one extra query loading all roles at once).
- **`expire_on_commit=False`:** attributes stay readable after commit, instead of needing a reload that async can't do implicitly.
- **Repositories return plain dataclass records, never ORM objects,** so nothing outside the repository can lazy-load, or mutate persistent state outside a transaction.
- **SQL injection:** every value goes through bound parameters, never string formatting. The one f-string SQL statement (`CREATE DATABASE` in a test helper) uses a constant name.

### 3.5 Connection pooling

Opening a PostgreSQL connection means a TCP handshake, authentication and a new backend process (several milliseconds, and real memory on the server). A pool keeps connections open and reuses them.

| Setting | Purpose |
|---|---|
| `pool_size` / `max_overflow` | Steady-state connections, plus extra ones during bursts |
| `pool_timeout` | Fail after N seconds instead of queuing forever when the pool is exhausted |
| `pool_pre_ping` | Test a connection before use, replacing ones killed by a restart or a firewall |
| `pool_recycle` | Replace connections periodically, before servers or proxies drop idle ones |
| `statement_timeout` | Server-side cap on query duration |
| `application_name` | Identifies the gateway's connections in `pg_stat_activity` |

- **Sizing:** (pool size + overflow) x gateway instances x processes must stay under PostgreSQL's `max_connections` (100 by default). A database with few cores saturates long before thousands of connections; the classic rule of thumb is roughly 2 x cores + disks.
- **PgBouncer** (transaction pooling) multiplexes many client connections onto few server connections; applications then often use `NullPool`.
- **A finding from testing:** asyncpg connections belong to the event loop that opened them. Sharing one pooled engine across loops (test clients each run their own loop) failed with "attached to a different loop". Each app gets its own engine; `null_pool=True` is now an option.

### 3.6 Transactions and isolation

- **One unit of work per repository method:** `async with sessions.begin()` commits on success and rolls back on *any* exception, so partial writes never survive.
- **Let constraints decide:** "check if the username exists, then insert" races between two gateway instances. Inserting and catching the unique-constraint violation can't race.
- **MVCC:** readers don't block writers; each statement sees a consistent snapshot.

| Isolation level | Guarantee | Cost |
|---|---|---|
| READ COMMITTED (PostgreSQL default) | Each *statement* sees data committed before *it* started | Cheapest; concurrent logic needs explicit locks |
| REPEATABLE READ | One snapshot for the whole transaction | Serialization errors on conflicting writes |
| SERIALIZABLE | Results as if transactions ran one at a time | Callers must retry on serialization failures |

### 3.7 The concurrency bug: protecting the last admin

**The invariant:** at least one active admin must always exist.

**The first implementation:** lock all active admin rows (`SELECT ... FOR UPDATE`) and count them in the same statement; if the target is the last admin, refuse.

**What the PostgreSQL test showed:** two admins (A and B) demoting each other concurrently *both succeeded*, leaving zero admins.

- Transaction 2's locking statement waits, because transaction 1 holds the row locks.
- Transaction 1 demotes A. That deletes a `user_roles` row; the locked `users` row itself doesn't change. Transaction 1 commits.
- Transaction 2 gets its locks, but under READ COMMITTED its statement still sees `user_roles` **as of when the statement started**, so it still counts A as an admin, sees 2, and proceeds.

**The fix:** lock first, then **count in a new statement**. Each statement gets a fresh snapshot, so the count sees transaction 1's committed change and refuses.

**Deadlocks:** two transactions locking the same rows in different orders can each wait for the other forever (PostgreSQL detects this and aborts one). Locking all admin rows **in a fixed order (by id)** prevents it.

**Alternatives:** SERIALIZABLE isolation (the database detects the anomaly; you retry), or a dedicated lock row or advisory lock that every admin change must take first.

The SQLite and in-memory tests couldn't reveal this; it only showed up under real PostgreSQL concurrency.

### 3.8 Migrations with Alembic

- A migration is a versioned, reviewed script that moves the schema from one revision to the next, and back (`downgrade`).
- **Autogenerate drafts; humans review.** Review of the first migration found two bugs: it referenced an application type without importing it (it would have crashed on first run), and it used `now()`, which SQLite doesn't support (`CURRENT_TIMESTAMP` works on both).
- **Migrations shouldn't import application code:** models change over time, but old migrations must keep producing the same schema. Use plain SQL types.
- **Drift check:** `alembic check` (and an automated test) confirms the migrated schema matches the models exactly.
- **A deliberate deployment step,** not something every instance races to do at startup. Gateways *verify* the schema revision instead, and refuse to start with an actionable message.
- **Zero-downtime changes:** expand/contract. Add new columns and tables in a compatible way, deploy code that writes both, backfill, switch reads, then remove the old ones in a later migration.

### 3.9 The repository pattern, finally justified

In Brick 1 I didn't add a repository *interface*, because one implementation doesn't justify an abstraction. Now there are two:

- **`Protocol` interfaces** (structural typing: no base class needed); async, because the real implementation does I/O.
- **The in-memory implementation returns copies,** like a database would. A test that mutates a returned record and expects it to stick fails here just as it would in production.
- **Contract tests:** the same test bodies run against in-memory, SQLite and PostgreSQL. Any behavioural difference between implementations is a test failure.
- **Domain errors** (`DuplicateUsernameError`, `LastAdminError`) are the same for all backends; the SQL layer translates `IntegrityError` into them.

### 3.10 Keeping the hot path off the database

| Hot-path need | Without care | Done here |
|---|---|---|
| Match a route | A query per request | In-memory registry; revision polled every 5 s; reload only on change |
| Check a JWT's user | A query per request | Per-process TTL cache (5 s), misses cached too; local invalidation on change |
| Record key usage | A write per request | `last_used_at` at most once a minute |
| Usage history | An INSERT per request | Buffered; one multi-row INSERT per batch in the background |

- **Staleness is the price:** a user disabled through gateway A is still accepted by gateway B for up to `GATEWAY_AUTH_CACHE_SECONDS`. A test shows both settings (TTL 0: immediate; TTL 60: still accepted). It's a deliberate, configurable trade-off.
- **Cache negative results:** without it, a stream of forged user ids or key ids would hit the database on every request.

### 3.11 Propagating configuration between instances

- **The revision counter:** every registry change increments `gateway_config.service_registry` *in the same transaction*. Each gateway polls the revision (one tiny query) and reloads only if it changed. Reading the revision and routes in one transaction gives a consistent snapshot.
- **Alternatives:** PostgreSQL `LISTEN/NOTIFY` (push, lower latency, but notifications are lost while disconnected, so you still need polling as a fallback), change data capture (Debezium), or a config service (etcd, Consul).
- **Seeding:** `GATEWAY_SERVICES` fills an empty registry on first start; afterwards the database wins. Concurrent first starts are safe: exactly one inserts, and the other's unique-key violation is treated as "already seeded".

### 3.12 Write-heavy data: usage history

- **Batching:** one multi-row INSERT per few seconds or per 500 rows, instead of a round trip per request.
- **Bounded buffer:** while the database is down, rows wait in memory up to a limit; beyond it the oldest are dropped and counted. Losing some analytics rows is acceptable; running out of memory is not. The trade-off is explicit: usage is best effort, at most once.
- **Shutdown flush:** buffered rows are written before the process exits (tested).
- **Privacy:** paths only (never query strings, which often carry tokens), no headers, no bodies. Verified: a request with `?token=SECRET123` left no trace in the table.
- **At scale:** partition `api_usage` by time (dropping old partitions is cheap retention), roll older data up into aggregates, or ship events to a log pipeline instead of the primary database.

### 3.13 Failure behaviour

| Situation | Response |
|---|---|
| Database unreachable, pool exhausted, statement timeout | 503 "Service temporarily unavailable", `Retry-After: 5`, details only in the log |
| Liveness (`/health`) | Stays 200: the process is fine |
| Readiness (`/health/ready`) | 503 (`database: false`): out of the load balancer |
| Recovery | Automatic; `pool_pre_ping` replaces dead connections |
| Usage records during the outage | Buffered, written after recovery |

A bug found by the manual outage test: usage history recorded these requests as **500** although clients received **503**, because the exception-to-status mapping used for recording didn't know about database errors. Now both share one list of "database unavailable" exceptions.

### 3.14 Testing databases

- **SQLite and PostgreSQL:** SQLite is fast and needs no server; PostgreSQL is the truth (row locks, isolation, real types). Contract and schema tests run on both; concurrency tests on PostgreSQL only.
- **Schemas built by the real migrations** in every test, so the migrations themselves are tested on both databases.
- **SQLite gotcha:** it ignores foreign keys (so no cascades) unless `PRAGMA foreign_keys=ON` is set on each connection. Without it, cascade tests would pass on PostgreSQL and silently test nothing on SQLite.
- **Real concurrency:** `asyncio.gather` over two repository calls with separate connections, which is what exposed the READ COMMITTED bug.
- **End to end:** two real gateway processes on one database, a restart, Postgres stopped and started, and an unmigrated database at startup.

---

## 4. Architecture Decisions: Why A, Not B?

### Why PostgreSQL instead of MongoDB or another document store?

The data is relational (users, roles, keys, ownership) with integrity rules that must hold across concurrent writers, which is exactly what constraints and transactions provide. JSONB still gives document flexibility where it fits (route definitions). Analytics are SQL aggregations.

### Why not store everything in Redis?

Redis is in memory; durability options trade performance for safety, and it has no relational constraints, joins or rich queries. It's the right home for counters and caches (Bricks 4-5), not for the system of record.

### Why the async ORM instead of raw SQL with asyncpg?

The ORM handles mapping, relationship loading and the unit of work, while still allowing explicit SQL constructs (`update`, `insert`, `with_for_update`) where they're clearer. Raw asyncpg is faster for hot paths; ours are cached, so ORM overhead is negligible.

### Why roles in a join table but API-key roles in JSON?

User roles are queried ("all active admins", with row locks) and constrained per row. API-key roles are only ever read with the key itself. Normalise what you query; embed what you always load together.

### Why a JSONB document for route definitions?

They're rich nested structures, validated as a unit by Pydantic and always read and written whole. Only name and prefix need database-level guarantees, so only they are columns. Full normalisation would add many tables and joins with no query that uses them.

### Why constraints in the database rather than validation in Python only?

Python validation can't see other processes. With several gateway instances writing concurrently, only the database can guarantee uniqueness and referential integrity. Python validation still gives friendly early errors; the database is the final word.

### Why one transaction per repository method instead of per HTTP request?

Our operations are single, self-contained units, and short transactions hold locks briefly. A per-request transaction suits handlers that make several dependent writes. It would be a natural extension (passing a session or unit-of-work object), not needed yet.

### Why SELECT FOR UPDATE with lock ordering instead of SERIALIZABLE?

It's explicit and cheap at READ COMMITTED, with no retry loop for callers. SERIALIZABLE is the more general tool (it catches anomalies you didn't think of), but every caller then has to handle serialization failures. Either is defensible; the important part is understanding the snapshot semantics.

### Why keep an in-memory registry instead of querying routes per request?

Matching a route happens on every request and must take microseconds; the database is for changes, not lookups. Polling a revision every few seconds bounds staleness at a negligible cost.

### Why poll a revision instead of LISTEN/NOTIFY?

Polling is simple and self-healing (a gateway that missed a change catches up on the next poll). NOTIFY is faster, but notifications sent while a listener is disconnected are lost, so you need polling as a fallback anyway. It's a good later optimisation.

### Why cache user lookups at all, given the staleness?

Without a cache every authenticated request costs a database round trip, and the database becomes the bottleneck and a single point of failure. A few seconds of cross-instance staleness is an acceptable, configurable price; local changes still apply immediately.

### Why batch usage writes instead of writing synchronously?

Synchronous writes would add latency and a hard database dependency to every proxied request, for data that is analytical, not transactional. Batching cuts round trips by orders of magnitude; the cost is possible loss of buffered rows in a crash.

### Why fail startup on an out-of-date schema rather than auto-migrating?

Several instances auto-migrating at once can race, and a migration is a change worth doing deliberately (reviewed, backed up, possibly expand/contract). Failing fast with "run alembic upgrade head" is safer and clearer.

### Why test on SQLite at all if production is PostgreSQL?

Speed and zero setup for most repository behaviour, so contributors can run the suite anywhere. PostgreSQL tests run whenever a server is available, and they're the ones that catch locking and isolation issues; neither alone is enough.

### Why keep in-memory storage instead of requiring a database everywhere?

Fast unit tests for the whole gateway (about 600 tests run in seconds), and a zero-dependency development mode. Settings validation forbids it in staging and production, so it can't leak into a real deployment.

---

## 5. Interview Questions and Answers

#### Fundamentals

### Q1. What does a connection pool do, and why does it matter?

It keeps database connections open and lends them to requests, avoiding a TCP handshake, authentication and a backend process for every query. It also caps concurrency against the database. Size it with the server's limits across all application instances in mind.

### Q2. What's the difference between a primary key, a unique constraint and an index?

A primary key uniquely identifies a row (unique and not null; one per table). A unique constraint enforces uniqueness on other columns, backed by a unique index. A plain index only speeds up lookups and enforces nothing.

### Q3. When would you use ON DELETE CASCADE vs SET NULL?

CASCADE when child rows are meaningless without the parent (a user's roles and keys). SET NULL when children have independent value (usage history should survive a deleted account). RESTRICT (the default) when deletion should be blocked while children exist.

### Q4. What are database migrations, and why version them?

Versioned scripts that evolve the schema step by step, reproducibly, across environments, with a recorded current revision (`alembic_version`). They make schema changes reviewable, repeatable and reversible, instead of hand-run SQL.

### Q5. What's MVCC?

Multi-version concurrency control: writers create new row versions instead of overwriting, and each transaction or statement reads a consistent snapshot. Readers don't block writers and vice versa; locks are needed only for write-write coordination.

### Q6. What's PostgreSQL's default isolation level, and what does it guarantee?

READ COMMITTED: each statement sees only data committed before that statement began. Two statements in one transaction can see different data. That's exactly why the admin count had to be a separate statement after locking.

### Q7. How do you prevent SQL injection?

Never build SQL by concatenating input; use bound parameters (SQLAlchemy does this for every value). Validate identifiers that can't be parameterised (table names) against a fixed list, and run the application with a least-privilege database role.

### Q8. Why index (owner_id, created_at) together instead of separately?

The query filters by owner and sorts by creation time. A composite index in that order returns matching rows already sorted, with no separate sort. Separate indexes would force the planner to pick one and sort.

#### Intermediate

### Q9. Why let the unique constraint detect duplicate usernames instead of checking first?

Check-then-insert races: two instances can both see "free" and both insert. The constraint makes the database the single arbiter; catching the violation and translating it into a domain error ("username taken") is both correct and simpler.

### Q10. Explain the last-admin race you found.

Two admins demote each other concurrently. Each transaction locked the admin rows and counted admins in the same statement. The second transaction waited for the lock, but its statement's snapshot predated the first transaction's commit, so it still counted two admins and both demotions went through. Locking first, then counting in a new statement (fresh snapshot), fixed it.

### Q11. How do you avoid deadlocks when locking multiple rows?

Acquire locks in a consistent global order (here: admin rows ordered by id) in every transaction that needs them. Keep transactions short, and be ready to retry if the database aborts a deadlocked transaction anyway.

### Q12. Why does async SQLAlchemy disallow lazy loading?

A lazy load does hidden I/O when an attribute is accessed; in async code that I/O must be awaited explicitly, so SQLAlchemy raises `MissingGreenlet` instead. Load what you need eagerly (`selectinload`), or return plain records, as these repositories do.

### Q13. How do several gateway instances stay in sync on routes?

Every change bumps a revision in the same transaction. Each instance polls the revision every few seconds, and when it changes, reloads all routes (in one transaction with the revision) and swaps them into its in-memory registry atomically.

### Q14. How long can a disabled user keep using a token on another instance?

Up to `GATEWAY_AUTH_CACHE_SECONDS` (default 5 s), the per-process cache TTL. On the instance that made the change it's immediate. Set the TTL to 0 for immediate effect everywhere, at the cost of a database read per request.

### Q15. Why batch usage inserts, and what can be lost?

To avoid one round trip, latency and a hard dependency per request. Records buffered at the moment of a hard crash, and records beyond the buffer limit during a long outage, are lost (counted and logged). Acceptable for analytics; not for billing (which would need durable queuing).

### Q16. What did you find when reviewing the autogenerated migration?

A reference to an application type without an import (a guaranteed crash at runtime), and `now()` defaults that only PostgreSQL understands. Autogenerate is a drafting tool; migrations must be reviewed, and they shouldn't depend on application code.

### Q17. How do you know the migrations and models agree?

`alembic check` reports no new operations against the migrated database, and a test runs the same comparison (`compare_metadata`) on SQLite and PostgreSQL after upgrading.

### Q18. What happens when the database goes down?

Requests that need it get 503 with `Retry-After` (cached authentications keep working briefly), readiness fails so load balancers stop routing to this instance, liveness stays green, usage rows are buffered, and when the database returns, pre-ping replaces dead connections and everything recovers without a restart. All of this was verified by stopping the container.

#### Advanced and system design

### Q19. How would you scale reads for this data?

Read replicas for analytics queries (with awareness of replication lag), caching for hot lookups (already in place), and connection pooling through PgBouncer. The hot path barely reads the database at all; analytics are the real read load, so replicas or a separate analytics store fit.

### Q20. How would you handle billions of usage rows?

Range-partition `api_usage` by month (fast retention by dropping partitions, smaller indexes), use BRIN indexes on time, roll up hourly aggregates, and move raw events to a columnar or log store (ClickHouse, BigQuery, object storage) for long-term analysis.

### Q21. How would you make a schema change with zero downtime?

Expand/contract: add the new column or table (nullable or with a default; avoid long table rewrites and locks), deploy code that writes both old and new, backfill in batches, switch reads, then drop the old structure in a later release. Every step must be compatible with the code versions running alongside it.

### Q22. Optimistic vs pessimistic concurrency control?

Pessimistic: lock rows before changing them (`SELECT ... FOR UPDATE`, used here); good under contention or for invariants spanning rows. Optimistic: no locks; include a version column in `UPDATE ... WHERE version = n`, and retry if no row matched. Good when conflicts are rare and transactions should never wait.

### Q23. How would you secure database credentials and access?

Inject the URL from a secret manager, rotate passwords, use TLS to the database, run the gateway as a least-privilege role (DML only; migrations with a separate role that has DDL rights), restrict network access to the database, and never log the URL. Here only host, port and database name are logged.

### Q24. When would you choose SERIALIZABLE isolation?

When correctness depends on reads that are hard to lock explicitly (invariants across many rows or predicates), and the application can retry transactions on serialization failures. It trades throughput and retry complexity for simpler reasoning.

### Q25. Why might you replace polling with LISTEN/NOTIFY, and what's the catch?

NOTIFY pushes changes within milliseconds and avoids constant polling queries. The catch: notifications aren't durable (a gateway disconnected at that moment misses them), and transaction-pooling PgBouncer doesn't support LISTEN. So you keep a slower poll as a safety net.

#### Scenario and debugging

### Q26. "Too many connections" errors after scaling to 20 gateway instances. Why?

Each instance opens up to pool_size + max_overflow (20) connections: 400 in total, beyond PostgreSQL's `max_connections`. Reduce per-instance pools, add PgBouncer, or raise `max_connections` carefully (each connection costs server memory).

### Q27. A test fails with "attached to a different loop" using asyncpg. What's happening?

A pooled asyncpg connection, created on one event loop, is being used from another (for example, separate test clients each running their own loop). Give each loop its own engine, or use `NullPool` so connections aren't reused across loops.

### Q28. After a deploy, every gateway refuses to start with "schema is at revision 0001, expected 0002". What now?

The new code expects a migration that hasn't been applied. Run `alembic upgrade head` (after review and a backup), then restart. Better: make migration a pipeline step before rolling out the code, and keep migrations backward-compatible (expand/contract) so old and new code can coexist.

### Q29. Usage analytics show a spike of 500s during a database blip, but clients reported 503s. Why?

That was this brick's bug: the status recorded for usage was derived separately from the exception handlers and didn't know database errors map to 503. Both now share one list of database-unavailable exceptions, with a regression test.

### Q30. Admin route changes on one gateway take several seconds to work on others. Is that broken?

No: other instances poll the registry revision every `GATEWAY_REGISTRY_SYNC_INTERVAL_SECONDS` (5 s by default). Lower the interval, or add LISTEN/NOTIFY for faster propagation.

#### Project and behavioural

### Q31. What was the most valuable bug you found in this brick?

The READ COMMITTED race in last-admin protection. It passed on SQLite and in memory, and only a real concurrent test on PostgreSQL exposed it. It's a textbook example of why database-specific behaviour must be tested on the real database.

### Q32. What would you do differently with more time?

Partition usage by time, add LISTEN/NOTIFY with polling as a fallback, use separate database roles for migrations and runtime, offer a per-request unit of work for multi-step handlers, keep a soft-deletion audit trail for users and keys, and add a migration-safety linter in CI.

### Q33. What are the known limitations?

Cross-instance auth staleness up to the cache TTL; best-effort usage recording (buffered rows can be lost in a crash); route sync by polling; the backend services still keep their own data in memory; no read replicas or partitioning; one database role for everything.

---

## 6. Quick Revision Cheat Sheet

| Topic | One-line answer |
|---|---|
| Why PostgreSQL | Durability, shared truth across instances, constraints, transactions, JSONB, SQL analytics |
| Roles table vs JSON | Normalise what you query (user roles); embed what you always load together (key roles) |
| Routes | Hybrid: name/prefix columns (unique), definition JSONB |
| CASCADE vs SET NULL | Children meaningless without parent vs history that must survive |
| Naming convention | Deterministic constraint names for portable migrations |
| Composite index | Leftmost prefix; (owner_id, created_at) filters and sorts |
| Pool | size + overflow, timeout, pre_ping, recycle; total across instances < max_connections |
| asyncpg | Connections belong to one event loop; NullPool or one engine per loop |
| Async ORM | No lazy loading (MissingGreenlet); selectin; return plain records |
| Unit of work | `sessions.begin()` per repository method: commit or roll back everything |
| Uniqueness | Insert and catch IntegrityError; never check-then-insert |
| READ COMMITTED | Each statement gets its own snapshot |
| The bug | Lock-and-count in one statement saw stale user_roles; lock, then count anew |
| Deadlocks | Lock rows in a fixed order (by id) |
| Alternatives | SERIALIZABLE + retry; optimistic version column; advisory lock |
| Migrations | Alembic; review autogenerate; no app imports; downgrade; drift check |
| Startup | Verify schema revision; refuse with "alembic upgrade head" |
| Zero downtime | Expand/contract |
| Repository | Protocol + in-memory (copies) + SQL; one contract suite on 3 backends |
| Hot path | In-memory registry + revision poll; TTL auth cache; throttled last_used_at |
| Staleness | Other instances see changes within the cache TTL / sync interval |
| Usage | Bounded buffer, batched INSERTs, shutdown flush, no query strings |
| Outage | 503 + Retry-After; readiness fails; liveness OK; automatic recovery |
| SQLite in tests | Fast; enable PRAGMA foreign_keys; real concurrency tests need PostgreSQL |
