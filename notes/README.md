# Interview Notes

One PDF per brick, covering the concepts it introduced, its architecture decisions ("why A, not B?"), and the interview questions it could prompt, with answers.

| Brick | Notes |
|---|---|
| 1. Project foundation | [brick-01-project-foundation.pdf](brick-01-project-foundation.pdf) |
| 2. Reverse proxy and routing | [brick-02-reverse-proxy-routing.pdf](brick-02-reverse-proxy-routing.pdf) |
| 3. Authentication and authorization | [brick-03-authentication-authorization.pdf](brick-03-authentication-authorization.pdf) |
| 4. Redis and distributed rate limiting | [brick-04-redis-rate-limiting.pdf](brick-04-redis-rate-limiting.pdf) |
| 5. Traffic management and load balancing | [brick-05-traffic-management.pdf](brick-05-traffic-management.pdf) |
| 6. Circuit breakers and fault tolerance | [brick-06-fault-tolerance.pdf](brick-06-fault-tolerance.pdf) |
| 7. PostgreSQL and database engineering | [brick-07-postgresql.pdf](brick-07-postgresql.pdf) |
| 8. Asynchronous programming and concurrency | [brick-08-concurrency.pdf](brick-08-concurrency.pdf) |
| 9. API analytics and logging | [brick-09-analytics-logging.pdf](brick-09-analytics-logging.pdf) |
| 10. Message queues and producer-consumer architecture | [brick-10-message-queues.pdf](brick-10-message-queues.pdf) |
| 11. Custom job queue engine | [brick-11-job-engine.pdf](brick-11-job-engine.pdf) |
| 12. Distributed worker architecture | [brick-12-distributed-workers.pdf](brick-12-distributed-workers.pdf) |
| 13. Retry mechanism and dead letter queue | [brick-13-retries-dlq.pdf](brick-13-retries-dlq.pdf) |
| 14. Scheduling and priority management | [brick-14-scheduling.pdf](brick-14-scheduling.pdf) |

## Editing

The PDFs are generated. Edit the Markdown sources in [`src/`](src/), then rebuild:

```bash
pip install -r requirements-dev.txt
python scripts/build_notes.py             # rebuild all notes
python scripts/build_notes.py brick-01    # rebuild one
```

The supported Markdown subset is documented at the top of [`scripts/build_notes.py`](../scripts/build_notes.py).
