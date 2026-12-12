"""QueuingKong's job queue (Brick 10 onwards).

Brick 10 provides the messaging layer: a versioned JSON message envelope, a
Redis Streams broker with consumer groups and acknowledgements, a basic
consumer loop, quarantine for malformed messages, and inspection utilities.

Named ``job_queue`` rather than ``queue``: a top-level ``queue`` package would
shadow Python's standard-library ``queue`` module.
"""
