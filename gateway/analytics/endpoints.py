"""Turns concrete request paths into endpoint templates for grouping.

``/api/users/42``, ``/api/users/43`` and ``/api/users/7f9c...`` are the same
endpoint. Grouping by raw path would give one row per user (unbounded
cardinality: useless statistics and a huge GROUP BY), so identifier-like
segments are replaced with ``{id}`` when the request is recorded:

    /api/users/42/orders/550e8400-e29b-41d4-a716-446655440000
    -> /api/users/{id}/orders/{id}

A segment is treated as an identifier when it is a number, a UUID, a long hex
string (hashes, object ids) or a long token mixing letters and digits. Words
such as ``orders`` or ``v2`` are kept.
"""

import re

MAX_ENDPOINT_LENGTH = 256

_ID_SEGMENT = re.compile(
    r"""
    \d+                                                     # 42
    | [0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{12}  # UUID
    | [0-9a-fA-F]{16,}                                      # hashes, Mongo ids
    | (?=[A-Za-z0-9_-]*\d)(?=[A-Za-z0-9_-]*[A-Za-z])[A-Za-z0-9_-]{20,}  # long mixed tokens (ULIDs, slugs with ids)
    """,
    re.VERBOSE,
)


def endpoint_template(path: str) -> str:
    segments = ["{id}" if _ID_SEGMENT.fullmatch(segment) else segment for segment in path.split("/")]
    template = "/".join(segments)
    return template[:MAX_ENDPOINT_LENGTH]
