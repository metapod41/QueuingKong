"""Stop working on requests whose client has gone away.

While the gateway waits for an upstream's response headers (possibly through
retries and backoff), the client may give up: it times out, the user closes
the tab, a load balancer drops the connection. Without intervention the
upstream call carries on to completion, holding an upstream connection, an
instance lease and possibly a circuit-breaker probe, all for an answer
nobody will read.

``race_disconnect`` runs the work alongside a watcher that listens on the
ASGI ``receive`` channel. Once the request body has been read, the next
message the server sends on that channel is ``http.disconnect``, and only
when the client really leaves. Whichever finishes first wins; if it's the
disconnect, the work is cancelled. ``CancelledError`` then unwinds through
httpx (closing the upstream connection) and through every ``finally``,
releasing leases and permits.

The disconnect is reported with status 499 (nginx's "client closed request"),
so usage history shows it as the client's choice, not a server error.
"""

import asyncio
import contextlib
from collections.abc import Awaitable
from typing import TypeVar

from starlette.types import Receive

T = TypeVar("T")

CLIENT_CLOSED_REQUEST = 499


class ClientDisconnected(Exception):
    status_code = CLIENT_CLOSED_REQUEST


async def wait_for_disconnect(receive: Receive) -> None:
    while True:
        message = await receive()
        if message["type"] == "http.disconnect":
            return


async def race_disconnect(work: Awaitable[T], receive: Receive) -> T:
    """Await ``work``; cancel it and raise ClientDisconnected if the client leaves first.

    The request body must already have been read: the watcher consumes
    messages from ``receive``.
    """
    task = asyncio.ensure_future(work)
    watcher = asyncio.ensure_future(wait_for_disconnect(receive))
    try:
        done, _ = await asyncio.wait({task, watcher}, return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            return task.result()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task  # let it unwind: finally blocks release leases, httpx closes the connection
        raise ClientDisconnected()
    finally:
        # Also runs if *we* are cancelled (e.g. server shutdown): never leak either task.
        for pending in (task, watcher):
            if not pending.done():
                pending.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.gather(task, watcher, return_exceptions=True)
