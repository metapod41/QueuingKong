"""A minimal upstream for benchmarks (no framework overhead).

GET /work?ms=N   waits N ms without blocking (asyncio.sleep): many requests overlap.
GET /block?ms=N  waits N ms by *blocking* the event loop (time.sleep): requests
                 are served strictly one at a time. This is what one synchronous
                 call does to an async server.
GET /health      200
"""

import asyncio
import time
from urllib.parse import parse_qs

BODY = b'{"ok":true}'
HEADERS = [(b"content-type", b"application/json"), (b"content-length", str(len(BODY)).encode())]


async def app(scope, receive, send):  # noqa: ANN001, ANN201
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return
    milliseconds = int(parse_qs(scope["query_string"].decode()).get("ms", ["0"])[0])
    if scope["path"].endswith("/block"):
        time.sleep(milliseconds / 1000)
    elif milliseconds:
        await asyncio.sleep(milliseconds / 1000)
    await send({"type": "http.response.start", "status": 200, "headers": HEADERS})
    await send({"type": "http.response.body", "body": BODY})
