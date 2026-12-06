"""Password hashing with Argon2id, kept off the event loop.

Argon2id is deliberately slow (about 80 ms) and memory-hard (64 MiB per hash
with the recommended parameters), so stolen hashes are expensive to crack on
GPUs. Two consequences for an async server:

* A hash computed inside an ``async def`` would freeze every request on the
  worker for its whole duration, so hashing runs in a worker thread
  (argon2-cffi releases the GIL, so threads really run in parallel).
* Each concurrent hash costs 64 MiB, so a login flood could exhaust memory.
  A dedicated ``CapacityLimiter`` bounds how many hashes run at once.
"""

import anyio
from anyio.to_thread import run_sync
from pwdlib import PasswordHash
from pwdlib.exceptions import UnknownHashError
from pwdlib.hashers.argon2 import Argon2Hasher

DEFAULT_MAX_CONCURRENT_HASHES = 4


class PasswordService:
    def __init__(
        self,
        hasher: Argon2Hasher | None = None,
        max_concurrent_hashes: int = DEFAULT_MAX_CONCURRENT_HASHES,
    ) -> None:
        self._hash = PasswordHash((hasher or Argon2Hasher(),))
        self._limiter = anyio.CapacityLimiter(max_concurrent_hashes)
        # Verifying against this when a username does not exist makes "unknown
        # user" take as long as "wrong password", so response timing does not
        # reveal which usernames are registered.
        self._dummy_hash = self._hash.hash("dummy-password-for-timing-equalisation")

    async def hash(self, password: str) -> str:
        return await run_sync(self._hash.hash, password, limiter=self._limiter)

    async def verify(self, password: str, password_hash: str | None) -> bool:
        target = password_hash or self._dummy_hash
        try:
            matched = await run_sync(self._hash.verify, password, target, limiter=self._limiter)
        except UnknownHashError:
            return False
        return matched and password_hash is not None
