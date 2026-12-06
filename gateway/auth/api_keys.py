"""API key format, generation and verification.

Format: ``qk_<key_id>_<secret>``

* ``qk_`` is a recognisable prefix. Secret scanners (GitHub's, for example)
  can spot leaked keys, and humans can tell what a key is for.
* ``key_id`` (12 hex chars) is a public identifier used to look up the key
  in O(1), and to display, log and revoke it without exposing the secret.
* ``secret`` holds 256 bits from ``secrets.token_urlsafe``.

Only a SHA-256 hash of the secret is stored. A slow hash like Argon2 is not
needed here: it protects *low-entropy* human passwords against guessing,
while a 256-bit random secret cannot be brute-forced from its SHA-256
anyway. A fast hash also keeps per-request verification cheap.
"""

import hashlib
import hmac
import secrets
from dataclasses import dataclass

KEY_PREFIX = "qk_"
KEY_ID_LENGTH = 12
SECRET_BYTES = 32


@dataclass(frozen=True, slots=True)
class GeneratedKey:
    key_id: str
    plaintext: str  # returned to the caller exactly once
    secret_hash: str


def hash_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def generate_api_key() -> GeneratedKey:
    key_id = secrets.token_hex(KEY_ID_LENGTH // 2)
    secret = secrets.token_urlsafe(SECRET_BYTES)
    return GeneratedKey(key_id=key_id, plaintext=f"{KEY_PREFIX}{key_id}_{secret}", secret_hash=hash_secret(secret))


def parse_api_key(value: str) -> tuple[str, str] | None:
    """Split a presented key into (key_id, secret), or None if malformed.

    The secret may itself contain underscores (base64url alphabet), so the
    key is split by position, not by ``str.split``.
    """
    id_end = len(KEY_PREFIX) + KEY_ID_LENGTH
    if not value.startswith(KEY_PREFIX) or len(value) < id_end + 2 or value[id_end] != "_":
        return None
    key_id, secret = value[len(KEY_PREFIX) : id_end], value[id_end + 1 :]
    if not all(c in "0123456789abcdef" for c in key_id) or len(secret) > 128:
        return None
    return key_id, secret


def secret_matches(secret: str, expected_hash: str) -> bool:
    # Constant-time comparison: "==" stops at the first differing character,
    # which leaks through timing how much of a guess was correct.
    return hmac.compare_digest(hash_secret(secret), expected_hash)
