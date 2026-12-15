"""Removes credentials from text and structured data before it is logged or stored.

The first line of defence is not logging sensitive things at all: request
bodies and headers are never logged, and paths are logged without their query
string. This module is the second line, for values that slip through anyway:
an exception message containing a connection URL, a ``details`` dict passed to
the audit log, a log call that interpolates a header.

Two mechanisms:

* **By key**: in mappings, any key that looks like a credential name
  (``password``, ``token``, ``authorization``, ``api_key``, ``secret``,
  ``cookie``...) has its value replaced, whatever the value is.
* **By pattern**: in free text, bearer tokens, JWTs, QueuingKong API keys,
  credential query parameters and passwords inside URLs are replaced.

Pattern matching can't be complete (a password is just a string), which is
why it is the backup, not the plan.
"""

import re
from collections.abc import Mapping
from typing import Any

REDACTED = "[REDACTED]"

# Substrings of key names whose values are always secret.
_SENSITIVE_KEY = re.compile(
    r"pass(word|wd|phrase)?|secret|token|authori[sz]ation|api[_-]?key|cookie|credential|private[_-]?key|session",
    re.IGNORECASE,
)
# Keys that match the pattern above but hold no secret (counts, identifiers).
_SAFE_KEYS = frozenset({"api_key_id", "actor_api_key_id", "token_id", "token_type", "expires_in"})

_TEXT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Authorization: Bearer <anything>
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]+"), r"\1 " + REDACTED),
    # A JWT anywhere (header.payload.signature, base64url, header starts with eyJ)
    (re.compile(r"\beyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]*"), REDACTED),
    # QueuingKong API keys: qk_<key id>_<secret>. The key id is not secret and helps debugging.
    (re.compile(r"\bqk_([A-Za-z0-9]+)_[A-Za-z0-9_-]+"), r"qk_\1_" + REDACTED),
    # key=value credentials: ?token=..., &api_key=..., "password=..." (at the start of
    # the text, or after a delimiter, so "monkey=banana" is left alone)
    (
        re.compile(
            r"(?i)((?:^|(?<=[?&;\s\"'(,{\[]))"
            r"(?:access_token|refresh_token|token|api_key|apikey|key|password|secret)=)(?!\[REDACTED\])[^&\s;\"',)}\]]+"
        ),
        r"\1" + REDACTED,
    ),
    # scheme://user:password@host
    (re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^:/@\s]+):[^@/\s]+@"), r"\1:" + REDACTED + "@"),
)


def is_sensitive_key(key: str) -> bool:
    return key.lower() not in _SAFE_KEYS and _SENSITIVE_KEY.search(key) is not None


def redact_text(text: str) -> str:
    for pattern, replacement in _TEXT_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def redact(value: Any, _depth: int = 0) -> Any:
    """Return a copy of ``value`` with secrets replaced (mappings, sequences, strings)."""
    if _depth > 8:  # runaway nesting: don't recurse forever, don't leak either
        return REDACTED
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, Mapping):
        return {
            key: REDACTED if isinstance(key, str) and is_sensitive_key(key) else redact(item, _depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple, set, frozenset)):
        return [redact(item, _depth + 1) for item in value]
    return value
