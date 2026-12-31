"""Time-sortable, prefixed IDs (ULID layout: 48-bit ms timestamp + 80 random bits).

Sortable IDs make cursor pagination a single indexed range scan:
`WHERE id < :cursor ORDER BY id DESC LIMIT n`, with no OFFSET.
"""

from __future__ import annotations

import os
import time

_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"  # Crockford base32


def _b32(value: int, length: int) -> str:
    out = []
    for _ in range(length):
        value, r = divmod(value, 32)
        out.append(_ALPHABET[r])
    return "".join(reversed(out))


def new_id(prefix: str) -> str:
    ms = int(time.time() * 1000)
    rand = int.from_bytes(os.urandom(10), "big")
    return f"{prefix}_{_b32(ms, 10)}{_b32(rand, 16)}"
