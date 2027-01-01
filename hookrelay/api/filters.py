"""Event-type subscription filters.

An endpoint subscribes to a list of patterns:
    "order.paid"   exact type
    "order.*"      every type under the "order." namespace (order.paid, order.refund.created, ...)
    "*"            everything
An empty list also means everything.
"""

from __future__ import annotations

import re

FILTER_PATTERN = re.compile(r"^(\*|[a-zA-Z0-9_\-]+(\.[a-zA-Z0-9_\-]+)*(\.\*)?)$")


def is_valid_filter(pattern: str) -> bool:
    return len(pattern) <= 100 and bool(FILTER_PATTERN.match(pattern))


def matches(pattern: str, event_type: str) -> bool:
    if pattern == "*":
        return True
    if pattern.endswith(".*"):
        return event_type.startswith(pattern[:-1])  # keeps the dot: "order." never matches "orders.x"
    return pattern == event_type


def wants(filters: list[str], event_type: str) -> bool:
    return not filters or any(matches(p, event_type) for p in filters)
