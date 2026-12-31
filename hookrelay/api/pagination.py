"""Cursor pagination over time-sortable IDs: no OFFSET, stable under inserts."""

from __future__ import annotations

from sqlalchemy import Select
from sqlalchemy.ext.asyncio import AsyncSession

MAX_LIMIT = 100


async def paginate(session: AsyncSession, stmt: Select, id_col, cursor: str | None, limit: int):
    limit = max(1, min(limit, MAX_LIMIT))
    if cursor:
        stmt = stmt.where(id_col < cursor)
    rows = list((await session.execute(stmt.order_by(id_col.desc()).limit(limit + 1))).scalars())
    next_cursor = rows[limit - 1].id if len(rows) > limit else None
    return rows[:limit], next_cursor
