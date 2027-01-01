"""Event ingestion (idempotent, transactional outbox) and delivery inspection."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Header, Query, Response
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import get_settings
from ..ids import new_id
from ..models import Delivery, DeliveryAttempt, Endpoint, Event, Outbox
from ..observability import EVENTS_INGESTED
from ..queue import get_redis
from ..ratelimit import DailyQuota
from .deps import Principal, get_session, rate_limited, require
from .errors import ApiError
from .filters import wants
from .pagination import paginate
from .schemas import AttemptOut, DeliveryDetail, DeliveryOut, EventAccepted, EventIn, EventOut, Page

router = APIRouter(prefix="/v1", tags=["events"])


def _request_hash(body: EventIn) -> str:
    canonical = json.dumps({"t": body.event_type, "p": body.payload}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def _replay(session: AsyncSession, p: Principal, key: str, req_hash: str, response: Response):
    existing = (
        await session.execute(select(Event).where(Event.tenant_id == p.tenant_id, Event.idempotency_key == key))
    ).scalar_one_or_none()
    if existing is None:
        return None
    if existing.request_hash != req_hash:
        raise ApiError(
            422, "idempotency_conflict", "this Idempotency-Key was already used with a different request body"
        )
    n = await session.scalar(select(func.count()).select_from(Delivery).where(Delivery.event_id == existing.id))
    response.status_code = 200
    response.headers["Idempotent-Replayed"] = "true"
    EVENTS_INGESTED.labels("replayed").inc()
    return EventAccepted(id=existing.id, deliveries=n or 0, idempotent_replay=True)


async def _enforce_quota(p: Principal, response: Response) -> None:
    limit = get_settings().daily_event_quota
    if limit <= 0:
        return
    q = await DailyQuota(get_redis(), limit).consume(p.tenant_id)
    headers = {"X-Quota-Limit": str(q.limit), "X-Quota-Remaining": str(max(0, q.limit - q.used))}
    if not q.allowed:
        EVENTS_INGESTED.labels("quota_exceeded").inc()
        raise ApiError(
            429,
            "quota_exceeded",
            f"daily event quota of {q.limit} reached; resets at 00:00 UTC",
            {**headers, "Retry-After": str(q.resets_in_s)},
        )
    response.headers.update(headers)


@router.post("/events", response_model=EventAccepted, status_code=202)
async def ingest(
    body: EventIn,
    response: Response,
    idempotency_key: str | None = Header(None, alias="Idempotency-Key", max_length=200),
    p: Principal = Depends(rate_limited),
    session: AsyncSession = Depends(get_session),
):
    if len(json.dumps(body.payload)) > get_settings().max_payload_bytes:
        raise ApiError(413, "payload_too_large", "payload exceeds the size limit")
    req_hash = _request_hash(body)
    if idempotency_key and (replay := await _replay(session, p, idempotency_key, req_hash, response)):
        return replay  # replays don't count against the quota
    await _enforce_quota(p, response)

    event = Event(
        id=new_id("evt"),
        tenant_id=p.tenant_id,
        event_type=body.event_type,
        payload=body.payload,
        idempotency_key=idempotency_key,
        request_hash=req_hash,
    )
    now = datetime.now(UTC)
    n = 0
    try:
        # Insert the event first: a duplicate Idempotency-Key fails right here, on the
        # unique constraint, before any deliveries are created.
        session.add(event)
        await session.flush()
        endpoints = list(
            (
                await session.execute(
                    select(Endpoint).where(Endpoint.tenant_id == p.tenant_id, Endpoint.enabled.is_(True))
                )
            ).scalars()
        )
        deliveries = [
            Delivery(
                id=new_id("dlv"),
                tenant_id=p.tenant_id,
                event_id=event.id,
                endpoint_id=ep.id,
                status="pending",
                attempts=0,
                next_attempt_at=now,
            )
            for ep in endpoints
            if wants(ep.event_types, body.event_type)
        ]
        session.add_all(deliveries)
        await session.flush()  # deliveries must exist before their outbox rows (FK)
        session.add_all([Outbox(delivery_id=d.id) for d in deliveries])
        n = len(deliveries)
        await session.commit()  # event + deliveries + outbox: one atomic transaction
    except IntegrityError:
        # Two concurrent requests with the same Idempotency-Key: the unique
        # constraint lets exactly one win; the loser returns the winner's result.
        await session.rollback()
        if idempotency_key and (replay := await _replay(session, p, idempotency_key, req_hash, response)):
            return replay
        raise
    EVENTS_INGESTED.labels("accepted").inc()
    return EventAccepted(id=event.id, deliveries=n)


@router.get("/events", response_model=Page[EventOut])
async def list_events(
    cursor: str | None = None,
    limit: int = Query(50, ge=1, le=100),
    event_type: str | None = None,
    p: Principal = Depends(require("viewer")),
    session: AsyncSession = Depends(get_session),
):
    stmt = select(Event).where(Event.tenant_id == p.tenant_id)
    if event_type:
        stmt = stmt.where(Event.event_type == event_type)
    rows, nxt = await paginate(session, stmt, Event.id, cursor, limit)
    return Page[EventOut](data=[EventOut.model_validate(r) for r in rows], next_cursor=nxt)


@router.get("/events/{event_id}", response_model=EventOut)
async def get_event(
    event_id: str, p: Principal = Depends(require("viewer")), session: AsyncSession = Depends(get_session)
) -> Event:
    ev = await session.get(Event, event_id)
    if ev is None or ev.tenant_id != p.tenant_id:
        raise ApiError(404, "not_found", "event not found")
    return ev


@router.get("/deliveries", response_model=Page[DeliveryOut], tags=["deliveries"])
async def list_deliveries(
    status: str | None = Query(None, pattern="^(pending|delivering|succeeded|failed)$"),
    event_id: str | None = None,
    cursor: str | None = None,
    limit: int = Query(50, ge=1, le=100),
    p: Principal = Depends(require("viewer")),
    session: AsyncSession = Depends(get_session),
):
    """`?status=failed` is the dead letter queue."""
    stmt = select(Delivery).where(Delivery.tenant_id == p.tenant_id)
    if status:
        stmt = stmt.where(Delivery.status == status)
    if event_id:
        stmt = stmt.where(Delivery.event_id == event_id)
    rows, nxt = await paginate(session, stmt, Delivery.id, cursor, limit)
    return Page[DeliveryOut](data=[DeliveryOut.model_validate(r) for r in rows], next_cursor=nxt)


async def _delivery(session: AsyncSession, p: Principal, delivery_id: str) -> Delivery:
    d = await session.get(Delivery, delivery_id)
    if d is None or d.tenant_id != p.tenant_id:
        raise ApiError(404, "not_found", "delivery not found")
    return d


@router.get("/deliveries/{delivery_id}", response_model=DeliveryDetail, tags=["deliveries"])
async def get_delivery(
    delivery_id: str, p: Principal = Depends(require("viewer")), session: AsyncSession = Depends(get_session)
) -> DeliveryDetail:
    d = await _delivery(session, p, delivery_id)
    attempts = (
        await session.execute(
            select(DeliveryAttempt).where(DeliveryAttempt.delivery_id == d.id).order_by(DeliveryAttempt.attempt_no)
        )
    ).scalars()
    return DeliveryDetail(
        **DeliveryOut.model_validate(d).model_dump(), attempt_log=[AttemptOut.model_validate(a) for a in attempts]
    )


@router.post("/deliveries/{delivery_id}/retry", response_model=DeliveryOut, tags=["deliveries"])
async def retry(
    delivery_id: str, p: Principal = Depends(require("admin")), session: AsyncSession = Depends(get_session)
) -> Delivery:
    """Replay a dead-lettered delivery with a fresh retry budget."""
    d = await _delivery(session, p, delivery_id)
    if d.status != "failed":
        raise ApiError(409, "not_retryable", f"only failed deliveries can be retried (status is {d.status})")
    ep = await session.get(Endpoint, d.endpoint_id)
    if ep is None or not ep.enabled:
        raise ApiError(409, "endpoint_disabled", "re-enable the endpoint before retrying")
    d.status, d.attempts, d.next_attempt_at, d.last_error = "pending", 0, datetime.now(UTC), None
    session.add(Outbox(delivery_id=d.id))
    await session.commit()
    return d
