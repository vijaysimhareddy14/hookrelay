"""Webhook endpoints (the customer URLs we deliver to)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from anyio import to_thread
from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ..ids import new_id
from ..models import Delivery, DeliveryAttempt, Endpoint, Event, Outbox
from ..security import UnsafeURL, generate_endpoint_secret, validate_target_url
from .deps import Principal, get_session, require
from .errors import ApiError
from .events import _request_hash
from .filters import wants
from .pagination import paginate
from .schemas import (
    EndpointCreated,
    EndpointIn,
    EndpointOut,
    EndpointPatch,
    EventAccepted,
    EventIn,
    Page,
    ReplayIn,
    ReplayOut,
)

router = APIRouter(prefix="/v1/endpoints", tags=["endpoints"])


async def _get(session: AsyncSession, p: Principal, endpoint_id: str) -> Endpoint:
    ep = await session.get(Endpoint, endpoint_id)
    if ep is None or ep.tenant_id != p.tenant_id:  # never reveal other tenants' IDs
        raise ApiError(404, "not_found", "endpoint not found")
    return ep


@router.post("", response_model=EndpointCreated, status_code=201)
async def create(
    body: EndpointIn, p: Principal = Depends(require("admin")), session: AsyncSession = Depends(get_session)
) -> EndpointCreated:
    try:
        await to_thread.run_sync(validate_target_url, body.url)  # DNS lookup off the event loop
    except UnsafeURL as exc:
        raise ApiError(422, "unsafe_url", str(exc)) from exc
    ep = Endpoint(
        id=new_id("ep"),
        tenant_id=p.tenant_id,
        url=body.url,
        description=body.description,
        event_types=body.event_types,
        secret=generate_endpoint_secret(),
        enabled=True,
        consecutive_failures=0,
    )
    session.add(ep)
    await session.commit()
    return EndpointCreated(**EndpointOut.model_validate(ep).model_dump(), secret=ep.secret)


@router.get("", response_model=Page[EndpointOut])
async def list_endpoints(
    cursor: str | None = None,
    limit: int = Query(50, ge=1, le=100),
    p: Principal = Depends(require("viewer")),
    session: AsyncSession = Depends(get_session),
):
    rows, nxt = await paginate(
        session, select(Endpoint).where(Endpoint.tenant_id == p.tenant_id), Endpoint.id, cursor, limit
    )
    return Page[EndpointOut](data=[EndpointOut.model_validate(r) for r in rows], next_cursor=nxt)


@router.get("/{endpoint_id}", response_model=EndpointOut)
async def get_endpoint(
    endpoint_id: str, p: Principal = Depends(require("viewer")), session: AsyncSession = Depends(get_session)
) -> Endpoint:
    return await _get(session, p, endpoint_id)


@router.patch("/{endpoint_id}", response_model=EndpointOut)
async def patch(
    endpoint_id: str,
    body: EndpointPatch,
    p: Principal = Depends(require("admin")),
    session: AsyncSession = Depends(get_session),
) -> Endpoint:
    ep = await _get(session, p, endpoint_id)
    if body.description is not None:
        ep.description = body.description
    if body.event_types is not None:
        ep.event_types = EndpointIn(url=ep.url, event_types=body.event_types).event_types
    if body.enabled is not None:
        ep.enabled = body.enabled
        if body.enabled:  # re-enabling closes the circuit and clears the failure streak
            ep.disabled_reason, ep.consecutive_failures, ep.circuit_open_until = None, 0, None
    await session.commit()
    return ep


@router.post("/{endpoint_id}/rotate-secret", response_model=EndpointCreated)
async def rotate_secret(
    endpoint_id: str, p: Principal = Depends(require("admin")), session: AsyncSession = Depends(get_session)
) -> EndpointCreated:
    ep = await _get(session, p, endpoint_id)
    ep.previous_secret, ep.secret = ep.secret, generate_endpoint_secret()
    await session.commit()
    return EndpointCreated(**EndpointOut.model_validate(ep).model_dump(), secret=ep.secret)


@router.delete("/{endpoint_id}", status_code=204)
async def delete(
    endpoint_id: str, p: Principal = Depends(require("admin")), session: AsyncSession = Depends(get_session)
) -> None:
    await session.delete(await _get(session, p, endpoint_id))
    await session.commit()


PING_EVENT_TYPE = "hookrelay.ping"


@router.post("/{endpoint_id}/test", response_model=EventAccepted, status_code=202)
async def send_test_event(
    endpoint_id: str, p: Principal = Depends(require("admin")), session: AsyncSession = Depends(get_session)
) -> EventAccepted:
    """Send a signed `hookrelay.ping` to this endpoint only, ignoring its filters,
    so a customer can check their receiver and signature verification end to end."""
    ep = await _get(session, p, endpoint_id)
    if not ep.enabled:
        raise ApiError(409, "endpoint_disabled", "enable the endpoint before sending a test event")
    body = EventIn(event_type=PING_EVENT_TYPE, payload={"message": "Test event from HookRelay", "endpoint_id": ep.id})
    event = Event(
        id=new_id("evt"),
        tenant_id=p.tenant_id,
        event_type=body.event_type,
        payload=body.payload,
        idempotency_key=None,
        request_hash=_request_hash(body),
    )
    delivery = Delivery(
        id=new_id("dlv"),
        tenant_id=p.tenant_id,
        event_id=event.id,
        endpoint_id=ep.id,
        status="pending",
        attempts=0,
        next_attempt_at=datetime.now(UTC),
    )
    session.add(event)
    await session.flush()
    session.add(delivery)
    await session.flush()
    session.add(Outbox(delivery_id=delivery.id))
    await session.commit()
    return EventAccepted(id=event.id, deliveries=1)


@router.get("/{endpoint_id}/stats")
async def endpoint_stats(
    endpoint_id: str,
    hours: int = Query(24, ge=1, le=24 * 30),
    p: Principal = Depends(require("viewer")),
    session: AsyncSession = Depends(get_session),
) -> dict:
    """Health of one endpoint over a time window: delivery outcomes, success rate
    and response-time percentiles from the attempt log."""
    ep = await _get(session, p, endpoint_id)
    since = datetime.now(UTC) - timedelta(hours=hours)
    by_status = dict(
        (
            await session.execute(
                select(Delivery.status, func.count())
                .where(Delivery.endpoint_id == ep.id, Delivery.created_at >= since)
                .group_by(Delivery.status)
            )
        ).all()
    )
    durations = sorted(
        (
            await session.execute(
                select(DeliveryAttempt.duration_ms)
                .join(Delivery, Delivery.id == DeliveryAttempt.delivery_id)
                .where(Delivery.endpoint_id == ep.id, DeliveryAttempt.created_at >= since)
                .order_by(DeliveryAttempt.created_at.desc())
                .limit(10_000)
            )
        ).scalars()
    )

    def pct(q: float) -> float | None:
        return round(durations[min(len(durations) - 1, int(q * len(durations)))], 1) if durations else None

    done = by_status.get("succeeded", 0) + by_status.get("failed", 0)
    return {
        "endpoint_id": ep.id,
        "window_hours": hours,
        "deliveries": {s: by_status.get(s, 0) for s in ("succeeded", "failed", "pending", "delivering")},
        "success_rate": round(by_status.get("succeeded", 0) / done, 4) if done else None,
        "attempts": len(durations),
        "latency_ms": {"p50": pct(0.5), "p95": pct(0.95), "p99": pct(0.99)},
        "circuit_open": bool(ep.circuit_open_until and ep.circuit_open_until > datetime.now(UTC)),
        "consecutive_failures": ep.consecutive_failures,
    }


REPLAY_LIMIT = 5_000


@router.post("/{endpoint_id}/replay", response_model=ReplayOut)
async def replay(
    endpoint_id: str,
    body: ReplayIn,
    p: Principal = Depends(require("admin")),
    session: AsyncSession = Depends(get_session),
) -> ReplayOut:
    """Bulk recovery after a customer outage: queue a fresh delivery of every
    matching event in a time window to this endpoint, oldest first."""
    ep = await _get(session, p, endpoint_id)
    if not ep.enabled:
        raise ApiError(409, "endpoint_disabled", "enable the endpoint before replaying")
    until = body.until or datetime.now(UTC)
    if body.since >= until:
        raise ApiError(422, "invalid_window", "'since' must be earlier than 'until'")
    rows = (
        await session.execute(
            select(Event.id, Event.event_type)
            .where(Event.tenant_id == p.tenant_id, Event.created_at >= body.since, Event.created_at <= until)
            .order_by(Event.id)
            .limit(REPLAY_LIMIT + 1)
        )
    ).all()
    truncated = len(rows) > REPLAY_LIMIT
    now = datetime.now(UTC)
    deliveries = [
        Delivery(
            id=new_id("dlv"),
            tenant_id=p.tenant_id,
            event_id=eid,
            endpoint_id=ep.id,
            status="pending",
            attempts=0,
            next_attempt_at=now,
        )
        for eid, etype in rows[:REPLAY_LIMIT]
        if etype != PING_EVENT_TYPE and wants(ep.event_types, etype)
    ]
    session.add_all(deliveries)
    await session.flush()
    session.add_all([Outbox(delivery_id=d.id) for d in deliveries])
    await session.commit()
    return ReplayOut(endpoint_id=ep.id, replayed=len(deliveries), truncated=truncated)
