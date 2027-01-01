"""v0.2 features: wildcard filters, test ping, stats, replay, retention, quotas."""

import dataclasses
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, update

from hookrelay.api import events as events_api
from hookrelay.api.filters import is_valid_filter, wants
from hookrelay.config import get_settings
from hookrelay.db import get_sessionmaker
from hookrelay.models import Event, Outbox

from .conftest import add_endpoint, run_until_idle


async def _send(client, key, event_type="order.paid", payload=None):
    r = await client.post("/v1/events", json={"event_type": event_type, "payload": payload or {}}, headers=key)
    assert r.status_code in (200, 202), r.text
    return r.json()


# --- wildcard filters -------------------------------------------------------------------
@pytest.mark.parametrize(
    "filters, event_type, expected",
    [
        (["order.*"], "order.paid", True),
        (["order.*"], "order.refund.created", True),
        (["order.*"], "orders.paid", False),  # namespace boundary respected
        (["*"], "anything", True),
        ([], "anything", True),
        (["user.created"], "user.deleted", False),
        (["user.created", "order.*"], "order.paid", True),
    ],
)
def test_wildcard_matching(filters, event_type, expected):
    assert wants(filters, event_type) is expected


def test_filter_validation():
    assert all(is_valid_filter(f) for f in ["order.*", "*", "a.b.c", "order_v2.paid"])
    assert not any(is_valid_filter(f) for f in ["bad type", "*.x", "order.", ".x", "a.*.b", "x" * 101])


async def test_wildcard_subscription_end_to_end(client, tenant, receiver):
    await add_endpoint(client, tenant["key"], receiver, "/orders", ["order.*"])
    assert (await _send(client, tenant["key"], "order.refund.created"))["deliveries"] == 1
    assert (await _send(client, tenant["key"], "user.created"))["deliveries"] == 0
    r = await client.post(
        "/v1/endpoints", json={"url": "http://x.test/h", "event_types": ["*.bad"]}, headers=tenant["key"]
    )
    assert r.status_code == 422


# --- test ping --------------------------------------------------------------------------
async def test_ping_reaches_only_that_endpoint_despite_filters(client, tenant, receiver, worker):
    ep = await add_endpoint(client, tenant["key"], receiver, "/a", ["order.*"])
    await add_endpoint(client, tenant["key"], receiver, "/b")
    r = await client.post(f"/v1/endpoints/{ep['id']}/test", headers=tenant["key"])
    assert r.status_code == 202 and r.json()["deliveries"] == 1
    await run_until_idle(worker)
    assert [x["path"] for x in receiver.received] == ["/a"]  # signed, verified by the receiver
    await client.patch(f"/v1/endpoints/{ep['id']}", json={"enabled": False}, headers=tenant["key"])
    assert (await client.post(f"/v1/endpoints/{ep['id']}/test", headers=tenant["key"])).status_code == 409


# --- stats ------------------------------------------------------------------------------
async def test_endpoint_stats(client, tenant, receiver, worker):
    ep = await add_endpoint(client, tenant["key"], receiver)
    receiver.script["/hook"] = [500, 200, 200]  # first event retries once
    for _ in range(2):
        await _send(client, tenant["key"])
    await run_until_idle(worker)
    s = (await client.get(f"/v1/endpoints/{ep['id']}/stats", headers=tenant["key"])).json()
    assert s["deliveries"]["succeeded"] == 2 and s["success_rate"] == 1.0
    assert s["attempts"] == 3 and s["latency_ms"]["p50"] is not None
    assert s["circuit_open"] is False
    empty = await add_endpoint(client, tenant["key"], receiver, "/empty")
    s2 = (await client.get(f"/v1/endpoints/{empty['id']}/stats", headers=tenant["key"])).json()
    assert s2["success_rate"] is None and s2["latency_ms"]["p50"] is None


# --- replay -----------------------------------------------------------------------------
async def test_replay_window_respects_filters_and_isolation(client, tenant, receiver, worker):
    start = datetime.now(UTC) - timedelta(seconds=1)
    await _send(client, tenant["key"], "order.paid")
    await _send(client, tenant["key"], "user.created")
    # Endpoint added after the events existed: replay backfills it.
    ep = await add_endpoint(client, tenant["key"], receiver, "/late", ["order.*"])
    r = await client.post(f"/v1/endpoints/{ep['id']}/replay", json={"since": start.isoformat()}, headers=tenant["key"])
    assert r.status_code == 200 and r.json() == {"endpoint_id": ep["id"], "replayed": 1, "truncated": False}
    await run_until_idle(worker)
    assert len(receiver.received) == 1
    bad = await client.post(
        f"/v1/endpoints/{ep['id']}/replay",
        json={"since": datetime.now(UTC).isoformat(), "until": start.isoformat()},
        headers=tenant["key"],
    )
    assert bad.status_code == 422


# --- retention --------------------------------------------------------------------------
async def test_retention_purges_only_finished_old_events(client, tenant, receiver, worker):
    await add_endpoint(client, tenant["key"], receiver)
    await _send(client, tenant["key"])
    await run_until_idle(worker)  # delivered -> finished
    pending = await _send(client, tenant["key"])  # not delivered yet -> must survive
    old = datetime.now(UTC) - timedelta(days=90)
    async with get_sessionmaker()() as s, s.begin():
        await s.execute(update(Event).values(created_at=old))
        await s.execute(update(Outbox).where(Outbox.published_at.is_not(None)).values(published_at=old))
    assert await worker.purge_expired() == {"outbox": 1, "events": 1}
    async with get_sessionmaker()() as s:
        assert list((await s.execute(select(Event.id))).scalars()) == [pending["id"]]
    assert await worker.purge_expired() == {"outbox": 0, "events": 0}  # idempotent


# --- quota ------------------------------------------------------------------------------
async def test_daily_quota(client, tenant, monkeypatch):
    monkeypatch.setattr(events_api, "get_settings", lambda: dataclasses.replace(get_settings(), daily_event_quota=2))
    first = await client.post(
        "/v1/events", json={"event_type": "a", "payload": {}}, headers={**tenant["key"], "Idempotency-Key": "k1"}
    )
    assert first.headers["X-Quota-Remaining"] == "1"
    await _send(client, tenant["key"])
    over = await client.post("/v1/events", json={"event_type": "a", "payload": {}}, headers=tenant["key"])
    assert over.status_code == 429 and over.json()["error"]["code"] == "quota_exceeded"
    assert int(over.headers["Retry-After"]) > 0 and over.headers["X-Quota-Remaining"] == "0"
    # Idempotent replays of an already-accepted event still work after the quota is used up.
    again = await client.post(
        "/v1/events", json={"event_type": "a", "payload": {}}, headers={**tenant["key"], "Idempotency-Key": "k1"}
    )
    assert again.status_code == 200
