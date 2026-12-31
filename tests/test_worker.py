import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, update

from hookrelay.db import get_sessionmaker
from hookrelay.models import Delivery, Endpoint, Outbox
from hookrelay.queue import enqueue, get_redis

from .conftest import add_endpoint, run_until_idle


async def _send(client, key, event_type="order.paid", payload=None, **headers):
    r = await client.post(
        "/v1/events", json={"event_type": event_type, "payload": payload or {"amount": 499}}, headers={**key, **headers}
    )
    assert r.status_code in (200, 202), r.text
    return r.json()


async def _delivery(client, key, event_id):
    page = (await client.get("/v1/deliveries", params={"event_id": event_id}, headers=key)).json()
    return (await client.get(f"/v1/deliveries/{page['data'][0]['id']}", headers=key)).json()


async def test_signed_delivery_succeeds(client, tenant, receiver, worker):
    await add_endpoint(client, tenant["key"], receiver)
    ev = await _send(client, tenant["key"])
    await run_until_idle(worker)
    assert len(receiver.received) == 1  # signature verified inside the receiver
    got = receiver.received[0]
    body = json.loads(got["body"])
    assert got["id"] == ev["id"] == body["id"] and body["data"] == {"amount": 499} and body["type"] == "order.paid"
    d = await _delivery(client, tenant["key"], ev["id"])
    assert d["status"] == "succeeded" and d["attempts"] == 1 and d["attempt_log"][0]["status_code"] == 200


async def test_retries_with_backoff_then_succeeds(client, tenant, receiver, worker):
    await add_endpoint(client, tenant["key"], receiver)
    receiver.script["/hook"] = [500, 503]
    ev = await _send(client, tenant["key"])
    await run_until_idle(worker)
    d = await _delivery(client, tenant["key"], ev["id"])
    assert d["status"] == "succeeded" and d["attempts"] == 3
    assert [a["status_code"] for a in d["attempt_log"]] == [500, 503, 200]
    assert [r["attempt"] for r in receiver.received] == [1, 2, 3]
    assert len({r["id"] for r in receiver.received}) == 1  # same webhook-id on every retry -> receiver can dedupe


async def test_dead_letter_then_manual_replay(client, tenant, receiver, worker):
    ep = await add_endpoint(client, tenant["key"], receiver)
    receiver.script["/hook"] = [500, 500, 500]
    ev = await _send(client, tenant["key"])
    await run_until_idle(worker)
    dlq = (await client.get("/v1/deliveries", params={"status": "failed"}, headers=tenant["key"])).json()["data"]
    assert len(dlq) == 1 and dlq[0]["attempts"] == 3 and dlq[0]["last_status_code"] == 500
    # 3 consecutive failures also tripped the circuit breaker. Re-enabling closes it.
    r = await client.post(f"/v1/deliveries/{dlq[0]['id']}/retry", headers=tenant["key"])
    assert r.status_code == 200
    await client.patch(f"/v1/endpoints/{ep['id']}", json={"enabled": True}, headers=tenant["key"])
    await run_until_idle(worker)
    d = await _delivery(client, tenant["key"], ev["id"])
    assert d["status"] == "succeeded" and len(d["attempt_log"]) == 4
    r = await client.post(f"/v1/deliveries/{dlq[0]['id']}/retry", headers=tenant["key"])
    assert r.status_code == 409  # only failed deliveries can be replayed


async def test_circuit_breaker_stops_hammering_a_dead_endpoint(client, tenant, receiver, worker):
    ep = await add_endpoint(client, tenant["key"], receiver)
    receiver.script["/hook"] = [500] * 50
    for i in range(3):
        await _send(client, tenant["key"], payload={"i": i})
    await worker.drain()  # first attempt of each: 3 consecutive failures -> circuit opens
    state = (await client.get(f"/v1/endpoints/{ep['id']}", headers=tenant["key"])).json()
    assert state["consecutive_failures"] == 3 and state["circuit_open_until"] is not None
    before = len(receiver.received)
    await _send(client, tenant["key"], payload={"i": 99})
    await worker.drain()
    assert len(receiver.received) == before  # nothing sent while the circuit is open
    page = (await client.get("/v1/deliveries", params={"status": "pending"}, headers=tenant["key"])).json()
    assert any(d["attempts"] == 0 for d in page["data"])  # deferred without burning an attempt


async def test_410_gone_disables_endpoint(client, tenant, receiver, worker):
    ep = await add_endpoint(client, tenant["key"], receiver)
    receiver.script["/hook"] = [410]
    await _send(client, tenant["key"])
    await run_until_idle(worker)
    state = (await client.get(f"/v1/endpoints/{ep['id']}", headers=tenant["key"])).json()
    assert state["enabled"] is False and "410" in state["disabled_reason"]
    assert (await _send(client, tenant["key"]))["deliveries"] == 0  # disabled endpoints get no new deliveries


async def test_outbox_survives_queue_outage_and_duplicates_are_harmless(client, tenant, receiver, worker):
    await add_endpoint(client, tenant["key"], receiver)
    ev = await _send(client, tenant["key"])
    await get_redis().flushdb()  # the queue lost everything; the outbox in Postgres did not
    async with get_sessionmaker()() as s:
        assert (await s.execute(select(Outbox))).scalar_one().published_at is None
    await run_until_idle(worker)
    assert len(receiver.received) == 1
    d = await _delivery(client, tenant["key"], ev["id"])
    for _ in range(3):  # at-least-once queues can redeliver: processing is idempotent
        await enqueue(get_redis(), d["id"])
    await run_until_idle(worker)
    assert len(receiver.received) == 1


async def test_crashed_worker_deliveries_are_reaped(client, tenant, receiver, worker):
    await add_endpoint(client, tenant["key"], receiver)
    ev = await _send(client, tenant["key"])
    async with get_sessionmaker()() as s, s.begin():
        await s.execute(update(Outbox).values(published_at=datetime.now(UTC)))  # was published...
        await s.execute(
            update(Delivery).values(
                status="delivering",
                attempts=1,  # ...then the worker died
                updated_at=datetime.now(UTC) - timedelta(minutes=10),
            )
        )
    assert await worker.reap_stuck() == 1
    await run_until_idle(worker)
    assert (await _delivery(client, tenant["key"], ev["id"]))["status"] == "succeeded"


async def test_unsafe_target_is_dead_lettered_not_retried(client, tenant, receiver, worker, monkeypatch):
    await add_endpoint(client, tenant["key"], receiver)
    from hookrelay import worker as worker_mod

    def deny(url, allow_private=None):
        raise worker_mod.UnsafeURL("resolves to a non-public address")

    monkeypatch.setattr(worker_mod, "validate_target_url", deny)  # simulate DNS rebinding to 10.0.0.1
    ev = await _send(client, tenant["key"])
    await run_until_idle(worker)
    d = await _delivery(client, tenant["key"], ev["id"])
    assert d["status"] == "failed" and d["attempts"] == 1 and receiver.received == []


async def test_disabled_endpoint_dead_letters_pending_work(client, tenant, receiver, worker):
    ep = await add_endpoint(client, tenant["key"], receiver)
    ev = await _send(client, tenant["key"])
    async with get_sessionmaker()() as s, s.begin():
        await s.execute(update(Endpoint).where(Endpoint.id == ep["id"]).values(enabled=False))
    await run_until_idle(worker)
    d = await _delivery(client, tenant["key"], ev["id"])
    assert d["status"] == "failed" and d["last_error"] == "endpoint disabled"
