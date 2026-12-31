import asyncio

from sqlalchemy import func, select

from hookrelay.db import get_sessionmaker
from hookrelay.models import Delivery, Event, Outbox

from .conftest import add_endpoint, api_key, signup


# --- auth ----------------------------------------------------------------------------
async def test_signup_login_refresh(client):
    await signup(client)
    bad = await client.post("/v1/auth/login", json={"email": "owner@acme-example.com", "password": "nope"})
    unknown = await client.post("/v1/auth/login", json={"email": "ghost@acme-example.com", "password": "nope"})
    assert bad.status_code == unknown.status_code == 401
    assert bad.json()["error"]["message"] == unknown.json()["error"]["message"]  # no user enumeration
    ok = await client.post(
        "/v1/auth/login", json={"email": "owner@acme-example.com", "password": "correct horse battery"}
    )
    tokens = ok.json()
    r = await client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert r.status_code == 200 and r.json()["access_token"]
    r = await client.post("/v1/auth/refresh", json={"refresh_token": tokens["access_token"]})
    assert r.status_code == 401  # access token is not a refresh token
    dup = await client.post(
        "/v1/auth/signup",
        json={"tenant_name": "Xy", "email": "owner@acme-example.com", "password": "correct horse battery"},
    )
    assert dup.status_code == 409


async def test_login_brute_force_is_rate_limited(client):
    await signup(client)
    codes = [
        (await client.post("/v1/auth/login", json={"email": "owner@acme-example.com", "password": "wrong"})).status_code
        for _ in range(7)
    ]
    assert codes[:5] == [401] * 5 and codes[5:] == [429, 429]


async def test_missing_and_bad_credentials(client):
    assert (await client.get("/v1/endpoints")).status_code == 401
    r = await client.get("/v1/endpoints", headers={"Authorization": "Bearer hr_live_fake"})
    assert r.status_code == 401 and r.json()["error"]["code"] == "unauthorized"
    assert (await client.get("/v1/endpoints", headers={"Authorization": "Bearer garbage"})).status_code == 401


async def test_api_key_lifecycle_and_scope(client, tenant):
    keys = (await client.get("/v1/api-keys", headers=tenant["user"])).json()
    assert len(keys) == 1 and "key" not in keys[0] and keys[0]["prefix"].startswith("hr_live_")
    # API keys can send events but cannot mint more keys.
    assert (await client.post("/v1/api-keys", json={"name": "x"}, headers=tenant["key"])).status_code == 403
    await client.delete(f"/v1/api-keys/{keys[0]['id']}", headers=tenant["user"])
    assert (await client.get("/v1/endpoints", headers=tenant["key"])).status_code == 401  # revoked


async def test_rbac_viewer_is_read_only(client, tenant):
    r = await client.post(
        "/v1/members",
        json={"email": "v@acme-example.com", "password": "viewer password 1", "role": "viewer"},
        headers=tenant["user"],
    )
    assert r.status_code == 201
    login = await client.post("/v1/auth/login", json={"email": "v@acme-example.com", "password": "viewer password 1"})
    viewer = {"Authorization": f"Bearer {login.json()['access_token']}"}
    assert (await client.get("/v1/endpoints", headers=viewer)).status_code == 200
    r = await client.post("/v1/endpoints", json={"url": "http://x.test/h"}, headers=viewer)
    assert r.status_code == 403 and r.json()["error"]["code"] == "forbidden"
    assert (
        await client.post(
            "/v1/members",
            json={"email": "z@acme-example.com", "password": "another password", "role": "admin"},
            headers=viewer,
        )
    ).status_code == 403


async def test_tenant_isolation(client, tenant, receiver):
    ep = await add_endpoint(client, tenant["key"], receiver)
    ev = (await client.post("/v1/events", json={"event_type": "a", "payload": {}}, headers=tenant["key"])).json()
    other = await api_key(client, await signup(client, "eve@evil-example.com", "Evil"))
    for path in (f"/v1/endpoints/{ep['id']}", f"/v1/events/{ev['id']}"):
        r = await client.get(path, headers=other)
        assert r.status_code == 404  # 404, not 403: don't confirm the ID exists
    assert (await client.get("/v1/events", headers=other)).json()["data"] == []
    assert (await client.delete(f"/v1/endpoints/{ep['id']}", headers=other)).status_code == 404


# --- endpoints -------------------------------------------------------------------------
async def test_endpoint_crud_and_secret_rotation(client, tenant, receiver):
    ep = await add_endpoint(client, tenant["key"], receiver, event_types=["order.paid", "order.paid"])
    assert ep["secret"].startswith("whsec_") and ep["event_types"] == ["order.paid"]
    got = (await client.get(f"/v1/endpoints/{ep['id']}", headers=tenant["key"])).json()
    assert "secret" not in got  # secrets are only shown at creation/rotation
    rotated = (await client.post(f"/v1/endpoints/{ep['id']}/rotate-secret", headers=tenant["key"])).json()
    assert rotated["secret"] != ep["secret"]
    r = await client.patch(f"/v1/endpoints/{ep['id']}", json={"enabled": False}, headers=tenant["key"])
    assert r.json()["enabled"] is False
    r = await client.post(
        "/v1/endpoints", json={"url": "http://x.test/h", "event_types": ["bad type!"]}, headers=tenant["key"]
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"
    assert (await client.delete(f"/v1/endpoints/{ep['id']}", headers=tenant["key"])).status_code == 204


# --- events ----------------------------------------------------------------------------
async def _counts():
    async with get_sessionmaker()() as s:
        return (
            await s.scalar(select(func.count()).select_from(Event)),
            await s.scalar(select(func.count()).select_from(Delivery)),
            await s.scalar(select(func.count()).select_from(Outbox)),
        )


async def test_fan_out_respects_event_type_filters(client, tenant, receiver):
    await add_endpoint(client, tenant["key"], receiver, "/all")
    await add_endpoint(client, tenant["key"], receiver, "/orders", ["order.paid"])
    await add_endpoint(client, tenant["key"], receiver, "/users", ["user.created"])
    r = await client.post(
        "/v1/events", json={"event_type": "order.paid", "payload": {"amount": 499}}, headers=tenant["key"]
    )
    assert r.status_code == 202 and r.json()["deliveries"] == 2
    assert await _counts() == (1, 2, 2)  # event + deliveries + outbox written together


async def test_idempotency_keys(client, tenant, receiver):
    await add_endpoint(client, tenant["key"], receiver)
    h = {**tenant["key"], "Idempotency-Key": "order-42-paid"}
    body = {"event_type": "order.paid", "payload": {"order": 42}}
    first = await client.post("/v1/events", json=body, headers=h)
    again = await client.post("/v1/events", json=body, headers=h)
    assert first.status_code == 202 and again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true" and again.json()["id"] == first.json()["id"]
    assert await _counts() == (1, 1, 1)
    conflict = await client.post("/v1/events", json={**body, "payload": {"order": 43}}, headers=h)
    assert conflict.status_code == 422 and conflict.json()["error"]["code"] == "idempotency_conflict"


async def test_concurrent_requests_with_same_idempotency_key(client, tenant, receiver):
    await add_endpoint(client, tenant["key"], receiver)
    h = {**tenant["key"], "Idempotency-Key": "race"}
    rs = await asyncio.gather(
        *[client.post("/v1/events", json={"event_type": "x", "payload": {}}, headers=h) for _ in range(10)]
    )
    assert {r.status_code for r in rs} <= {200, 202}
    assert len({r.json()["id"] for r in rs}) == 1
    assert (await _counts())[0] == 1


async def test_cursor_pagination(client, tenant):
    ids = [
        (await client.post("/v1/events", json={"event_type": "t", "payload": {"i": i}}, headers=tenant["key"])).json()[
            "id"
        ]
        for i in range(7)
    ]
    seen, cursor = [], None
    while True:
        page = (
            await client.get(
                "/v1/events", params={"limit": 3, **({"cursor": cursor} if cursor else {})}, headers=tenant["key"]
            )
        ).json()
        seen += [e["id"] for e in page["data"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == list(reversed(ids))  # newest first, no gaps, no duplicates


async def test_payload_limits_and_validation(client, tenant):
    r = await client.post(
        "/v1/events", json={"event_type": "x", "payload": {"blob": "a" * 300_000}}, headers=tenant["key"]
    )
    assert r.status_code == 413
    r = await client.post("/v1/events", json={"event_type": "no spaces", "payload": {}}, headers=tenant["key"])
    assert r.status_code == 422


# --- ops -------------------------------------------------------------------------------
async def test_health_metrics_and_request_ids(client):
    assert (await client.get("/healthz")).json()["status"] == "ok"
    ready = await client.get("/readyz")
    assert ready.status_code == 200 and ready.json()["checks"] == {"database": "ok", "redis": "ok"}
    r = await client.get("/healthz", headers={"X-Request-ID": "trace-123"})
    assert r.headers["X-Request-ID"] == "trace-123" and r.headers["X-Content-Type-Options"] == "nosniff"
    assert "hookrelay_http_requests_total" in (await client.get("/metrics")).text
    err = (await client.get("/v1/nope", headers={"X-Request-ID": "abc"})).json()
    assert err["error"]["request_id"] == "abc"
