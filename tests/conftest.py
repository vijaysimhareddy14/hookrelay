"""Tests run against REAL Postgres and Redis (CI starts them as service containers).

TEST_DATABASE_URL  default postgresql+asyncpg://hookrelay@127.0.0.1:5433/hookrelay_test
TEST_REDIS_URL     default redis://127.0.0.1:6380/15
"""

from __future__ import annotations

import os

os.environ.update(
    {
        "DATABASE_URL": os.environ.get(
            "TEST_DATABASE_URL", "postgresql+asyncpg://hookrelay@127.0.0.1:5433/hookrelay_test"
        ),
        "REDIS_URL": os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6380/15"),
        "HOOKRELAY_ENV": "test",
        "ALLOW_PRIVATE_TARGETS": "1",
        "MAX_ATTEMPTS": "3",
        "BACKOFF_BASE_S": "0.01",
        "BACKOFF_CAP_S": "0.05",
        "BREAKER_THRESHOLD": "3",
        "BREAKER_COOLDOWN_S": "30",
        "RATE_LIMIT_BURST": "100000",
        "RATE_LIMIT_PER_S": "100000",
        "DELIVERY_TIMEOUT_S": "2",
    }
)

import asyncio  # noqa: E402

import httpx  # noqa: E402
import pytest  # noqa: E402
import pytest_asyncio  # noqa: E402
from sqlalchemy import text  # noqa: E402

from hookrelay import models  # noqa: E402,F401
from hookrelay.db import Base, get_engine  # noqa: E402
from hookrelay.main import app  # noqa: E402
from hookrelay.queue import get_redis  # noqa: E402
from hookrelay.security import verify  # noqa: E402
from hookrelay.worker import Worker  # noqa: E402

TABLES = ", ".join(t.name for t in reversed(Base.metadata.sorted_tables))


@pytest_asyncio.fixture(scope="session", autouse=True)
async def schema():
    async with get_engine().begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield
    await get_engine().dispose()


@pytest_asyncio.fixture(autouse=True)
async def clean():
    async with get_engine().begin() as conn:
        await conn.execute(text(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE"))
    await get_redis().flushdb()
    yield


@pytest_asyncio.fixture
async def client():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def signup(client, email="owner@acme-example.com", tenant="Acme") -> dict:
    r = await client.post(
        "/v1/auth/signup", json={"tenant_name": tenant, "email": email, "password": "correct horse battery"}
    )
    assert r.status_code == 201, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


async def api_key(client, user_headers) -> dict:
    r = await client.post("/v1/api-keys", json={"name": "ci"}, headers=user_headers)
    assert r.status_code == 201, r.text
    return {"Authorization": f"Bearer {r.json()['key']}"}


@pytest_asyncio.fixture
async def tenant(client):
    user = await signup(client)
    key = await api_key(client, user)
    return {"user": user, "key": key}


class Receiver:
    """A fake customer endpoint: verifies every signature, answers with a scripted status."""

    def __init__(self):
        self.secrets: dict[str, str] = {}
        self.script: dict[str, list[int]] = {}
        self.received: list[dict] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        verify(request.content, dict(request.headers), self.secrets[path])  # raises if forged
        self.received.append(
            {
                "path": path,
                "id": request.headers["webhook-id"],
                "attempt": int(request.headers["x-hookrelay-attempt"]),
                "body": request.content,
            }
        )
        codes = self.script.get(path, [])
        return httpx.Response(codes.pop(0) if codes else 200, text="ok")


@pytest.fixture
def receiver():
    return Receiver()


@pytest_asyncio.fixture
async def worker(receiver):
    http = httpx.AsyncClient(transport=httpx.MockTransport(receiver.handler))
    w = Worker(http=http, name="test")
    yield w
    await http.aclose()


async def add_endpoint(client, key, receiver, path="/hook", event_types=None) -> dict:
    r = await client.post(
        "/v1/endpoints", json={"url": f"http://receiver.test{path}", "event_types": event_types or []}, headers=key
    )
    assert r.status_code == 201, r.text
    body = r.json()
    receiver.secrets[path] = body["secret"]
    return body


async def run_until_idle(worker: Worker, rounds: int = 200) -> None:
    """Drain the outbox, stream and retry schedule (retries are due within ~50 ms in tests)."""
    redis = get_redis()
    for _ in range(rounds):
        await worker.drain()
        if not await redis.zcard("hookrelay:retries"):
            return
        await asyncio.sleep(0.03)
    raise AssertionError("queues did not drain")
