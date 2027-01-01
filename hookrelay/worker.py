"""Delivery worker: `python -m hookrelay.worker`.

Four loops run concurrently:
  relay      outbox rows -> Redis Stream           (transactional outbox)
  scheduler  due retries (sorted set) -> stream; reaps deliveries stuck mid-flight
  consumers  N tasks reading the stream via a consumer group, delivering webhooks
  reclaim    XAUTOCLAIM messages a crashed worker took but never acknowledged

Delivery is at-least-once. Every webhook carries a stable `webhook-id`, so
receivers can drop duplicates.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import signal
import socket
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx
from anyio import to_thread
from redis.asyncio import Redis
from sqlalchemy import delete, exists, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import __version__
from .config import Settings, get_settings
from .db import create_all, get_engine, get_sessionmaker
from .models import Delivery, DeliveryAttempt, Endpoint, Event, Outbox
from .observability import CIRCUIT_OPEN, DELIVERIES, DELIVERY_LATENCY, QUEUE_DEPTH, log, setup_logging
from .queue import GROUP, RETRY_ZSET, STREAM, enqueue, ensure_group, get_redis, promote_due, schedule_retry
from .security import UnsafeURL, signature_headers, validate_target_url

logger = logging.getLogger("hookrelay.worker")


def backoff_seconds(attempt: int, base: float, cap: float, rng: random.Random | None = None) -> float:
    """Exponential backoff with 'full jitter' (AWS architecture blog): a random
    delay in [0, min(cap, base * 2^(attempt-1))]. Jitter spreads retries out so a
    recovering endpoint isn't hit by every queued retry at the same instant."""
    ceiling = min(cap, base * (2 ** (attempt - 1)))
    return (rng or random).uniform(ceiling / 2, ceiling)  # noqa: S311 # nosec B311 - scheduling jitter, not crypto


def _retry_after(resp: httpx.Response | None) -> float | None:
    if resp is None or resp.status_code not in (429, 503):
        return None
    try:
        return max(0.0, float(resp.headers.get("Retry-After", "")))
    except ValueError:
        return None


@dataclass
class _Job:
    delivery_id: str
    attempt_no: int
    url: str
    body: bytes
    headers: dict[str, str]


class Worker:
    def __init__(
        self,
        settings: Settings | None = None,
        redis: Redis | None = None,
        sessionmaker: async_sessionmaker[AsyncSession] | None = None,
        http: httpx.AsyncClient | None = None,
        name: str | None = None,
        concurrency: int = 8,
    ):
        self.s = settings or get_settings()
        self.redis = redis or get_redis()
        self.sm = sessionmaker or get_sessionmaker()
        # No redirects: a 302 to an internal address would bypass the SSRF check.
        self.http = http or httpx.AsyncClient(
            timeout=self.s.delivery_timeout_s,
            follow_redirects=False,
            limits=httpx.Limits(max_connections=200),
            headers={"User-Agent": f"HookRelay/{__version__}"},
        )
        self.name = name or f"{socket.gethostname()}-{os.getpid()}"
        self.concurrency = concurrency
        self.stopping = asyncio.Event()

    # --- outbox relay ----------------------------------------------------------------
    async def relay_outbox(self, batch: int = 500) -> int:
        async with self.sm() as s, s.begin():
            rows = list(
                (
                    await s.execute(
                        select(Outbox)
                        .where(Outbox.published_at.is_(None))
                        .order_by(Outbox.id)
                        .limit(batch)
                        .with_for_update(skip_locked=True)
                    )
                ).scalars()
            )
            if not rows:
                return 0
            pipe = self.redis.pipeline(transaction=False)
            for r in rows:
                pipe.xadd(STREAM, {"delivery_id": r.delivery_id}, maxlen=1_000_000, approximate=True)
            await pipe.execute()
            # If this commit fails after XADD, the message is published twice.
            # That's safe: process() only acts on deliveries still 'pending'.
            await s.execute(
                update(Outbox).where(Outbox.id.in_([r.id for r in rows])).values(published_at=datetime.now(UTC))
            )
        return len(rows)

    # --- scheduler ---------------------------------------------------------------------
    async def promote_retries(self) -> int:
        return await promote_due(self.redis, time.time())

    async def reap_stuck(self) -> int:
        """A worker that crashed mid-request leaves a delivery in 'delivering'. Put it back."""
        cutoff = datetime.now(UTC) - timedelta(seconds=max(60.0, self.s.delivery_timeout_s * 3))
        async with self.sm() as s, s.begin():
            ids = list(
                (
                    await s.execute(
                        select(Delivery.id)
                        .where(Delivery.status == "delivering", Delivery.updated_at < cutoff)
                        .with_for_update(skip_locked=True)
                        .limit(500)
                    )
                ).scalars()
            )
            if ids:
                await s.execute(
                    update(Delivery)
                    .where(Delivery.id.in_(ids))
                    .values(
                        status="pending", next_attempt_at=datetime.now(UTC), last_error="worker interrupted; re-queued"
                    )
                )
        for i in ids:
            await enqueue(self.redis, i)
        return len(ids)

    async def update_gauges(self) -> None:
        QUEUE_DEPTH.labels("stream").set(await self.redis.xlen(STREAM))
        QUEUE_DEPTH.labels("retries").set(await self.redis.zcard(RETRY_ZSET))
        async with self.sm() as s:
            QUEUE_DEPTH.labels("outbox").set(
                await s.scalar(select(func.count()).select_from(Outbox).where(Outbox.published_at.is_(None))) or 0
            )

    # --- delivery ------------------------------------------------------------------------
    async def _claim(self, delivery_id: str) -> _Job | str:
        """Phase 1 (short transaction): lock the row, decide, mark 'delivering'."""
        now = datetime.now(UTC)
        async with self.sm() as s, s.begin():
            d = (
                await s.execute(select(Delivery).where(Delivery.id == delivery_id).with_for_update(skip_locked=True))
            ).scalar_one_or_none()
            if d is None or d.status != "pending":
                return "skipped"  # done already, or another worker holds it
            ep = await s.get(Endpoint, d.endpoint_id)
            if ep is None or not ep.enabled:
                d.status, d.last_error = "failed", "endpoint disabled"
                return "dead"
            if d.next_attempt_at and d.next_attempt_at > now + timedelta(seconds=1):
                await schedule_retry(self.redis, d.id, d.next_attempt_at.timestamp())
                return "deferred"
            if ep.circuit_open_until and ep.circuit_open_until > now:
                d.next_attempt_at = ep.circuit_open_until
                await schedule_retry(self.redis, d.id, ep.circuit_open_until.timestamp() + random.uniform(0, 5))  # noqa: S311 # nosec B311 - jitter
                return "circuit_open"
            ev = await s.get(Event, d.event_id)
            d.status, d.attempts = "delivering", d.attempts + 1
            body = json.dumps(
                {"id": ev.id, "type": ev.event_type, "timestamp": ev.created_at.isoformat(), "data": ev.payload},
                separators=(",", ":"),
            ).encode()
            headers = signature_headers(ev.id, body, [ep.secret, ep.previous_secret or ""])
            headers.update(
                {
                    "content-type": "application/json",
                    "x-hookrelay-attempt": str(d.attempts),
                    "x-hookrelay-delivery": d.id,
                }
            )
            return _Job(d.id, d.attempts, ep.url, body, headers)

    async def _send(self, job: _Job) -> tuple[httpx.Response | None, str | None, float]:
        start = time.perf_counter()
        try:
            await to_thread.run_sync(validate_target_url, job.url)  # again at send time: DNS rebinding
            resp = await self.http.post(job.url, content=job.body, headers=job.headers)
            return resp, None, (time.perf_counter() - start) * 1000
        except UnsafeURL as exc:
            return None, f"unsafe target: {exc}", (time.perf_counter() - start) * 1000
        except httpx.TimeoutException:
            return None, f"timeout after {self.s.delivery_timeout_s}s", (time.perf_counter() - start) * 1000
        except httpx.HTTPError as exc:
            return None, f"{type(exc).__name__}: {exc}"[:500], (time.perf_counter() - start) * 1000

    async def _record(self, job: _Job, resp: httpx.Response | None, error: str | None, ms: float) -> str:
        """Phase 2 (short transaction): record the attempt and decide what's next."""
        now = datetime.now(UTC)
        code = resp.status_code if resp is not None else None
        retry_at: float | None = None
        async with self.sm() as s, s.begin():
            d = (await s.execute(select(Delivery).where(Delivery.id == job.delivery_id).with_for_update())).scalar_one()
            ep = (await s.execute(select(Endpoint).where(Endpoint.id == d.endpoint_id).with_for_update())).scalar_one()
            s.add(
                DeliveryAttempt(
                    delivery_id=d.id,
                    attempt_no=job.attempt_no,
                    status_code=code,
                    error=error,
                    duration_ms=round(ms, 2),
                    response_snippet=(resp.text[:500] if resp is not None else None),
                )
            )
            d.last_status_code, d.last_error = code, error
            if code is not None and 200 <= code < 300:
                d.status, d.delivered_at, d.next_attempt_at = "succeeded", now, None
                ep.consecutive_failures, ep.circuit_open_until = 0, None
                outcome = "succeeded"
            else:
                if d.last_error is None:
                    d.last_error = f"HTTP {code}"
                ep.consecutive_failures += 1
                if ep.consecutive_failures >= self.s.breaker_threshold and not (
                    ep.circuit_open_until and ep.circuit_open_until > now
                ):
                    ep.circuit_open_until = now + timedelta(seconds=self.s.breaker_cooldown_s)
                    CIRCUIT_OPEN.inc()
                    log(logger, logging.WARNING, "circuit opened", endpoint_id=ep.id, failures=ep.consecutive_failures)
                if code == 410:  # receiver says: stop sending
                    ep.enabled, ep.disabled_reason = False, "receiver returned 410 Gone"
                    d.status, outcome = "failed", "gone"
                elif d.attempts >= self.s.max_attempts or (error or "").startswith("unsafe target"):
                    d.status, outcome = "failed", "dead"  # dead letter queue
                else:
                    delay = backoff_seconds(d.attempts, self.s.backoff_base_s, self.s.backoff_cap_s)
                    if (ra := _retry_after(resp)) is not None:
                        delay = max(delay, min(ra, self.s.backoff_cap_s))
                    d.status, d.next_attempt_at = "pending", now + timedelta(seconds=delay)
                    retry_at, outcome = d.next_attempt_at.timestamp(), "retry"
        if retry_at is not None:
            await schedule_retry(self.redis, job.delivery_id, retry_at)
        return outcome

    async def process(self, delivery_id: str) -> str:
        claimed = await self._claim(delivery_id)
        if isinstance(claimed, str):
            DELIVERIES.labels(claimed).inc()
            return claimed
        resp, error, ms = await self._send(claimed)
        DELIVERY_LATENCY.observe(ms / 1000)
        outcome = await self._record(claimed, resp, error, ms)
        DELIVERIES.labels(outcome).inc()
        log(
            logger,
            logging.INFO,
            "delivery",
            delivery_id=delivery_id,
            attempt=claimed.attempt_no,
            outcome=outcome,
            status=resp.status_code if resp is not None else None,
            ms=round(ms, 1),
        )
        return outcome

    # --- stream consumption ---------------------------------------------------------
    async def consume_once(self, consumer: str, count: int = 10, block_ms: int = 1000) -> int:
        resp = await self.redis.xreadgroup(GROUP, consumer, {STREAM: ">"}, count=count, block=block_ms)
        handled = 0
        for _, messages in resp or []:
            for msg_id, fields in messages:
                try:
                    await self.process(fields["delivery_id"])
                except Exception:  # noqa: BLE001 - one bad message must not kill the consumer
                    logger.exception("delivery crashed; message stays pending and will be reclaimed")
                    continue
                await self.redis.xack(STREAM, GROUP, msg_id)
                handled += 1
        return handled

    async def reclaim(self, consumer: str, min_idle_ms: int = 60_000) -> int:
        _, messages, *_ = await self.redis.xautoclaim(STREAM, GROUP, consumer, min_idle_ms, "0-0", count=100)
        for msg_id, fields in messages:
            try:
                await self.process(fields["delivery_id"])
                await self.redis.xack(STREAM, GROUP, msg_id)
            except Exception:  # noqa: BLE001
                logger.exception("reclaimed delivery crashed")
        return len(messages)

    async def drain(self, max_rounds: int = 50) -> None:
        """Test/demo helper: run everything until the queues are empty."""
        await ensure_group(self.redis)
        for _ in range(max_rounds):
            moved = await self.relay_outbox() + await self.promote_retries()
            done = await self.consume_once(f"{self.name}-drain", count=100, block_ms=50)
            if not moved and not done:
                return

    # --- lifecycle ------------------------------------------------------------------
    async def _loop(self, fn, interval: float) -> None:
        while not self.stopping.is_set():
            try:
                await fn()
            except Exception:  # noqa: BLE001
                logger.exception("loop %s failed; continuing", getattr(fn, "__name__", fn))
            try:
                await asyncio.wait_for(self.stopping.wait(), timeout=interval)
            except TimeoutError:
                pass

    async def _consumer(self, i: int) -> None:
        name = f"{self.name}-{i}"
        while not self.stopping.is_set():
            try:
                await self.consume_once(name)
            except Exception:  # noqa: BLE001
                logger.exception("consumer %s error", name)
                await asyncio.sleep(1)

    async def purge_expired(self, batch: int = 1_000, max_batches: int = 50) -> dict[str, int]:
        """Retention. Deletes, in small batches so no long locks are held:
        - published outbox rows older than OUTBOX_RETENTION_HOURS (they'd otherwise grow forever)
        - events older than RETENTION_DAYS whose deliveries are all finished; their
          deliveries and attempts go with them via ON DELETE CASCADE.
        Events with a delivery still pending or in flight are never deleted."""
        now = datetime.now(UTC)
        removed = {"outbox": 0, "events": 0}
        outbox_cutoff = now - timedelta(hours=self.s.outbox_retention_hours)
        for _ in range(max_batches):
            async with self.sm() as s, s.begin():
                ids = select(Outbox.id).where(Outbox.published_at < outbox_cutoff).limit(batch).scalar_subquery()
                n = (await s.execute(delete(Outbox).where(Outbox.id.in_(ids)))).rowcount
            removed["outbox"] += n
            if n < batch:
                break
        if self.s.retention_days > 0:
            event_cutoff = now - timedelta(days=self.s.retention_days)
            unfinished = exists().where(Delivery.event_id == Event.id, Delivery.status.in_(("pending", "delivering")))
            for _ in range(max_batches):
                async with self.sm() as s, s.begin():
                    ids = (
                        select(Event.id)
                        .where(Event.created_at < event_cutoff, ~unfinished)
                        .limit(batch)
                        .scalar_subquery()
                    )
                    n = (await s.execute(delete(Event).where(Event.id.in_(ids)))).rowcount
                removed["events"] += n
                if n < batch:
                    break
        if removed["outbox"] or removed["events"]:
            log(logger, logging.INFO, "retention purge", **removed)
        return removed

    _last_purge: float = 0.0
    PURGE_INTERVAL_S = 600

    async def _scheduler(self) -> None:
        await self.promote_retries()
        await self.reap_stuck()
        await self.update_gauges()
        if time.monotonic() - self._last_purge > self.PURGE_INTERVAL_S:
            self._last_purge = time.monotonic()
            await self.purge_expired()

    async def start(self) -> list[asyncio.Task]:
        await ensure_group(self.redis)
        log(logger, logging.INFO, "worker started", name=self.name, concurrency=self.concurrency)
        tasks = [
            asyncio.create_task(self._loop(self.relay_outbox, 0.2)),
            asyncio.create_task(self._loop(self._scheduler, 1.0)),
            asyncio.create_task(self._loop(lambda: self.reclaim(f"{self.name}-reclaim"), 30.0)),
        ]
        return tasks + [asyncio.create_task(self._consumer(i)) for i in range(self.concurrency)]

    async def stop(self, tasks: list[asyncio.Task], close_shared: bool = True) -> None:
        # Graceful shutdown: consumers finish the delivery they're on (blocking reads
        # return within 1s), then connections close. Unacked messages get reclaimed.
        log(logger, logging.INFO, "shutting down")
        self.stopping.set()
        await asyncio.wait(tasks, timeout=self.s.delivery_timeout_s + 5)
        await self.http.aclose()
        if close_shared:
            await self.redis.aclose()
            await get_engine().dispose()

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stopping.set)
        tasks = await self.start()
        await self.stopping.wait()
        await self.stop(tasks)


async def _main() -> None:
    setup_logging()
    if get_settings().env != "production":
        await create_all()
    await Worker(concurrency=int(os.environ.get("WORKER_CONCURRENCY", "8"))).run()


if __name__ == "__main__":
    asyncio.run(_main())
