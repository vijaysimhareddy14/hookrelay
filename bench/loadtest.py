"""End-to-end load test against a running API + worker + receiver.

python bench/loadtest.py --api http://127.0.0.1:8000 --receiver http://127.0.0.1:9000 -n 2000 -c 50
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import time
import uuid

import httpx


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://127.0.0.1:8000")
    ap.add_argument("--receiver", default="http://127.0.0.1:9000")
    ap.add_argument("--key", required=True)
    ap.add_argument("-n", type=int, default=2000)
    ap.add_argument("-c", type=int, default=50, help="concurrent clients")
    args = ap.parse_args()

    headers = {"Authorization": f"Bearer {args.key}"}
    latencies, errors = [], 0
    sem = asyncio.Semaphore(args.c)
    async with httpx.AsyncClient(
        base_url=args.api, headers=headers, timeout=30, limits=httpx.Limits(max_connections=args.c)
    ) as client:

        async def one(i: int) -> None:
            nonlocal errors
            async with sem:
                t0 = time.perf_counter()
                r = await client.post(
                    "/v1/events",
                    json={"event_type": "order.paid", "payload": {"order": i, "sent_at": time.time()}},
                    headers={"Idempotency-Key": str(uuid.uuid4())},
                )
                latencies.append((time.perf_counter() - t0) * 1000)
                errors += r.status_code != 202

        start = time.perf_counter()
        await asyncio.gather(*[one(i) for i in range(args.n)])
        ingest_s = time.perf_counter() - start

    async with httpx.AsyncClient(base_url=args.receiver) as rc:
        deadline = time.time() + 120
        while time.time() < deadline:
            stats = (await rc.get("/stats")).json()
            if stats["received"] >= args.n:
                break
            await asyncio.sleep(0.25)
        delivered_s = time.perf_counter() - start

    lat = sorted(latencies)
    q = statistics.quantiles(lat, n=100)
    print(f"events sent            {args.n} ({args.c} concurrent clients), errors {errors}")
    print(f"ingest throughput      {args.n / ingest_s:,.0f} events/s")
    print(f"ingest latency         p50 {q[49]:.1f} ms | p95 {q[94]:.1f} ms | p99 {q[98]:.1f} ms")
    print(
        f"delivered + verified   {stats['received']}/{args.n} in {delivered_s:.1f}s "
        f"({stats['received'] / delivered_s:,.0f} deliveries/s), bad signatures {stats['bad_signature']}"
    )
    e = stats["e2e_ms"]
    print(f"end-to-end latency     p50 {e['p50']} ms | p95 {e['p95']} ms | p99 {e['p99']} ms  (API call -> receiver)")


if __name__ == "__main__":
    asyncio.run(main())
