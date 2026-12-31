"""A sample customer endpoint that verifies HookRelay signatures.

    WEBHOOK_SECRET=whsec_... uvicorn bench.receiver:app --port 9000

This is also the reference for how receivers should consume HookRelay webhooks:
verify the signature, dedupe on webhook-id, return 2xx quickly.
"""

from __future__ import annotations

import json
import os
import time

from fastapi import FastAPI, Request, Response

from hookrelay.security import InvalidSignature, verify

app = FastAPI()
SEEN: set[str] = set()
LATENCIES_MS: list[float] = []
STATS = {"received": 0, "duplicates": 0, "bad_signature": 0}


@app.post("/hook")
async def hook(request: Request) -> Response:
    body = await request.body()
    try:
        verify(body, dict(request.headers), os.environ["WEBHOOK_SECRET"])
    except InvalidSignature:
        STATS["bad_signature"] += 1
        return Response(status_code=401)
    msg_id = request.headers["webhook-id"]
    if msg_id in SEEN:  # at-least-once delivery: duplicates are expected and ignored
        STATS["duplicates"] += 1
        return Response(status_code=200)
    SEEN.add(msg_id)
    STATS["received"] += 1
    sent_at = json.loads(body)["data"].get("sent_at")
    if sent_at:
        LATENCIES_MS.append((time.time() - sent_at) * 1000)
    return Response(status_code=204)


@app.get("/stats")
async def stats() -> dict:
    lat = sorted(LATENCIES_MS)

    def pct(p: float) -> float | None:
        return round(lat[min(len(lat) - 1, int(p * len(lat)))], 1) if lat else None

    return {**STATS, "e2e_ms": {"p50": pct(0.5), "p95": pct(0.95), "p99": pct(0.99)}}
