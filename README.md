# HookRelay 🪝

**Reliable, signed webhook delivery as a service**, the kind of infrastructure behind Stripe's and GitHub's webhooks. Your app sends one API call; HookRelay fans it out to every subscribed endpoint, signs each request with HMAC-SHA256, retries failures with exponential backoff, trips a circuit breaker on dead endpoints, dead-letters what can't be delivered, and lets you replay it later.

![CI/CD](https://github.com/vijaysimhareddy14/hookrelay/actions/workflows/ci-cd.yml/badge.svg)

| Result | Number |
|---|---|
| Events lost when the worker is `kill -9`'d mid-delivery | **0 / 1,500** (stuck deliveries reaped, unacked messages reclaimed) |
| Ingest latency at normal load (5 clients) | **p50 41 ms**, p99 201 ms |
| End-to-end, API call → verified at receiver (normal load) | **p50 351 ms** |
| Saturated throughput on a 2-vCPU box running *everything* (API ×2, worker, Postgres, Redis, receiver, load generator) | 173 events/s in, ~100 deliveries/s out |
| Forged / tampered webhooks accepted by the sample receiver | **0** |
| Tests (on real Postgres 16 + Redis 7) | **54**, 90% coverage (gate 80%) |

## What's new in 0.2

| Feature | API / setting |
|---|---|
| Wildcard subscriptions | `"event_types": ["order.*"]` matches `order.paid`, `order.refund.created`, but not `orders.paid` |
| Test ping | `POST /v1/endpoints/{id}/test` sends a signed `hookrelay.ping` to that endpoint only |
| Endpoint health | `GET /v1/endpoints/{id}/stats?hours=24`: success rate, p50/p95/p99 latency, circuit state |
| Bulk replay after an outage | `POST /v1/endpoints/{id}/replay` with `{"since": "2027-01-01T00:00:00Z"}` |
| Data retention | `RETENTION_DAYS=30`: finished events purged in batches; unfinished work is never deleted |
| Usage quotas | `DAILY_EVENT_QUOTA=10000`: 429 `quota_exceeded` with `X-Quota-Remaining` and `Retry-After` |
| Kubernetes | `k8s/`: HPA, PDB, zero-downtime rollouts, migration Job, non-root read-only pods |

See [CHANGELOG.md](CHANGELOG.md).

## Architecture

```
                 ┌──────────────── one DB transaction ───────────────┐
 POST /v1/events │ events  +  deliveries (1 per endpoint)  +  outbox  │──▶ 202 Accepted
  (API key,      └───────────────────────────────────────────────────┘
  Idempotency-Key,                        │ relay (FOR UPDATE SKIP LOCKED)
  rate limit)                             ▼
                               Redis Stream  hookrelay:deliveries ◀──── retries ZSET (due by time)
                                          │ consumer group "workers"           ▲
                    ┌─────────────────────┼─────────────────────┐              │ backoff + jitter
                    ▼                     ▼                     ▼              │
                 worker 1             worker 2   ...         worker N ─────────┘
                    │  1. lock row, check circuit breaker, mark "delivering"
                    │  2. re-check URL (SSRF), POST with webhook-id/timestamp/signature
                    │  3. record attempt → succeeded | retry | dead letter
                    ▼
            customer endpoint  ──  verifies HMAC, dedupes on webhook-id
```

## System design concepts used

| Area | Concept | Where |
|---|---|---|
| **Authentication** | bcrypt password hashing (cost 12), timing-safe login (no user enumeration) | `security.py`, `api/auth.py` |
| | JWT access (15 min) + refresh (7 days) tokens; token types can't be swapped | `security.py` |
| | API keys: random 256-bit, shown once, stored as SHA-256 | `security.py`, `api/deps.py` |
| | **HMAC-SHA256 webhook signatures** ([Standard Webhooks](https://www.standardwebhooks.com) spec, verified against its test vector) | `security.py` |
| **Authorization** | RBAC: owner / admin / viewer; API keys can't manage keys or members | `api/deps.py` |
| | Multi-tenant isolation: every query filters by tenant; other tenants' IDs return 404 | all routes |
| **Security** | Replay protection (5-minute timestamp window), constant-time compare | `security.py` |
| | Zero-downtime secret rotation (signs with old + new secret) | `api/endpoints.py` |
| | **SSRF protection**: blocks private/loopback/link-local/metadata IPs, re-checked at send time (DNS rebinding), no redirects | `security.py`, `worker.py` |
| | Rate limiting: token bucket in Redis via atomic Lua; login brute-force limit | `ratelimit.py` |
| | Security headers, payload size limit, input validation, uniform error format | `main.py`, `api/schemas.py` |
| **API design** | **Idempotency keys** with request-hash conflict detection, race-safe via a unique constraint | `api/events.py` |
| | Cursor pagination on time-sortable ULID-style IDs (no OFFSET) | `ids.py`, `api/pagination.py` |
| | Versioned routes (`/v1`), OpenAPI docs at `/docs`, 202 Accepted for async work | `main.py` |
| **Data** | PostgreSQL with indexes per query path, JSONB payloads, connection pooling | `models.py`, `db.py` |
| | Alembic migrations, checked for drift in CI | `migrations/` |
| **Messaging** | **Transactional outbox**: an event can't be lost even if Redis is down | `models.py`, `worker.py` |
| | Redis Streams consumer groups (competing consumers, horizontal scaling) | `queue.py`, `worker.py` |
| | At-least-once delivery + stable `webhook-id` so receivers can dedupe | `worker.py` |
| | Delayed retries in a sorted set, moved atomically by a Lua script | `queue.py` |
| **Reliability** | **Exponential backoff with jitter**, honours `Retry-After` | `worker.py` |
| | **Circuit breaker** per endpoint (opens after 5 straight failures, half-open after cooldown) | `worker.py` |
| | **Dead letter queue** + manual replay endpoint | `api/events.py` |
| | Crash recovery: XAUTOCLAIM for unacked messages, reaper for stuck deliveries | `worker.py` |
| | `410 Gone` auto-disables an endpoint; timeouts on every outbound call | `worker.py` |
| | Graceful shutdown (SIGTERM drains in-flight work), liveness `/healthz` vs readiness `/readyz` | `worker.py`, `main.py` |
| **Performance** | Two short DB transactions per delivery (never hold a row lock across HTTP) | `worker.py` |
| | `last_used_at` write throttled through Redis: removed a hot-row lock, ingest p50 390 → 198 ms under load | `api/deps.py` |
| **Observability** | Structured JSON logs with a request ID propagated end to end | `observability.py` |
| | Prometheus metrics: request rate/latency, deliveries by outcome, queue depths, circuit opens | `/metrics` |
| **Config** | 12-factor env config; refuses to boot in production with a weak JWT secret | `config.py` |

## CI/CD pipeline

```
push / PR ─┬─ lint ──────── ruff check + ruff format --check
           ├─ security ──── bandit (SAST) · pip-audit (CVEs) · gitleaks (secrets)   + CodeQL weekly
           └─ test ──────── Postgres 16 + Redis 7 service containers
                            alembic upgrade → downgrade → upgrade → check (no schema drift)
                            pytest on Python 3.11 and 3.12, coverage gate 80%
                 │
                 ▼  (all three must pass)
             build ──────── multi-stage Docker image · Trivy scan (fails on fixable HIGH/CRITICAL)
                            smoke test the container · push to GHCR (sha, semver, latest)
                 │
                 ▼  main branch only
             deploy ─────── "production" environment (optional manual approval)
                            Render deploy hook → poll /readyz until healthy
```

Also: Dependabot for pip, Actions and Docker; pre-commit hooks (ruff, gitleaks).

## Quick start

```bash
docker compose up --build        # Postgres, Redis, migrations, API, 2 workers
open http://localhost:8000/docs
```

Without Docker: `pip install -e ".[dev]"`, start Postgres and Redis, set `DATABASE_URL` / `REDIS_URL`, then `alembic upgrade head`, `uvicorn hookrelay.main:app` and `python -m hookrelay.worker`.

### Walkthrough

```bash
# 1. Sign up -> JWT
TOKEN=$(curl -s -X POST localhost:8000/v1/auth/signup -H 'content-type: application/json' \
  -d '{"tenant_name":"Acme","email":"you@example.com","password":"a long password"}' | jq -r .access_token)

# 2. Create an API key (shown once)
KEY=$(curl -s -X POST localhost:8000/v1/api-keys -H "authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"name":"backend"}' | jq -r .key)

# 3. Register an endpoint -> signing secret
curl -s -X POST localhost:8000/v1/endpoints -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
  -d '{"url":"https://your-app.example.com/webhooks","event_types":["order.paid"]}'

# 4. Send an event (safe to retry with the same Idempotency-Key)
curl -s -X POST localhost:8000/v1/events -H "authorization: Bearer $KEY" -H 'Idempotency-Key: order-42-paid' \
  -H 'content-type: application/json' -d '{"event_type":"order.paid","payload":{"order":42,"amount":499}}'

# 5. Inspect: the dead letter queue, and replay
curl -s "localhost:8000/v1/deliveries?status=failed" -H "authorization: Bearer $KEY"
curl -s -X POST localhost:8000/v1/deliveries/dlv_.../retry -H "authorization: Bearer $KEY"
```

### Verifying webhooks on the receiving side

```python
from hookrelay.security import verify, InvalidSignature


@app.post("/webhooks")
async def webhooks(request):
    body = await request.body()
    try:
        verify(body, dict(request.headers), secret=WEBHOOK_SECRET)  # HMAC + 5-minute replay window
    except InvalidSignature:
        return Response(status_code=401)
    if already_processed(request.headers["webhook-id"]):  # at-least-once: dedupe
        return Response(status_code=200)
    ...
```

Full example: [`bench/receiver.py`](bench/receiver.py).

## Deploy (Render, free tier)

1. Fork or push this repo, then in Render choose **New → Blueprint** and pick it. `render.yaml` creates the web service, Postgres and Key Value (Redis).
2. Copy the service's **Deploy Hook** URL into the repo secret `RENDER_DEPLOY_HOOK`, and set the repo variable `APP_URL` (e.g. `https://hookrelay-api.onrender.com`). Every green push to `main` now deploys and smoke-tests automatically.

### Kubernetes

```bash
kubectl apply -f k8s/00-namespace-config.yaml
kubectl -n hookrelay create secret generic hookrelay-secrets \
  --from-literal=DATABASE_URL='postgresql+asyncpg://USER:PASS@HOST:5432/hookrelay' \
  --from-literal=REDIS_URL='redis://HOST:6379/0' \
  --from-literal=JWT_SECRET="$(openssl rand -hex 32)"
kubectl apply -f k8s/10-migrate-job.yaml && kubectl -n hookrelay wait --for=condition=complete job/hookrelay-migrate
kubectl apply -f k8s/
```

The API and worker scale independently (HPA on CPU). Rolling updates use `maxUnavailable: 0` with readiness on `/readyz`, so deploys don't drop requests. The worker's 30-second grace period lets in-flight deliveries finish. Manifests pass strict schema validation for Kubernetes 1.30.

### Render free tier notes

On the free tier, the worker runs inside the API process (`RUN_EMBEDDED_WORKER=1`) because Render has no free background workers, and migrations run on start. Free instances sleep after 15 minutes idle and free Postgres expires after 30 days. On paid plans, uncomment the separate `worker` service and scale API and workers independently.

## Tests

```bash
make check           # lint + security + tests (needs Postgres + Redis; `make services` starts them)
```

| Group | What's proved |
|---|---|
| Security (18) | bcrypt, JWT type confusion, API-key hashing, HMAC tamper/replay/rotation, official signature vector, 8 SSRF cases, backoff bounds, token bucket, config hardening |
| API (13) | signup/login/refresh, brute-force limit, RBAC, key revocation, **tenant isolation**, fan-out filters, **idempotency incl. 10 concurrent requests**, cursor pagination, limits, health/metrics/request IDs |
| Features (14) | wildcard matching and validation, ping bypasses filters, stats maths, replay window + filters, retention keeps unfinished work, quota + Retry-After + replay exemption |
| Worker (9) | signed delivery, retry → success, **DLQ → replay**, **circuit breaker**, 410 Gone, **outbox survives Redis loss**, duplicate messages are harmless, crashed-worker reaper, SSRF at send time |

The concurrency test found a real race: two requests with one Idempotency-Key could hit the unique constraint during an autoflush, outside the handler that turns it into a replay. It's fixed, and the test stays in the suite.

## Layout

```
hookrelay/
├── main.py          app, middleware (request IDs, metrics, security headers), health
├── config.py        12-factor settings + production guards
├── security.py      bcrypt, JWT, API keys, HMAC signatures, SSRF checks
├── ratelimit.py     Redis token bucket (Lua)
├── models.py        tenants, users, api_keys, endpoints, events, deliveries, attempts, outbox
├── queue.py         Redis Streams + retry schedule
├── worker.py        relay, scheduler, consumers, reclaim, graceful shutdown
├── observability.py JSON logs + Prometheus metrics
└── api/             auth, endpoints (test/stats/replay), events & deliveries, filters, deps, pagination, errors
migrations/          Alembic
k8s/                 Kubernetes manifests
bench/               load test + reference receiver
```

## Trade-offs and next steps

- **At-least-once, not exactly-once.** Exactly-once over HTTP needs the receiver's cooperation anyway, so HookRelay guarantees a stable `webhook-id` for dedupe.
- **Ordering** is per delivery, not per endpoint. Per-endpoint FIFO would need partitioned streams.
- Next: React dashboard, OpenTelemetry tracing, payload encryption at rest, scaling workers on queue depth (KEDA) instead of CPU.

[Contributing](CONTRIBUTING.md) · [Security policy](SECURITY.md) · MIT License
