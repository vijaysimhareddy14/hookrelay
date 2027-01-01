# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) · Versioning: [SemVer](https://semver.org).

## [0.2.0] - 2027-01-01

### Added
- Wildcard subscription filters: `order.*` and `*`, with a namespace boundary (`order.*` never matches `orders.paid`).
- `POST /v1/endpoints/{id}/test`: send a signed `hookrelay.ping` to one endpoint, ignoring its filters.
- `GET /v1/endpoints/{id}/stats`: deliveries by outcome, success rate, p50/p95/p99 latency, circuit state.
- `POST /v1/endpoints/{id}/replay`: re-send every matching event in a time window after a customer outage (up to 5,000 per call).
- Retention: finished events older than `RETENTION_DAYS` (default 30) and published outbox rows older than `OUTBOX_RETENTION_HOURS` (default 24) are purged in batches. Events with pending work are never deleted.
- Per-tenant daily quota (`DAILY_EVENT_QUOTA`, default off): 429 `quota_exceeded` with `X-Quota-*` headers and `Retry-After` until 00:00 UTC. Rejected requests and idempotent replays don't use quota.
- Kubernetes manifests with HPA, PDB, zero-downtime rolling updates, a migration Job and hardened pod security.
- 14 new tests (54 total).

### Fixed
- CI: Trivy action pinned to an existing tag (`v0.36.0`).
- The public Standard Webhooks test vector is assembled at runtime so secret scanners don't flag it.

## [0.1.0] - 2026-12-31

### Added
- First release: signed webhook delivery with transactional outbox, Redis Streams workers, retries with jitter, circuit breaker, dead letter queue and replay, JWT + API-key auth, RBAC, SSRF protection, rate limiting, idempotency keys, Prometheus metrics, Alembic migrations, Docker, CI/CD and a Render blueprint.
