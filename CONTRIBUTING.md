# Contributing

```bash
make dev        # install with dev extras + pre-commit hooks
make services   # local Postgres + Redis via docker compose
make check      # lint, format check, security scan, tests with coverage
```

## Workflow

1. Branch from `main`: `feat/...`, `fix/...`, `docs/...`.
2. Write a test first for behaviour changes. Tests run against real Postgres and Redis.
3. Keep `make check` green. CI runs the same steps, plus container build and scan.
4. Use [Conventional Commits](https://www.conventionalcommits.org): `feat:`, `fix:`, `test:`, `docs:`, `ops:`.
5. Changed the schema? Add an Alembic migration: `alembic revision --autogenerate -m "..."`. CI fails on drift.
6. Update `CHANGELOG.md` under an `Unreleased` heading.

## Design rules

- Never hold a database row lock across network I/O.
- Every tenant-owned query filters by `tenant_id`.
- Outbound requests go through SSRF validation and never follow redirects.
- Delivery is at-least-once: keep processing idempotent.
