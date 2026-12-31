"""Authentication, authorization (RBAC) and rate limiting as FastAPI dependencies."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import get_settings
from ..db import session_scope
from ..models import ApiKey
from ..observability import RATE_LIMITED
from ..queue import get_redis
from ..ratelimit import RateLimiter
from ..security import API_KEY_PREFIX, decode_token, hash_api_key
from .errors import ApiError

bearer = HTTPBearer(auto_error=False)
ROLE_RANK = {"viewer": 0, "admin": 1, "owner": 2}


@dataclass(frozen=True)
class Principal:
    tenant_id: str
    kind: str  # "api_key" | "user"
    subject: str  # api key id or user id
    role: str  # API keys act with admin rights inside their tenant


async def get_session() -> AsyncSession:  # type: ignore[misc]
    async for s in session_scope():
        yield s


def redis_dep() -> Redis:
    return get_redis()


def _unauthorized(msg: str) -> ApiError:
    return ApiError(401, "unauthorized", msg, {"WWW-Authenticate": "Bearer"})


async def authenticate(
    creds: HTTPAuthorizationCredentials | None = Depends(bearer),
    session: AsyncSession = Depends(get_session),
    redis: Redis = Depends(redis_dep),
) -> Principal:
    if creds is None:
        raise _unauthorized("missing bearer token")
    token = creds.credentials
    if token.startswith(API_KEY_PREFIX):
        row = (await session.execute(select(ApiKey).where(ApiKey.key_hash == hash_api_key(token)))).scalar_one_or_none()
        if row is None or row.revoked_at is not None:
            raise _unauthorized("invalid or revoked API key")
        # Writing last_used_at on every request makes all traffic for one key queue
        # on a single row lock. SET NX with a TTL lets one request per minute write it.
        if await redis.set(f"hookrelay:key-used:{row.id}", "1", nx=True, ex=60):
            await session.execute(update(ApiKey).where(ApiKey.id == row.id).values(last_used_at=datetime.now(UTC)))
            await session.commit()
        return Principal(row.tenant_id, "api_key", row.id, "admin")
    try:
        claims = decode_token(token, "access")
    except jwt.PyJWTError as exc:
        raise _unauthorized(f"invalid token: {exc}") from exc
    return Principal(claims["tid"], "user", claims["sub"], claims.get("role", "viewer"))


def require(role: str):
    async def checker(p: Principal = Depends(authenticate)) -> Principal:
        if ROLE_RANK.get(p.role, -1) < ROLE_RANK[role]:
            raise ApiError(403, "forbidden", f"requires role '{role}' or higher")
        return p

    return checker


def require_user(role: str = "viewer"):
    """For account management: only humans (JWT), never API keys."""

    async def checker(p: Principal = Depends(require(role))) -> Principal:
        if p.kind != "user":
            raise ApiError(403, "forbidden", "this endpoint needs a user session, not an API key")
        return p

    return checker


async def rate_limited(
    request: Request, p: Principal = Depends(require("admin")), redis: Redis = Depends(redis_dep)
) -> Principal:
    s = get_settings()
    decision = await RateLimiter(redis, s.rate_limit_per_s, s.rate_limit_burst).hit(f"{p.kind}:{p.subject}")
    request.state.rate_limit = decision
    if not decision.allowed:
        RATE_LIMITED.inc()
        raise ApiError(
            429,
            "rate_limited",
            "too many requests",
            {
                "Retry-After": str(max(1, round(decision.retry_after_s))),
                "X-RateLimit-Limit": str(s.rate_limit_burst),
                "X-RateLimit-Remaining": "0",
            },
        )
    return p
