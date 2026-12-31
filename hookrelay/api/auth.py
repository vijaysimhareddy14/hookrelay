"""Sign-up, login, refresh, API keys and team members."""

from __future__ import annotations

from datetime import UTC, datetime

import jwt
from fastapi import APIRouter, Depends, Request
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import get_settings
from ..ids import new_id
from ..models import ApiKey, Tenant, User
from ..ratelimit import RateLimiter
from ..security import create_token, decode_token, generate_api_key, hash_password, verify_password
from .deps import Principal, get_session, redis_dep, require_user
from .errors import ApiError
from .schemas import ApiKeyCreated, ApiKeyIn, ApiKeyOut, InviteIn, LoginIn, RefreshIn, SignupIn, TokenOut

router = APIRouter(prefix="/v1", tags=["auth"])

# Compared against when the email doesn't exist, so a wrong email and a wrong
# password take the same time (no user enumeration by timing).
_DUMMY_HASH = hash_password("timing-equaliser-not-a-real-password")


def _tokens(user: User) -> TokenOut:
    return TokenOut(
        access_token=create_token(user.id, user.tenant_id, user.role, "access"),
        refresh_token=create_token(user.id, user.tenant_id, user.role, "refresh"),
        expires_in=get_settings().jwt_access_ttl_s,
    )


@router.post("/auth/signup", response_model=TokenOut, status_code=201)
async def signup(body: SignupIn, session: AsyncSession = Depends(get_session)) -> TokenOut:
    tenant = Tenant(id=new_id("ten"), name=body.tenant_name)
    user = User(
        id=new_id("usr"),
        tenant_id=tenant.id,
        email=body.email.lower(),
        password_hash=hash_password(body.password),
        role="owner",
    )
    session.add_all([tenant, user])
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise ApiError(409, "email_taken", "an account with this email already exists") from exc
    return _tokens(user)


@router.post("/auth/login", response_model=TokenOut)
async def login(
    body: LoginIn, request: Request, session: AsyncSession = Depends(get_session), redis: Redis = Depends(redis_dep)
) -> TokenOut:
    # Brute-force protection: 5 attempts per minute per email+IP.
    ip = request.client.host if request.client else "unknown"
    decision = await RateLimiter(redis, rate_per_s=5 / 60, burst=5).hit(f"login:{body.email.lower()}:{ip}")
    if not decision.allowed:
        raise ApiError(
            429, "rate_limited", "too many login attempts", {"Retry-After": str(max(1, round(decision.retry_after_s)))}
        )
    user = (await session.execute(select(User).where(User.email == body.email.lower()))).scalar_one_or_none()
    ok = verify_password(body.password, user.password_hash if user else _DUMMY_HASH)
    if not user or not ok:
        raise ApiError(401, "invalid_credentials", "email or password is incorrect")
    return _tokens(user)


@router.post("/auth/refresh", response_model=TokenOut)
async def refresh(body: RefreshIn, session: AsyncSession = Depends(get_session)) -> TokenOut:
    try:
        claims = decode_token(body.refresh_token, "refresh")
    except jwt.PyJWTError as exc:
        raise ApiError(401, "unauthorized", f"invalid refresh token: {exc}") from exc
    user = await session.get(User, claims["sub"])
    if user is None:
        raise ApiError(401, "unauthorized", "user no longer exists")
    return _tokens(user)  # role is re-read from the DB, so demotions take effect on refresh


# --- API keys ------------------------------------------------------------------------
@router.post("/api-keys", response_model=ApiKeyCreated, status_code=201, tags=["api-keys"])
async def create_key(
    body: ApiKeyIn, p: Principal = Depends(require_user("admin")), session: AsyncSession = Depends(get_session)
) -> ApiKeyCreated:
    key, prefix, digest = generate_api_key()
    row = ApiKey(id=new_id("key"), tenant_id=p.tenant_id, name=body.name, prefix=prefix, key_hash=digest)
    session.add(row)
    await session.commit()
    return ApiKeyCreated(**ApiKeyOut.model_validate(row).model_dump(), key=key)


@router.get("/api-keys", response_model=list[ApiKeyOut], tags=["api-keys"])
async def list_keys(
    p: Principal = Depends(require_user("viewer")), session: AsyncSession = Depends(get_session)
) -> list[ApiKey]:
    return list(
        (
            await session.execute(
                select(ApiKey).where(ApiKey.tenant_id == p.tenant_id).order_by(ApiKey.created_at.desc())
            )
        ).scalars()
    )


@router.delete("/api-keys/{key_id}", status_code=204, tags=["api-keys"])
async def revoke_key(
    key_id: str, p: Principal = Depends(require_user("admin")), session: AsyncSession = Depends(get_session)
) -> None:
    row = await session.get(ApiKey, key_id)
    if row is None or row.tenant_id != p.tenant_id:
        raise ApiError(404, "not_found", "API key not found")
    row.revoked_at = row.revoked_at or datetime.now(UTC)
    await session.commit()


# --- team members (RBAC) ---------------------------------------------------------------
@router.post("/members", status_code=201, tags=["members"])
async def add_member(
    body: InviteIn, p: Principal = Depends(require_user("owner")), session: AsyncSession = Depends(get_session)
) -> dict:
    user = User(
        id=new_id("usr"),
        tenant_id=p.tenant_id,
        email=body.email.lower(),
        password_hash=hash_password(body.password),
        role=body.role,
    )
    session.add(user)
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise ApiError(409, "email_taken", "an account with this email already exists") from exc
    return {"id": user.id, "email": user.email, "role": user.role}
