from __future__ import annotations

from datetime import datetime
from typing import Any, Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict, EmailStr, Field, field_validator

T = TypeVar("T")


class Page(BaseModel, Generic[T]):
    data: list[T]
    next_cursor: str | None = Field(None, description="pass as ?cursor= to get the next page")


class SignupIn(BaseModel):
    tenant_name: str = Field(min_length=2, max_length=120)
    email: EmailStr
    password: str = Field(min_length=10, max_length=128)


class LoginIn(BaseModel):
    email: EmailStr
    password: str = Field(min_length=1, max_length=128)


class RefreshIn(BaseModel):
    refresh_token: str


class TokenOut(BaseModel):
    access_token: str
    refresh_token: str
    token_type: Literal["bearer"] = "bearer"  # noqa: S105  OAuth token type, not a secret
    expires_in: int


class ApiKeyIn(BaseModel):
    name: str = Field(min_length=1, max_length=80)


class ApiKeyOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    name: str
    prefix: str
    created_at: datetime
    last_used_at: datetime | None
    revoked_at: datetime | None


class ApiKeyCreated(ApiKeyOut):
    key: str = Field(description="shown once; store it now")


class InviteIn(BaseModel):
    email: EmailStr
    password: str = Field(min_length=10, max_length=128)
    role: Literal["admin", "viewer"]


EVENT_TYPE_PATTERN = r"^[a-zA-Z0-9_.\-]{1,100}$"


class EndpointIn(BaseModel):
    url: str = Field(max_length=2048)
    description: str = Field("", max_length=200)
    event_types: list[str] = Field(default_factory=list, max_length=50)

    @field_validator("event_types")
    @classmethod
    def _types(cls, v: list[str]) -> list[str]:
        from .filters import is_valid_filter

        for t in v:
            if not is_valid_filter(t):
                raise ValueError(f"invalid event type filter {t!r} (use exact types, 'order.*' or '*')")
        return sorted(set(v))


class EndpointPatch(BaseModel):
    description: str | None = Field(None, max_length=200)
    event_types: list[str] | None = None
    enabled: bool | None = None


class EndpointOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    url: str
    description: str
    event_types: list[str]
    enabled: bool
    disabled_reason: str | None
    consecutive_failures: int
    circuit_open_until: datetime | None
    created_at: datetime


class EndpointCreated(EndpointOut):
    secret: str = Field(description="signing secret; shown at creation and rotation only")


class EventIn(BaseModel):
    event_type: str = Field(pattern=EVENT_TYPE_PATTERN)
    payload: dict[str, Any]


class EventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    event_type: str
    payload: dict[str, Any]
    idempotency_key: str | None
    created_at: datetime


class EventAccepted(BaseModel):
    id: str
    deliveries: int
    idempotent_replay: bool = False


class AttemptOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    attempt_no: int
    status_code: int | None
    error: str | None
    duration_ms: float
    created_at: datetime


class DeliveryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: str
    event_id: str
    endpoint_id: str
    status: str
    attempts: int
    next_attempt_at: datetime | None
    last_status_code: int | None
    last_error: str | None
    created_at: datetime
    delivered_at: datetime | None


class DeliveryDetail(DeliveryOut):
    attempt_log: list[AttemptOut] = []


class ReplayIn(BaseModel):
    since: datetime = Field(description="re-send events created at or after this time (ISO 8601)")
    until: datetime | None = Field(None, description="optional upper bound; defaults to now")


class ReplayOut(BaseModel):
    endpoint_id: str
    replayed: int
    truncated: bool = Field(description="true if more than the per-call limit matched; call again with a later since")
