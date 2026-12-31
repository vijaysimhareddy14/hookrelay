"""Passwords, JWTs, API keys, webhook signatures and SSRF protection."""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import secrets
import socket
import time
from urllib.parse import urlparse

import bcrypt
import jwt

from .config import get_settings

# --- passwords (bcrypt, cost 12) -----------------------------------------------------


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt(rounds=12)).decode()


def verify_password(password: str, hashed: str) -> bool:
    try:
        return bcrypt.checkpw(password.encode(), hashed.encode())
    except ValueError:
        return False


# --- JWT (short-lived access + long-lived refresh) ----------------------------------

JWT_ALG = "HS256"
JWT_ISSUER = "hookrelay"


def create_token(user_id: str, tenant_id: str, role: str, kind: str = "access") -> str:
    s = get_settings()
    now = int(time.time())
    ttl = s.jwt_access_ttl_s if kind == "access" else s.jwt_refresh_ttl_s
    claims = {
        "sub": user_id,
        "tid": tenant_id,
        "role": role,
        "typ": kind,
        "iss": JWT_ISSUER,
        "iat": now,
        "exp": now + ttl,
        "jti": secrets.token_hex(8),
    }
    return jwt.encode(claims, s.jwt_secret, algorithm=JWT_ALG)


def decode_token(token: str, kind: str = "access") -> dict:
    claims = jwt.decode(
        token,
        get_settings().jwt_secret,
        algorithms=[JWT_ALG],
        issuer=JWT_ISSUER,
        options={"require": ["exp", "sub", "tid", "typ"]},
    )
    if claims.get("typ") != kind:
        raise jwt.InvalidTokenError(f"expected a {kind} token")
    return claims


# --- API keys: random, shown once, stored as SHA-256 --------------------------------

API_KEY_PREFIX = "hr_live_"


def generate_api_key() -> tuple[str, str, str]:
    """Returns (plaintext_key, display_prefix, sha256_hex). A fast hash is fine
    here (unlike passwords) because the key has 256 bits of entropy."""
    key = API_KEY_PREFIX + secrets.token_urlsafe(32)
    return key, key[: len(API_KEY_PREFIX) + 6], hash_api_key(key)


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


# --- Webhook signatures (Standard Webhooks spec) ------------------------------------

SECRET_PREFIX = "whsec_"  # noqa: S105  # nosec B105 - a prefix label, not a secret


def generate_endpoint_secret() -> str:
    return SECRET_PREFIX + base64.b64encode(secrets.token_bytes(24)).decode()


def _secret_bytes(secret: str) -> bytes:
    return base64.b64decode(secret.removeprefix(SECRET_PREFIX))


def sign(msg_id: str, timestamp: int, body: bytes, secret: str) -> str:
    signed = f"{msg_id}.{timestamp}.".encode() + body
    digest = hmac.new(_secret_bytes(secret), signed, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def signature_headers(msg_id: str, body: bytes, secrets_: list[str], now: int | None = None) -> dict[str, str]:
    """During secret rotation the payload is signed with both the new and the old
    secret, so receivers can switch over without dropping a single webhook."""
    ts = int(now if now is not None else time.time())
    return {
        "webhook-id": msg_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": " ".join(sign(msg_id, ts, body, s) for s in secrets_ if s),
    }


class InvalidSignature(Exception):
    pass


def verify(body: bytes, headers: dict[str, str], secret: str, tolerance_s: int = 300, now: int | None = None) -> None:
    """Receiver-side verification. Constant-time compare + replay window."""
    h = {k.lower(): v for k, v in headers.items()}
    try:
        msg_id, ts = h["webhook-id"], int(h["webhook-timestamp"])
        sigs = h["webhook-signature"].split()
    except (KeyError, ValueError) as exc:
        raise InvalidSignature("missing or malformed signature headers") from exc
    now = int(now if now is not None else time.time())
    if abs(now - ts) > tolerance_s:
        raise InvalidSignature("timestamp outside tolerance (possible replay)")
    expected = sign(msg_id, ts, body, secret)
    if not any(hmac.compare_digest(expected, s) for s in sigs):
        raise InvalidSignature("no matching signature")


# --- SSRF protection ------------------------------------------------------------------


class UnsafeURL(ValueError):
    pass


def validate_target_url(url: str, allow_private: bool | None = None) -> None:
    """Customers choose the URLs we POST to. Without this check, someone could
    point an endpoint at 169.254.169.254 (cloud metadata) or an internal service."""
    allow_private = get_settings().allow_private_targets if allow_private is None else allow_private
    parsed = urlparse(url)
    if parsed.scheme not in ("https", "http") or not parsed.hostname:
        raise UnsafeURL("URL must be http(s) with a host")
    if parsed.scheme == "http" and not allow_private:
        raise UnsafeURL("only https:// endpoints are allowed")
    if parsed.username or parsed.password:
        raise UnsafeURL("credentials in URLs are not allowed")
    if allow_private:
        return
    try:
        infos = socket.getaddrinfo(parsed.hostname, parsed.port or 443, proto=socket.IPPROTO_TCP)
    except socket.gaierror as exc:
        raise UnsafeURL(f"cannot resolve {parsed.hostname}") from exc
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if (
            ip.is_private
            or ip.is_loopback
            or ip.is_link_local
            or ip.is_reserved
            or ip.is_multicast
            or ip.is_unspecified
        ):
            raise UnsafeURL(f"{parsed.hostname} resolves to a non-public address")
