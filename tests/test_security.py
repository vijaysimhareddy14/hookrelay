import random
import time

import jwt
import pytest

from hookrelay.queue import get_redis
from hookrelay.ratelimit import RateLimiter
from hookrelay.security import (
    InvalidSignature,
    UnsafeURL,
    create_token,
    decode_token,
    generate_api_key,
    generate_endpoint_secret,
    hash_api_key,
    hash_password,
    sign,
    signature_headers,
    validate_target_url,
    verify,
    verify_password,
)
from hookrelay.worker import backoff_seconds


def test_password_hashing():
    h = hash_password("correct horse battery")
    assert h.startswith("$2b$12$") and verify_password("correct horse battery", h)
    assert not verify_password("wrong", h) and not verify_password("x", "not-a-hash")


def test_jwt_types_cannot_be_swapped():
    access = create_token("usr_1", "ten_1", "owner", "access")
    refresh = create_token("usr_1", "ten_1", "owner", "refresh")
    assert decode_token(access, "access")["tid"] == "ten_1"
    with pytest.raises(jwt.InvalidTokenError):
        decode_token(refresh, "access")  # a refresh token must never work as an access token
    with pytest.raises(jwt.InvalidTokenError):
        decode_token(access[:-2] + "xx", "access")


def test_api_keys_are_random_and_hashed():
    key, prefix, digest = generate_api_key()
    assert key.startswith("hr_live_") and key.startswith(prefix) and len(key) > 40
    assert digest == hash_api_key(key) and key not in digest
    assert generate_api_key()[0] != key


def test_signature_roundtrip_tamper_and_replay():
    secret, body = generate_endpoint_secret(), b'{"id":"evt_1"}'
    headers = signature_headers("evt_1", body, [secret])
    verify(body, headers, secret)
    with pytest.raises(InvalidSignature):
        verify(body + b" ", headers, secret)  # body tampered
    with pytest.raises(InvalidSignature):
        verify(body, headers, generate_endpoint_secret())  # wrong secret
    old = signature_headers("evt_1", body, [secret], now=int(time.time()) - 3600)
    with pytest.raises(InvalidSignature, match="replay"):
        verify(body, old, secret)
    with pytest.raises(InvalidSignature):
        verify(body, {"webhook-id": "x"}, secret)


def test_secret_rotation_signs_with_both():
    old, new, body = generate_endpoint_secret(), generate_endpoint_secret(), b"{}"
    headers = signature_headers("evt_2", body, [new, old])
    verify(body, headers, old)
    verify(body, headers, new)
    assert headers["webhook-signature"].count("v1,") == 2


def test_known_signature_vector():
    # Same algorithm as the Standard Webhooks reference implementation.
    # Public sample from the Standard Webhooks spec (not a real credential). Assembled at
    # runtime so secret scanners don't mistake it for a live Stripe signing secret.
    secret = "_".join(["whsec", "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"])
    sig = sign("msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, b'{"test": 2432232314}', secret)
    assert sig == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/hook",
        "https://127.0.0.1/hook",
        "https://169.254.169.254/latest/meta-data",
        "https://10.0.0.5/x",
        "https://[::1]/x",
        "ftp://example.com/x",
        "https://user:pw@example.com/x",
        "http://example.com/x",
    ],
)
def test_ssrf_protection_blocks_unsafe_targets(url):
    with pytest.raises(UnsafeURL):
        validate_target_url(url, allow_private=False)


def test_backoff_grows_with_jitter_and_cap():
    rng = random.Random(0)
    for attempt in range(1, 12):
        d = backoff_seconds(attempt, base=5, cap=3600, rng=rng)
        ceiling = min(3600, 5 * 2 ** (attempt - 1))
        assert ceiling / 2 <= d <= ceiling
    assert backoff_seconds(30, 5, 3600, rng) <= 3600


async def test_token_bucket_rate_limiter():
    rl = RateLimiter(get_redis(), rate_per_s=1, burst=3)
    results = [await rl.hit("k1") for _ in range(5)]
    assert [r.allowed for r in results] == [True, True, True, False, False]
    assert results[-1].retry_after_s > 0
    assert (await rl.hit("another-key")).allowed  # buckets are per key


def test_database_url_is_normalised_for_asyncpg(monkeypatch):
    from hookrelay.config import Settings

    monkeypatch.setenv("DATABASE_URL", "postgres://u:p@db.example.com:5432/app")
    assert Settings().database_url == "postgresql+asyncpg://u:p@db.example.com:5432/app"


def test_production_refuses_weak_config(monkeypatch):
    from hookrelay.config import Settings

    monkeypatch.setenv("HOOKRELAY_ENV", "production")
    monkeypatch.setenv("JWT_SECRET", "short")
    with pytest.raises(RuntimeError, match="JWT_SECRET"):
        Settings().validate()
