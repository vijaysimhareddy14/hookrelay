"""Token-bucket rate limiter and daily usage quota in Redis.

A Lua script makes read-refill-consume atomic, so it is correct with any
number of API replicas sharing one Redis.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis

_LUA = """
local key = KEYS[1]
local rate = tonumber(ARGV[1])      -- tokens per second
local burst = tonumber(ARGV[2])     -- bucket size
local now = tonumber(ARGV[3])       -- ms
local cost = tonumber(ARGV[4])
local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst
local ts = tonumber(state[2]) or now
tokens = math.min(burst, tokens + (now - ts) * rate / 1000)
local allowed = 0
local retry_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - tokens) * 1000 / rate)
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil(burst * 1000 / rate) + 1000)
return {allowed, math.floor(tokens), retry_ms}
"""


@dataclass
class Decision:
    allowed: bool
    remaining: int
    retry_after_s: float


class RateLimiter:
    def __init__(self, redis: Redis, rate_per_s: float, burst: int):
        self.redis, self.rate, self.burst = redis, rate_per_s, burst
        self._script = redis.register_script(_LUA)

    async def hit(self, key: str, cost: int = 1) -> Decision:
        allowed, remaining, retry_ms = await self._script(
            keys=[f"hookrelay:rl:{key}"], args=[self.rate, self.burst, int(time.time() * 1000), cost]
        )
        return Decision(bool(allowed), int(remaining), int(retry_ms) / 1000)


# Increment only if under the limit, so rejected requests don't use up quota.
_QUOTA_LUA = """
local used = tonumber(redis.call('GET', KEYS[1]) or '0')
local limit = tonumber(ARGV[1])
if used + 1 > limit then
  return {0, used}
end
used = redis.call('INCR', KEYS[1])
if used == 1 then
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return {1, used}
"""


@dataclass
class QuotaDecision:
    allowed: bool
    used: int
    limit: int
    resets_in_s: int


class DailyQuota:
    """Fixed-window counter per tenant per UTC day (a billing-style limit, unlike
    the token bucket, which smooths bursts)."""

    def __init__(self, redis: Redis, limit: int):
        self.redis, self.limit = redis, limit
        self._script = redis.register_script(_QUOTA_LUA)

    async def consume(self, tenant_id: str, now: datetime | None = None) -> QuotaDecision:
        now = now or datetime.now(UTC)
        midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        resets_in = max(1, int((midnight - now).total_seconds()))
        key = f"hookrelay:quota:{tenant_id}:{now:%Y%m%d}"
        allowed, used = await self._script(keys=[key], args=[self.limit, resets_in + 3600])
        return QuotaDecision(bool(allowed), int(used), self.limit, resets_in)
