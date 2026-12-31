"""Redis Streams work queue + a sorted set for delayed retries."""

from __future__ import annotations

from functools import lru_cache

from redis.asyncio import Redis

from .config import get_settings

STREAM = "hookrelay:deliveries"
GROUP = "workers"
RETRY_ZSET = "hookrelay:retries"

# Atomically move due retries from the sorted set onto the stream, so two
# schedulers can never enqueue the same retry twice.
_PROMOTE_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, id in ipairs(due) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('XADD', KEYS[2], '*', 'delivery_id', id)
end
return #due
"""


@lru_cache(maxsize=1)
def get_redis() -> Redis:
    return Redis.from_url(get_settings().redis_url, decode_responses=True, health_check_interval=30)


async def ensure_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except Exception as exc:  # BUSYGROUP: already exists
        if "BUSYGROUP" not in str(exc):
            raise


async def enqueue(redis: Redis, delivery_id: str) -> None:
    await redis.xadd(STREAM, {"delivery_id": delivery_id}, maxlen=1_000_000, approximate=True)


async def schedule_retry(redis: Redis, delivery_id: str, at_epoch: float) -> None:
    await redis.zadd(RETRY_ZSET, {delivery_id: at_epoch})


async def promote_due(redis: Redis, now_epoch: float, limit: int = 500) -> int:
    script = redis.register_script(_PROMOTE_LUA)
    return int(await script(keys=[RETRY_ZSET, STREAM], args=[now_epoch, limit]))
