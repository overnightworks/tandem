"""A read of the keys an app leaves on the server."""

from redis.asyncio import Redis

from tests.support.redis_client import typed_redis


async def keys_of(observer: Redis, key_prefix: str) -> set[str]:
    """Every key of the app of `key_prefix` on the server."""
    return {key async for key in typed_redis(observer).scan_iter(match=f"{key_prefix}:*")}
