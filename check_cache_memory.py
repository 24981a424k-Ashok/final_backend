"""Check process-cache payload limits, mutation isolation and TTL offline."""
import asyncio
from unittest.mock import patch
from src.utils.redis_cache import RedisCacheManager


async def main():
    with patch.object(RedisCacheManager, "_init_redis"):
        cache = RedisCacheManager()
    cache._byte_limit = 30
    value = {"test": [1]}
    assert await cache.set("first", value)
    value["test"].append(2)
    copy = await cache.get("first")
    assert copy == {"test": [1]}
    copy.clear()
    assert await cache.get("first") == {"test": [1]}
    await cache.set("second", "x" * 10)
    await cache.get("first")
    await cache.set("third", "x" * 11)
    assert await cache.get("second") is None
    assert await cache.get("first") == {"test": [1]}
    assert not await cache.set("first", "x" * 31)
    assert await cache.get("first") is None
    await cache.delete("third")
    assert cache._bytes == 0
    await cache.set("expiring", 2, ttl=0)
    assert await cache.get("expiring") is None and cache._bytes == 0
    await cache.set("item:1", "a")
    await cache.set("item:2", "b")
    await cache.clear_pattern("item:*")
    assert not cache.in_memory_fallback and cache._bytes == 0
    print("PASS cache memory and isolation")


asyncio.run(main())
