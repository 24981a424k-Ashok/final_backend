import redis
import json
import logging
import asyncio
from collections import OrderedDict
from fnmatch import fnmatchcase
from threading import RLock
from typing import Any, Optional
from datetime import datetime, timedelta
from src.config import settings

logger = logging.getLogger(__name__)

class RedisCacheManager:
    def __init__(self):
        self.redis_client = None
        self.is_active = False
        # High-fidelity in-memory cache as backup and local-first store
        self.in_memory_fallback = OrderedDict()
        self._memory_lock = RLock()
        self._memory_limit = 1024
        self._byte_limit = 24 * 1024 * 1024
        self._bytes = 0
        self._init_redis()

    def _init_redis(self):
        if not settings.REDIS_URL:
            logger.info("REDIS_URL environment variable is empty. Caching runs in in-memory fallback mode.")
            return

        try:
            # Parse connection URL with robust connection timeout config
            self.redis_client = redis.from_url(
                settings.REDIS_URL, 
                decode_responses=True, 
                socket_connect_timeout=3,
                socket_timeout=3,
                socket_keepalive=True
            )
            # Test connection
            self.redis_client.ping()
            self.is_active = True
            logger.info("Successfully connected to the remote Redis cache node.")
        except Exception as e:
            logger.warning("Redis connection failed (%s). Using local memory.", type(e).__name__)
            self.redis_client = None
            self.is_active = False

    def _run_sync(self, func, *args, **kwargs):
        """Helper to execute synchronous blocking redis calls in a thread pool executor to avoid blocking FastAPI event loop."""
        loop = asyncio.get_event_loop()
        return loop.run_in_executor(None, lambda: func(*args, **kwargs))

    def _forget(self, key):
        entry = self.in_memory_fallback.pop(key, None)
        if entry is not None:
            self._bytes -= len(entry["data"])

    def _get_memory(self, key):
        with self._memory_lock:
            entry = self.in_memory_fallback.get(key)
            if entry is None:
                return None
            if entry["expires_at"] <= datetime.utcnow():
                self._forget(key)
                return None
            self.in_memory_fallback.move_to_end(key)
        return json.loads(entry["data"])

    async def get(self, key: str) -> Optional[Any]:
        """Asynchronously get value from cache with silent graceful fallbacks."""
        if not self.is_active or not self.redis_client:
            return self._get_memory(key)

        # 2. Query Redis via executor
        try:
            val = await self._run_sync(self.redis_client.get, key)
            if val is not None:
                try:
                    return json.loads(val)
                except (json.JSONDecodeError, TypeError):
                    return val
            return None
        except Exception as e:
            logger.error(f"Redis GET failed for key '{key}': {e}. Falling back to local memory.")
            return self._get_memory(key)

    async def set(self, key: str, value: Any, ttl: int = 300) -> bool:
        """Asynchronously write to cache with a specified TTL."""
        expires_at = datetime.utcnow() + timedelta(seconds=ttl)
        # Store one compact byte string instead of a second mutable object graph.
        # Count and payload limits apply independently per process.
        try:
            serialized = json.dumps(value, default=str, ensure_ascii=False, separators=(",", ":")).encode()
        except (TypeError, ValueError):
            logger.warning("Cannot serialize cache entry")
            return False
        with self._memory_lock:
            self._forget(key)
            if len(serialized) <= self._byte_limit:
                self.in_memory_fallback[key] = {"data": serialized, "expires_at": expires_at}
                self._bytes += len(serialized)
                while self._bytes > self._byte_limit or len(self.in_memory_fallback) > self._memory_limit:
                    self._forget(next(iter(self.in_memory_fallback)))

        if not self.is_active or not self.redis_client:
            return len(serialized) <= self._byte_limit

        try:
            await self._run_sync(self.redis_client.setex, key, ttl, serialized)
            return True
        except Exception as e:
            logger.error(f"Redis SET failed for key '{key}': {e}. Keeping in local memory.")
            return False

    async def delete(self, key: str) -> bool:
        """Asynchronously invalidate a key from all caching layers."""
        with self._memory_lock:
            self._forget(key)

        if not self.is_active or not self.redis_client:
            return True

        try:
            await self._run_sync(self.redis_client.delete, key)
            return True
        except Exception as e:
            logger.error(f"Redis DELETE failed for key '{key}': {e}")
            return False

    async def clear_pattern(self, pattern: str) -> bool:
        """Asynchronously invalidate all keys matching a specific pattern (e.g. 'uniarc:*')."""
        with self._memory_lock:
            for key in list(self.in_memory_fallback):
                if fnmatchcase(key, pattern):
                    self._forget(key)
        if not self.is_active or not self.redis_client:
            return True
        def clear_redis():
            keys = []
            for key in self.redis_client.scan_iter(match=pattern, count=200):
                keys.append(key)
                if len(keys) >= 200:
                    self.redis_client.delete(*keys)
                    keys.clear()
            if keys:
                self.redis_client.delete(*keys)
        try:
            await self._run_sync(clear_redis)
            return True
        except Exception as e:
            logger.error(f"Redis clear_pattern failed for '{pattern}': {e}")
            return False

# Export a single global instance for application-wide sharing
redis_cache = RedisCacheManager()
