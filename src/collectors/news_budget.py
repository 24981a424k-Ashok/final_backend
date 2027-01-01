"""Coordinate scheduled news requests across workers without storing secrets."""
from threading import Lock
import time

from src.utils.provider_health import identity
from src.utils.redis_cache import redis_cache

_guard = Lock()
_until = {}


def _reserve(name, seconds, *, replace=False):
    client = redis_cache.redis_client
    if client is not None:
        return bool(client.set(name, "1", ex=seconds, nx=not replace))
    with _guard:
        now = time.time()
        if not replace and _until.get(name, 0) > now:
            return False
        _until[name] = now + seconds
        return True


def _paused(name):
    client = redis_cache.redis_client
    return bool(client.get(name)) if client is not None else _until.get(name, 0) > time.time()


def claim(provider, keys, now):
    """At most one call per provider per UTC quarter hour, even on failures."""
    keys = list(dict.fromkeys(k for k in keys if k))
    if not keys:
        return None, "skipped"
    first = (now // 900) % len(keys)
    for key in keys[first:] + keys[:first]:
        if not _paused(provider + ":pause:" + identity(key)):
            if _reserve(provider + ":request:v2", 900 - now % 900):
                return key, None
            return None, "cooldown"
    return None, "paused"


def pause(provider, key, seconds):
    _reserve(provider + ":pause:" + identity(key), seconds, replace=True)
