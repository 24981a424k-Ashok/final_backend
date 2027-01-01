"""Observe provider traffic without sending probes or storing credentials."""
import os
import asyncio
import hashlib
import time

from src.utils.redis_cache import redis_cache

_recent = {}


def identity(key):
    return "uniarc:provider:" + hashlib.sha256(key.encode()).hexdigest()


def record(key, state, ttl=1800):
    if not isinstance(key, str) or not key:
        return
    name = identity(key)
    now = time.time()
    previous, until = _recent.get(name, ("", 0))
    if previous == state and now < until:
        return
    _recent[name] = (state, now + min(ttl, 60))
    item = {"status": state, "observed_at": int(now)}
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(redis_cache.set(name, item, ttl=max(1, int(ttl))))
    else:
        loop.create_task(redis_cache.set(name, item, ttl=max(1, int(ttl))))


async def provider_report():
    from src.config import settings
    report = {"status": "success", "total": 0}
    for provider, keys in (("openai", settings.OPENAI_API_KEYS), ("groq", settings.GROQ_API_KEYS),
                           ("newsapi", settings.NEWS_API_KEYS),
                           ("gnews", [settings.GNEWS_API_KEY, settings.GNEWS_API_KEY_2]),
                           ("worldnews", [os.getenv("WORLDNEWS_API_KEY")])):
        keys = list(dict.fromkeys(k for k in keys if k))
        events = await asyncio.gather(*(redis_cache.get(identity(k)) for k in keys))
        entries = [{"index": i, "status": (event or {}).get("status", "unverified"),
                    "observed_at": (event or {}).get("observed_at")}
                   for i, event in enumerate(events, 1)]
        report[provider] = {"count": len(entries), "keys": entries}
        report["total"] += len(entries)
    return report
