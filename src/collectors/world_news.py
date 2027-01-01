"""Optional hourly supplement. One scheduler request, never one per reader."""
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

import requests

from src.collectors.news_api import NewsCollector
from src.utils.redis_cache import redis_cache
from src.utils.provider_health import record

_GROUPS = ("in,lk,np,bd,pk", "gb,fr,de,es,it", "jp,kr,sg,id,th", "us,ca,mx,br,ar",
           "za,ng,ke,eg,ma", "au,nz,ae,sa,tr")


def normalize(row):
    try:
        url = urlsplit(row["url"])
        if url.scheme not in ("http", "https") or not url.hostname or url.username:
            return
        title = row["title"].strip()
        country = row["source_country"].lower()
        if not title or len(country) != 2 or not country.isalpha() or not country.isascii():
            return
        dt = datetime.fromisoformat(row["publish_date"].replace("Z", "+00:00"))
        if dt.tzinfo:
            dt = dt.astimezone(timezone.utc)
        text = str(row.get("text") or "")
        image = row.get("image")
        return dict(title=title, url=row["url"], source=dict(id="worldnews", name=url.hostname),
                    description=text[:500], content=text[:5000], target_country=country,
                    publishedAt=dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    urlToImage=image if isinstance(image, str) and image.startswith(("https://", "http://")) else None)
    except (ValueError, TypeError, AttributeError, KeyError):
        return None


def collect():
    key = os.getenv("WORLDNEWS_API_KEY", "").strip()
    if not key:
        return 0, "disabled"
    client = redis_cache.redis_client
    if client is None:
        return 0, "no_quota_guard"
    try:
        if not client.set("worldnews:hourly:v1", "1", nx=True, ex=3600):
            return 0, "cooldown"
        group = _GROUPS[int(time.time() // 3600) % len(_GROUPS)]
        response = requests.get("https://api.worldnewsapi.com/search-news",
                                params={"language": "en", "source-countries": group, "number": 20,
                                        "sort": "publish-time", "sort-direction": "DESC"},
                                headers={"x-api-key": key}, timeout=(3, 7), allow_redirects=False)
        if response.status_code != 200:
            state = {401: "rejected", 403: "forbidden", 402: "limited", 429: "limited"}.get(response.status_code, "failed")
            if state in ("rejected", "forbidden", "limited"):
                client.expire("worldnews:hourly:v1", 86400)
            record(key, state, 86400 if state != "failed" else 3600)
            return 0, state
        rows = response.json()["news"]
        if not isinstance(rows, list):
            return 0, "failed"
        articles = [a for row in rows if (a := normalize(row))]
        if rows and not articles:
            return 0, "failed"
        collector = NewsCollector()
        count = collector._save_articles(articles)
        if getattr(collector, "save_failed", False):
            return 0, "failed"
        record(key, "accepted", 7200)
        return count, "completed"
    except Exception:
        return 0, "failed"
