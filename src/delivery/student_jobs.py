"""On-demand searches. No background crawling or paid retries."""
import asyncio
import time
from collections import OrderedDict
import hashlib
import os
import re
import html
import ipaddress
from datetime import datetime, timezone
from urllib.parse import urlsplit

import requests
from fastapi import APIRouter, Request, Query, HTTPException, Response
from src.config.countries import normalize_country
from src.delivery.feed_features import cached_result
from src.utils.redis_cache import redis_cache

router = APIRouter()
LOCALES = {"in":"en_IN", "us":"en_US", "gb":"en_GB", "ca":"en_CA", "au":"en_AU",
           "de":"de_DE", "fr":"fr_FR", "es":"es_ES", "it":"it_IT", "br":"pt_BR", "jp":"ja_JP"}
_local_counts = OrderedDict()


async def allowed(bucket, seconds, maximum):
    key = f"uniarc:job-limit:{bucket}:{int(time.time()) // seconds}"
    client = redis_cache.redis_client
    if redis_cache.is_active and client:
        def increment():
            with client.pipeline() as pipe:
                return pipe.incr(key).expire(key, seconds + 1).execute()[0]
        try:
            return await asyncio.to_thread(increment) <= maximum
        except Exception:
            return False
    _local_counts[key] = _local_counts.get(key, 0) + 1
    if len(_local_counts) > 2048:
        _local_counts.popitem(last=False)
    return _local_counts[key] <= maximum

NAMES = {"internship": "internship", "job": "entry level"}
ENTRY = re.compile(r"\b(?:interns?|internships?|trainees?|apprentice\w*|graduate\w*|freshers?|entry[ -]level|junior|students?|co-op|campus|no experience)\b", re.I)
SENIOR = re.compile(r"\b(?:sr\.?|senior|principal|director|lead|manager|head)\b", re.I)
INTERN = re.compile(r"\b(?:interns?|internships?|co-op)\b", re.I)


def clean(value):
    return " ".join(re.sub("<[^>]*>", " ", html.unescape(str(value or ""))).split())[:180]


def normalize(source, row, kind):
    title = clean(row.get("job_title") or row.get("title"))
    label = title + " " + clean(row.get("job_employment_type") or row.get("type"))
    if not title or SENIOR.search(title) or not ENTRY.search(label):
        return
    if bool(INTERN.search(label)) != (kind == "internship"):
        return
    url = row.get("job_apply_link") or row.get("redirect_url") or row.get("link") or row.get("url")
    if not isinstance(url, str) or re.search(r"[\s\\]", url):
        return
    parsed = urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username:
        return
    company = row.get("company") or row.get("employer_name")
    location = row.get("location") or row.get("locations") or row.get("job_location") or row.get("job_city")
    def display(v):
        return clean(v.get("display_name") if isinstance(v, dict) else v)
    expiry = row.get("job_offer_expiration_datetime_utc") or row.get("job_expiration_datetime_utc") or row.get("expires_at")
    deadline = None
    if expiry:
        try:
            end = datetime.fromisoformat(str(expiry).replace("Z", "+00:00"))
            if end.tzinfo:
                deadline = end.astimezone(timezone.utc).isoformat()
        except ValueError:
            pass
    return dict(id=hashlib.sha256(url.encode()).hexdigest()[:24], title=title, company=display(company),
                location=display(location), url=url, provider=source, expires_at=deadline, kind=kind)


def fetch(source, code, terms, location, ip, agent):
    env = os.environ
    if source == "Jooble":
        r = requests.post("https://jooble.org/api/" + env["JOOBLE_API_KEY"],
                          json={"keywords": terms, "location": location or "India", "page": "1"},
                          timeout=(2, 4), allow_redirects=False)
        field = "jobs"
    elif source == "Adzuna":
        r = requests.get(f"https://api.adzuna.com/v1/api/jobs/{code}/search/1",
                         params=dict(app_id=env["ADZUNA_APP_ID"], app_key=env["ADZUNA_APP_KEY"],
                                     what=terms, where=location, results_per_page=20),
                         timeout=(2, 4), allow_redirects=False)
        field = "results"
    elif source == "JSearch":
        r = requests.get("https://jsearch.p.rapidapi.com/search-v2",
                         headers={"X-RapidAPI-Key": env["RAPIDAPI_KEY"], "X-RapidAPI-Host":"jsearch.p.rapidapi.com"},
                         params=dict(query=(terms+" "+location).strip(), country=code, num_pages=1),
                         timeout=(2, 8), allow_redirects=False)
        field = "data"
    else:
        r = requests.get("https://search.api.careerjet.net/v4/query", auth=(env["CAREERJET_API_KEY"], ""),
                         params=dict(locale_code=LOCALES[code], keywords=terms, location=location,
                                     user_ip=ip, user_agent=agent), timeout=(2, 4), allow_redirects=False)
        field = "jobs"
    if r.status_code != 200:
        return str(r.status_code), []
    data = r.json()
    rows = data.get(field) if isinstance(data, dict) else None
    if source == "JSearch" and isinstance(rows, dict):
        rows = rows.get("jobs")
    return ("ok", rows[:50]) if isinstance(rows, list) else ("unavailable", [])


@router.get("/api/v2/student/jobs")
async def jobs(request: Request, response: Response, q: str = Query("", max_length=80),
               country: str = "India", location: str = Query("", max_length=70),
               kind: str = Query("internship", pattern="^(internship|job)$"), careerjet: bool = False,
               quick: bool = False, jsearch_only: bool = False):
    response.headers["Cache-Control"] = "private, no-store"
    name, _, _, code = normalize_country(country)
    if not code or code == "global":
        raise HTTPException(422, "Select a supported job country.")
    terms = " ".join((q+" "+NAMES[kind]).casefold().split())
    location = " ".join(location.split())
    sources = []
    if code == os.getenv("JOOBLE_COUNTRY", "in") and os.getenv("JOOBLE_API_KEY"):
        sources.append("Jooble")
    if os.getenv("ADZUNA_APP_ID") and os.getenv("ADZUNA_APP_KEY") and code in "au at be br ca fr de in it nl nz pl sg za es gb us".split():
        sources.append("Adzuna")
    if os.getenv("RAPIDAPI_KEY") and os.getenv("JSEARCH_ENABLED", "1") == "1":
        sources.append("JSearch")
    ip = request.client.host if request.client else ""
    if not await allowed(hashlib.sha256(ip.encode()).hexdigest(), 60, 15):
        raise HTTPException(429, "Please wait a minute before another job search.")
    agent = request.headers.get("user-agent", "")[:300]
    try:
        public = ipaddress.ip_address(ip).is_global
    except ValueError:
        public = False
    if careerjet and code in LOCALES and os.getenv("CAREERJET_API_KEY") and public and agent:
        sources.append("Careerjet")
    # Older clients request all sources together. Newer clients can display
    # local results first, then request only the slower RapidAPI source.
    if jsearch_only:
        sources = [s for s in sources if s == "JSearch"]
    more = quick and len(sources) > 1 and "JSearch" in sources
    if more:
        sources.remove("JSearch")
    if not sources:
        raise HTTPException(503, "No job provider is configured for this country.")
    async def search(source):
        suffix = repr((source, code, terms, kind, location.casefold(), "v2" if source == "JSearch" else ""))
        key = "uniarc:jobs:" + hashlib.sha256(suffix.encode()).hexdigest()
        async def load():
            if await redis_cache.get("jobs:pause:"+source):
                return {"status":"paused","items":[]}
            default_limit = {"Jooble": "90", "JSearch": "5"}.get(source, "100")
            try:
                limit = int(os.getenv(source.upper()+"_DAILY_LIMIT", default_limit))
            except ValueError:
                return {"status": "invalid_limit", "items": []}
            if not await allowed(source, 86400, limit):
                return {"status": "daily_limit", "items": []}
            try:
                status, rows = await asyncio.wait_for(
                    asyncio.to_thread(fetch, source, code, terms, location, ip, agent), 10 if source == "JSearch" else 7)
                if status in ("401", "403", "404", "429"):
                    await redis_cache.set("jobs:pause:"+source, True, ttl=900)
                items = []
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    try:
                        item = normalize(source, row, kind)
                    except (ValueError, TypeError):
                        continue
                    if item:
                        items.append(item)
                return {"status":status,"items":items}
            except (TimeoutError, requests.RequestException, ValueError, KeyError):
                return {"status":"unavailable","items":[]}
        # Careerjet results correspond to an individual user action.
        async def shared_load():
            # The usual in-flight cache coordinates only one web worker.
            # A short Redis lease prevents spending three credits for one query.
            client = redis_cache.redis_client
            if source == "JSearch" and client is not None:
                try:
                    if not await asyncio.to_thread(client.set, key+":busy", "1", ex=15, nx=True):
                        for _ in range(42):
                            await asyncio.sleep(0.25)
                            cached = await redis_cache.get(key)
                            if cached is not None:
                                return cached
                        return None
                    cached = await redis_cache.get(key)
                    if cached is not None:
                        return cached
                except Exception:
                    return None
            return await load()
        if source == "Careerjet":
            return await load()
        result = await cached_result(key, 900, shared_load)
        return result or {"status":"unavailable", "items":[]}
    batches = await asyncio.gather(*(search(source) for source in sources))
    states = {s: b["status"] for s,b in zip(sources,batches)}
    if careerjet and "Careerjet" not in states:
        states["Careerjet"] = "unavailable"
    unique = {}
    now = datetime.now(timezone.utc)
    for batch in batches:
        for item in batch["items"]:
            if item["expires_at"] and datetime.fromisoformat(item["expires_at"]) <= now:
                continue
            identity = tuple(item[k].casefold() for k in ("title","company","location")) if item["company"] else item["id"]
            if identity not in unique or (item["expires_at"] and not unique[identity]["expires_at"]):
                unique[identity] = item
    return {"country": name, "more_sources": more, "providers": states, "jobs": list(unique.values())[:40]}
