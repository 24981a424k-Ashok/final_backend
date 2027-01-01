"""Offline provider regression tests. No live keys, downloads or Postgres writes."""
import asyncio
import importlib
import os
from unittest.mock import patch, Mock
from concurrent.futures import ThreadPoolExecutor

from src.collectors import news_budget as budget
from src.collectors.gnews_collector import GNewsCollector
from src.collectors.news_api import NewsCollector
from src.delivery import student_jobs as jobs
from src.utils.redis_cache import redis_cache


def opt_in():
    from src.config import settings
    with patch.dict(os.environ, {"NEWS_API_KEY":"sample", "GNEWS_API_KEY":"sample",
                                 "GNEWS_API_KEY_2":"second", "NEWS_API_KEY_1":"second"}):
        for value in (None, "0", "unexpected", "1"):
            for flag in ("NEWS_API_ENABLED", "GNEWS_ENABLED"):
                if value is None:
                    os.environ.pop(flag, None)
                else:
                    os.environ[flag] = value
            importlib.reload(settings)
            expected = value == "1"
            assert bool(settings.NEWS_API_KEYS) == expected
            assert bool(settings.NEWS_API_KEY) == expected
            assert bool(settings.GNEWS_API_KEY) == expected
            assert bool(settings.GNEWS_API_KEY_2) == expected
    importlib.reload(settings)
    print("PASS provider keys stay off unless explicitly enabled")


def news():
    with patch.object(redis_cache, "redis_client", None), patch.object(budget, "_until", {}):
        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(lambda i: budget.claim("test", ["fixture"], 3600), range(1000)))
        assert results.count(("fixture", None)) == 1
        assert results.count((None, "cooldown")) == 999
        with patch("time.time", return_value=900000) as now:
            for cls in (GNewsCollector, NewsCollector):
                collector = cls()
                collector.api_keys = collector.keys = ["fixture"]
                run = (lambda: collector.fetch_country_news(["jp"])) if cls is GNewsCollector else collector.fetch_recent_news
                response = Mock(status_code=200)
                response.json.return_value = {"status": "ok", "articles": [
                    {"title": "Local report", "url": "https://example.invalid/1"},
                    None, {"title": "Removed", "url": "file:///test"}]}
                with patch("requests.get", return_value=response) as request, patch.object(
                        collector, "_save_articles", return_value=1) as save:
                    assert run() == 1
                    assert len(save.call_args.args[0]) == 1
                    assert run() == 0 and collector.last_fetch_status == "cooldown"
                    assert request.call_count == 1 and request.call_args.kwargs["allow_redirects"] is False
                    assert "fixture" not in str(request.call_args.kwargs["params"])
                    now.return_value += 900
                    response.status_code = 429
                    assert run() == 0 and collector.last_fetch_status == "limited"
                    now.return_value += 900
                    assert run() == 0 and collector.last_fetch_status == "paused"
                    assert request.call_count == 2
                    collector.api_keys = collector.keys = ["replacement"]
                    response.status_code = 200
                    assert run() == 1
    print("PASS 1000-way guard, NewsAPI and GNews parsing, quota pause and replacement")


def storage():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from src.database.models import RawNews
    engine = create_engine("sqlite://")
    RawNews.__table__.create(engine)
    session = sessionmaker(bind=engine)
    with patch("src.collectors.news_api.SessionLocal", session), patch(
            "src.collectors.gnews_collector.SessionLocal", session):
        for idx, collector in enumerate((NewsCollector(), GNewsCollector())):
            row = dict(title="Local headline", source={"name":"Local"}, url=f"https://example.invalid/{idx}",
                       publishedAt="2026-12-01T12:00:00+03:00", target_country="jp")
            args = ["jp"] if idx else []
            bad = dict(row, url=row["url"] + "/bad", publishedAt="invalid")
            assert collector._save_articles([row, row, bad], *args) == 1
            assert collector._save_articles([row], *args) == 0
    with session() as db:
        rows = db.query(RawNews).all()
        assert len(rows) == 2 and all(r.country == "jp" and r.published_at.hour == 9 for r in rows)
    engine.dispose()
    print("PASS isolated provider storage, duplicate and malformed article rejection, country and UTC")


async def search():
    from fastapi import Response
    row = {"job_title": "Software internship", "job_apply_link": "https://example.invalid/apply",
           "job_location": "India", "employer_name": "Local test"}
    response = Mock(status_code=200)
    response.json.return_value = {"status": "OK", "data": {"cursor": "unused", "jobs": [row]}}
    req = Mock(headers={})
    req.client.host = "127.0.0.1"
    async def run(**flags):
        return await jobs.jobs(req, Response(), "developer", "India", "", "internship", **flags)
    with patch.dict(os.environ, {"RAPIDAPI_KEY":"mock", "JSEARCH_ENABLED":"1", "ADZUNA_APP_ID":"mock",
                                 "ADZUNA_APP_KEY":"mock", "JOOBLE_API_KEY":""}), patch("requests.get", return_value=response) as get:
        first = await run(quick=True)
        assert first["more_sources"] and "JSearch" not in first["providers"]
        assert get.call_count == 1
        results = await asyncio.gather(*(run(jsearch_only=True) for _ in range(10)))
        assert get.call_count == 2 and get.call_args.args[0].endswith("/search-v2")
        assert all(r["jobs"][0]["location"] == "India" and r["providers"] == {"JSearch":"ok"} for r in results)
        assert not results[0]["more_sources"]
        assert get.call_args.kwargs["params"]["num_pages"] == 1
        assert (await run())["jobs"][0]["company"] == "Local test" and get.call_count == 2
    print("PASS progressive jobs, v2 envelope, 10 overlapping requests, cache and legacy client")


if __name__ == "__main__":
    assert not redis_cache.is_active, "Run with an isolated empty cache"
    opt_in()
    news()
    storage()
    asyncio.run(search())
