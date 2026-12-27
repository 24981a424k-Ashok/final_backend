"""Run with python -B check_reader_visibility.py. No external services or live DB."""
if __name__ != "__main__":
    raise ImportError("Run this isolated regression check as a standalone script")

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import os
from pathlib import Path
import tempfile
from unittest.mock import AsyncMock, Mock, patch

from fastapi.testclient import TestClient


def check():
    from src.database.models import Base, engine, DailyDigest, SessionLocal, RawNews, VerifiedNews
    assert engine.dialect.name == "sqlite"
    assert Path(engine.url.database).resolve().parent == Path(os.environ["DATA_DIR_PATH"]).resolve()
    Base.metadata.create_all(engine)
    from main import app
    from src.delivery import web_dashboard as w
    from src.collectors.ai_tech_collector import AiTechCollector

    # Exercise the real application routes without starting production jobs.
    client = TestClient(app)
    w.ask_model = AsyncMock(return_value="Visible story")
    w._background_update_student_cache = AsyncMock()
    w.universe_collector._fetch_regional_newspapers = AsyncMock(return_value=[])
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    with SessionLocal() as db:
        for i in range(1, 66):
            title = f"AI scholarship for university students {i}"
            url = f"https://example.invalid/story/{i}"
            raw = RawNews(url=url, source_name="Test", url_to_image=None)
            db.add(VerifiedNews(id=i, title=title, raw_news=raw, category="AI Tech" if i <= 5 else "Education",
                                sub_category="News", country="in" if i <= 5 else "us",
                                published_at=now-timedelta(seconds=i), created_at=now-timedelta(seconds=i),
                                impact_score=8, summary_bullets=[title]))
            rows.append(dict(id=i, title=title, url=url, country="in" if i <= 5 else "us", category="Technology"))
        digest = dict(top_stories=rows[:3], premium_intel=rows[:3], breaking_news=rows[:3],
                      countries={"India": rows[:5]}, categories={"Technology": rows[:5]})
        db.add(DailyDigest(is_published=True, date=now, content_json=digest))
        db.commit()

    import main as backend
    from src.database.models import SystemConfig

    async def check_grouped_flags():
        with patch.object(backend, "_read_flags", wraps=backend._read_flags) as reads:
            group = await asyncio.gather(*(backend._request_flags(True) for _ in range(100)))
            assert group == [(False, (now.isoformat(),))] * 100
            assert reads.call_count == 1
            assert await backend._request_flags(False) == (False, None)
            assert reads.call_count == 2
            assert not backend._maintenance_reads

    asyncio.run(check_grouped_flags())
    with SessionLocal() as db:
        db.add(SystemConfig(config_key="maintenance_mode", config_value="true"))
        db.commit()
    for path in ("bootstrap", "cycle", "intel", "ai-briefs", "get-student-news", "markets"):
        assert client.get("/api/v2/" + path).status_code == 503
    with SessionLocal() as db:
        db.query(SystemConfig).filter_by(config_key="maintenance_mode").delete()
        db.commit()
    assert client.get("/api/v2/cycle").json()["cycle_id"] == now.isoformat()
    print("PASS grouped edition reads and immediate maintenance changes")

    def get(path):
        response = client.get("/api/" + path)
        assert response.status_code == 200, (path, response.status_code)
        payload = response.json()
        assert payload.get("status") != "error", (path, payload.get("message"))
        return payload

    def ids(items):
        return [int(item["id"]) for item in items]

    def lists():
        home = get("v2/bootstrap")["digest"]
        assert get("v2/cycle")["cycle_id"] == now.isoformat()
        return {
            "Home": ids(home["top_stories"]),
            "Breaking": ids(home["breaking_news"]),
            "Home by country": ids(get("v2/bootstrap?country=India")["digest"]["top_stories"]),
            "Intel": ids(get("v2/intel")["articles"]),
            "Briefs": ids(get("v2/ai-briefs?filter=News&page_size=2")["articles"]),
            "Home pagination": ids(get("more-stories/top_stories/0")["stories"]),
            "Filtered pagination": ids(get("more-stories/technology/0")["stories"]),
            "Country pagination": ids(get("more-stories/top_stories/0?country=India")["stories"]),
            "Universe": ids(get("v2/universe/news?country=India&lang=english")["news"]["top_stories"]),
            "Students": ids(get("v2/get-student-news?country=India")["articles"]),
            "Agent": ids(get("v2/get-personal-news?query=scholarship")["articles"]),
        }

    try:
        for name, values in lists().items():
            assert {1, 2}.issubset(values), (name, values)
        with SessionLocal() as db:
            db.get(VerifiedNews, 1).archived_at = now
            db.get(VerifiedNews, 2).is_fake = True
            db.commit()
        for phase in ("warm", "cold"):
            for name, values in lists().items():
                assert not {1, 2}.intersection(values) and 3 in values, (phase, name, values)
            page = get("v2/ai-briefs?filter=News&page_size=2")
            assert page["total"] == 3 and page["has_more"] and ids(page["articles"]) == [3, 4]
            last = get("v2/ai-briefs?filter=News&page_size=2&page=2")
            assert not last["has_more"] and ids(last["articles"]) == [5]
            w._ready_feeds.clear()
            w._AI_BRIEFS_CACHE.clear()
            w.redis_cache.in_memory_fallback.clear()
            print(phase, "cache checks passed")

        for ref in (1, 2, "2", 999, rows[0]["url"], rows[1]["url"]):
            if str(ref).isdigit():
                assert client.get(f"/api/article/{ref}").status_code == 404
            for route in ("/api/chat", "/api/v2/chat"):
                r = client.post(route, json=dict(query="Explain", article_id=ref, context="stale text"))
                assert r.status_code == 404, (route, ref, r.status_code)
        w.ask_model.assert_not_awaited()
        assert client.post("/api/v2/chat", json=dict(query="Explain", article_id="3")).status_code == 200
        w.ask_model.assert_awaited_once()
        from src.collectors.feed_images import feed_image
        assert feed_image(dict(content='<img src="https://example.invalid/image.jpg">')) == "https://example.invalid/image.jpg"
        for ref in (0, "https://example.invalid/external"):
            assert client.post("/api/v2/chat", json=dict(query="Explain", article_id=ref, context="External")).status_code == 200

        collected = ids(get("v2/bootstrap")["digest"]["top_stories"])
        for _ in range(5):
            page = get(f"more-stories/top_stories/{len(collected)}")
            collected.extend(ids(page["stories"]))
            if not page["has_more"]:
                break
        assert sorted(collected) == list(range(3, 66)), collected
        print("Chat, article access, counts and 63 unique eligible stories passed")

        provider = [
            dict(id=0, title="Scholarships for students in " + country, country=country,
                 url="https://example.invalid/" + country, summary="Applications open")
            for country in ("us", "in")
        ]
        with patch.object(w, "_fetch_newsdata_student_articles", AsyncMock(return_value=provider)):
            with SessionLocal() as db:
                data = asyncio.run(w._update_student_cache_if_needed(db, force=True, country="India"))
        assert data["articles"] and all(a["country"] == "in" for a in data["articles"])
        assert any(a["id"] == 0 for a in data["articles"])
        assert get("v2/get-student-news?country=Global")["articles"]

        from src.collectors.feed_images import article_image
        assert article_image({"image_url":"None", "thumbnail":{"src":"//example.invalid/t.jpg"}}) == "https://example.invalid/t.jpg"
        assert article_image({"image":"javascript:bad"}) is None
        assert article_image({"image":"demo.jpg"}) == "/static/demo.jpg"
        assert feed_image({"image":"null", "links":[{"rel":"enclosure","href":"https://example.invalid/p.jpg"}]}) == "https://example.invalid/p.jpg"
        def brief_photo():
            return next(x["image_url"] for x in get("v2/ai-briefs")["articles"] if x["id"] == 3)
        assert not brief_photo()
        collector = AiTechCollector()
        for method in ("_fetch_hackernews", "_fetch_arxiv", "_fetch_huggingface_papers",
                       "_fetch_papers_with_code", "_fetch_product_hunt"):
            setattr(collector, method, Mock(return_value=[]))
        collector._fetch_rss_feeds = Mock(return_value=[dict(rows[2], image_url='None'), dict(rows[2], thumbnail="https://example.invalid/3.jpg")])
        collector._is_ai_relevant = Mock(return_value=True)
        collector._summarize_batch = Mock(side_effect=AssertionError("existing article was summarized again"))
        assert collector.fetch_and_save() == 0
        with SessionLocal() as db:
            assert db.get(VerifiedNews, 3).image_url == "https://example.invalid/3.jpg"
        assert brief_photo() == "https://example.invalid/3.jpg"
        print("Country isolation, global Students and publisher image recovery passed")
    finally:
        client.close()
        engine.dispose()


logging.disable(logging.CRITICAL)
with tempfile.TemporaryDirectory() as directory, patch("dotenv.load_dotenv", return_value=False):
    os.environ.update(PYTHON_DOTENV_DISABLED="1", DATA_DIR_PATH=directory,
                      DATABASE_URL="sqlite:///" + (Path(directory)/"reader.db").as_posix(),
                      REDIS_URL="", SENTRY_DSN="", ADMIN_JWT_SECRET=os.urandom(32).hex())
    from loguru import logger
    try:
        check()
    finally:
        logger.remove()
