"""Offline mobile API contract. Run python -B check_mobile_release.py from the backend."""
import logging
import os
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

from fastapi.testclient import TestClient


def check():
    from main import app
    from src.database.models import Base, engine, SessionLocal, RawNews, VerifiedNews, DailyDigest
    from src.delivery import web_dashboard as web
    from src.delivery.feed_features import parse_market_quote
    from src.collectors.feed_images import feed_image
    from src.collectors import student_feeds

    assert engine.dialect.name == "sqlite"
    assert Path(engine.url.database).resolve().parent == Path(os.environ["DATA_DIR_PATH"]).resolve()
    Base.metadata.create_all(engine)
    client = TestClient(app)
    def get(route):
        response = client.get("/api/v2/" + route, follow_redirects=False)
        assert response.status_code == 200, (route, response.status_code)
        payload = response.json()
        assert payload.get("status") != "error", route
        return payload

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    stamp = int(time.time())
    good = "https://example.invalid/news.jpg"
    bad = "https://picsum.photos/1"
    assert feed_image(dict(image_url=bad, media_thumbnail=[dict(url=good)])) == good
    try:
        assert get("cycle")["cycle_id"] is None
        source = dict(id=0, title="University scholarships open for applications",
                      category="Scholarships & Internships", country="Global", source_name="Education",
                      published_at=now.isoformat(), url="https://example.invalid/scholarship", summary="Apply now")
        with patch.object(web, "_background_update_student_cache", AsyncMock()), patch.object(
            student_feeds, "education_articles", AsyncMock(return_value=[source])) as fallback:
            for _ in range(2):
                page = get("get-student-news?country=Global&profile=General&category=All%20Updates&lang=english")
                assert page["articles"][0]["url"] == source["url"]
            fallback.assert_awaited_once()
        print("PASS Global Students cold and warm without local articles")
        meta = dict(symbol="BTC-USD", currency="USD", exchangeName="CCC", instrumentType="CRYPTOCURRENCY",
                    regularMarketPrice=101, chartPreviousClose=100, regularMarketTime=stamp)
        quote = parse_market_quote("BTC-USD", meta, stamp)
        assert quote["change"] == 1
        for invalid in [dict(currency="INR"), dict(symbol="ETH-USD"), dict(regularMarketTime=stamp-901),
                        dict(regularMarketPrice=float("nan")), dict(chartPreviousClose=0)]:
            assert parse_market_quote("BTC-USD", {**meta, **invalid}, stamp) is None
        with patch.object(web, "market_quotes", AsyncMock(return_value={"quotes": [quote]})):
            assert get("markets")["quotes"] == [quote]
        print("PASS Markets contract and bad data rejection")
        with SessionLocal() as db:
            for i, category in [(1,"Technology"), (2,"AI Tech"), (3,"Sports")]:
                raw = RawNews(url=f"https://example.invalid/{i}", url_to_image=bad, source_name="Test",
                              description=f'<img src="{good}">' if i==2 else "")
                db.add(VerifiedNews(id=i, raw_news=raw, title=f"Story {i}", category=category, country="in",
                                    created_at=now, published_at=now, summary_bullets=["Details"]))
            db.commit()
        for step in range(2):
            cycle = now - timedelta(minutes=15*(1-step))
            story = dict(id=1, title=f"Edition {step}", category="tech", bullets=["Details"], country="in",
                         url="https://example.invalid/1", image_url=bad, image=bad)
            with SessionLocal() as db:
                db.add(DailyDigest(date=cycle, is_published=True, content_json={"top_stories":[story,
                     dict(story,id=3,title="Football scores",category="Sports",url="https://example.invalid/3")]}))
                db.commit()
            assert get("cycle")["cycle_id"] == cycle.isoformat()
            home = get("bootstrap?lang=english")
            assert home["cycle_id"] == cycle.isoformat() and not home["refresh_in_progress"]
            assert "picsum.photos" not in str(home["digest"]["top_stories"])
            intel = get("intel?lang=english")
            assert intel["cycle_id"] == cycle.isoformat() and len(intel["articles"]) == 1
            assert intel["articles"][0]["title"] == story["title"]
        with SessionLocal() as db:
            db.get(VerifiedNews, 1).raw_news.url_to_image = good
            db.commit()
        web._ready_feeds.clear()  # Simulate three-second response cache expiry.
        home = get("bootstrap?lang=english")
        assert home["digest"]["top_stories"][0]["image_url"] == good
        assert get("ai-briefs?lang=english")["articles"][0]["image_url"] == good
        print("PASS two editions, Intel fallback, cached Home image repair and embedded AI Brief image")
    finally:
        client.close()
        engine.dispose()


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    with tempfile.TemporaryDirectory() as tmp, patch("dotenv.load_dotenv", return_value=False):
        os.environ.update(PYTHON_DOTENV_DISABLED="1", DATA_DIR_PATH=tmp, ADMIN_JWT_SECRET=os.urandom(32).hex(),
                          DATABASE_URL="sqlite:///" + (Path(tmp)/"mobile.db").as_posix(), REDIS_URL="", SENTRY_DSN="")
        from loguru import logger
        try:
            check()
        finally:
            logger.remove()
