"""Real local translation through two editions in an isolated, disposable staging DB."""
import asyncio
import os
from datetime import datetime
from unittest.mock import patch

import httpx
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

url = make_url(os.environ["DATABASE_URL"])
if url.host != "postgres" or os.getenv("UNIARC_ISOLATED_TEST") != "1" or os.environ["REDIS_URL"] != "redis://redis:6379/0":
    raise RuntimeError("Isolated compose test only")
name = "mt_fixture_" + os.urandom(5).hex()
with create_engine(url, isolation_level="AUTOCOMMIT").connect() as conn:
    conn.exec_driver_sql("CREATE DATABASE " + name)
os.environ.update(DATABASE_URL=url.set(database=name).render_as_string(hide_password=False),
                  REDIS_URL="redis://redis:6379/15", TRANSLATION_MODE="local",
                  PRETRANSLATE_LANGUAGES="te", INDIC_URL="http://indic:8090")

from main import app
from src.database.models import init_db, SessionLocal, VerifiedNews, RawNews, DailyDigest
from src.delivery.feed_features import translate_question
from src.scheduler.task_scheduler import pre_translate_top_stories
from src.delivery.web_dashboard import translator

init_db()


def publish(i, title, summary):
    now = datetime.utcnow()
    link = f"https://example.invalid/edition/{i}"
    with SessionLocal() as db:
        raw = RawNews(processed=True, url=link, source_name="Fixture")
        db.add(VerifiedNews(id=i, title=title, raw_news=raw, category="Education",
                            country="in", published_at=now, created_at=now, impact_score=8,
                            summary_bullets=[summary]))
        story = dict(id=i, title=title, summary_bullets=[summary], country="in",
                     published_at=now.isoformat(), url=link)
        digest = dict(top_stories=[story], breaking_news=[], trending_news=[], brief=[story])
        db.add(DailyDigest(is_published=True, date=now, content_json=digest))
        db.commit()


async def main_test():
    first = "The government will open 25 new schools next month."
    second = "Heavy rain is expected in Hyderabad on Friday."
    publish(1, first, second)
    assert await pre_translate_top_stories(), "initial warm failed"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://web") as api:
        async def home():
            res = await api.get("/api/v2/bootstrap?lang=te")
            res.raise_for_status()
            data = res.json()
            head = data["digest"]["top_stories"][0]
            print(data["translation_status"], head["id"], head["title"], flush=True)
            assert head["is_translated"] and data["digest"]["brief"][0]["title"] == head["title"]
            return data["translation_status"], int(head["id"])
        assert await home() == ("ready", 1)
        publish(2, second, first)
        assert await home() == ("pending", 1)
        assert await home() == ("ready", 2)
        assert await home() == ("ready", 2)
        with patch.object(translator, "_local_fields", side_effect=AssertionError("cache missed")):
            data = await translator.translate_stories([dict(id=2, title=second, summary_bullets=[first])], "te")
            assert data[0]["is_cached"]
    question = dict(question="How many schools will open next month?", explanation=first,
                    options=["5", "15", "25", "35"], correct_answer="C")
    with patch("src.delivery.feed_features.ask_model", side_effect=AssertionError("cloud call")):
        item = await translate_question(question, "telugu")
        assert item["correct_answer"] == "C" and item["options"] == question["options"]
        assert item["question"] != question["question"]
    print("PASS scheduler, previous edition, rollover, cache, local quiz")


asyncio.run(main_test())
