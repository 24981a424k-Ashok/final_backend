"""Validate a 50-story Telugu edition in an isolated, disposable staging DB."""
import asyncio
import os
from datetime import datetime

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
from src.scheduler.task_scheduler import pre_translate_top_stories

init_db()


import time
now=datetime.utcnow()
with SessionLocal() as db:
    stories=[]
    for i in range(1,51):
        area=['Hyderabad','Bengaluru','Chennai','Mumbai','Delhi'][i%5]
        title=f"The government will open {i+20} new schools in {area} next month."
        bullets=[f"Officials approved funding for {i+40} classrooms.",f"Applications for {i+60} teaching positions will open on Friday."]
        link=f"https://example.invalid/qa/{i}"
        raw=RawNews(processed=True,url=link,source_name='Fixture')
        db.add(VerifiedNews(id=i,title=title,raw_news=raw,country="in",category="Education",published_at=now,created_at=now,impact_score=8,summary_bullets=bullets))
        stories.append(dict(id=i,title=title,url=link,summary_bullets=bullets,country="in",published_at=now.isoformat()))
    db.add(DailyDigest(is_published=True,date=now,content_json=dict(top_stories=stories,breaking_news=[],trending_news=[],brief=stories[:12])))
    db.commit()
async def main_test():
    start=time.monotonic()
    result=await pre_translate_top_stories()
    print("elapsed",round(time.monotonic()-start,2),result,flush=True)
    with SessionLocal() as db:
        print("cached",sum(bool(i.translation_cache) for i in db.query(VerifiedNews).all()))
    assert result
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://web") as api:
        payload=(await api.get('/api/v2/bootstrap?lang=te')).json()
        items=payload['digest']['top_stories']
        assert payload['translation_status']=='ready' and len(items)==50
        assert all(row['is_translated'] and any(0xc00<=ord(c)<=0xc7f for c in row['title']) for row in items)
        print('PASS 50 story Telugu edition')
asyncio.run(main_test())
