import time, asyncio
from datetime import datetime,timedelta
from src.database.models import engine,Base,SessionLocal,RawNews,VerifiedNews,DailyDigest
from src.utils.redis_cache import redis_cache
if engine.url.host != "u49pg" or not redis_cache.redis_client.ping(): raise RuntimeError("Only for isolated Docker staging")
Base.metadata.create_all(engine)
now=datetime.utcnow()
with SessionLocal() as db:
    rows=[]
    initial=not db.query(VerifiedNews).first()
    for i in range(1,501):
        title=f"AI scholarship for university students {i}"
        url=f"https://example.invalid/story/{i}"
        img=url+".jpg"
        bullets=[f"News report {i} on {x} for university students applying for a national scholarship this academic year." for x in ("funding","deadlines","eligibility")]
        country="in" if i<=100 else "us"
        if initial:
            raw=RawNews(url=url,source_name="Test",url_to_image=img)
            db.add(VerifiedNews(id=i,title=title,raw_news=raw,category="AI Tech" if i<=100 else "Education",sub_category="News",country=country,published_at=now-timedelta(seconds=i),created_at=now-timedelta(seconds=i),impact_score=8,summary_bullets=bullets))
        rows.append(dict(id=i,title=title,url=url,image_url=img,summary_bullets=bullets,country=country,category="Technology"))
    digest=dict(top_stories=rows[:45] if initial else rows[10:55],premium_intel=rows[:30],breaking_news=rows[:10],countries={"India":rows[:50]},categories={"Technology":rows[:50]})
    db.add(DailyDigest(is_published=True,date=now,content_json=digest))
    db.commit()
asyncio.run(redis_cache.set("market:v2",dict(quotes=[dict(symbol="BTC-USD",time=int(time.time()),name="Bitcoin",price=100,change=1,currency="USD")],source="fixture"),ttl=1800))
print(now.isoformat())