"""Verify authenticated manual articles and Student filters in an isolated, disposable staging DB."""
import asyncio
import os
from datetime import datetime

import httpx
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

url = make_url(os.environ["DATABASE_URL"])
if url.host != "postgres" or os.getenv("UNIARC_ISOLATED_TEST") != "1" or os.environ["REDIS_URL"] != "redis://redis:6379/0":
    raise RuntimeError("Isolated compose test only")
import secrets
import json

secret = secrets.token_hex(24)
email = "student-test@example.invalid"
name = "student_fixture_" + secrets.token_hex(6)
with create_engine(url, isolation_level="AUTOCOMMIT").connect() as conn:
    conn.exec_driver_sql("CREATE DATABASE " + name)
os.environ.update(DATABASE_URL=url.set(database=name).render_as_string(hide_password=False),
                  REDIS_URL="redis://redis:6379/13", ADMIN_JWT_SECRET=secrets.token_hex(32),
                  ADMIN_ACCOUNTS_JSON=json.dumps({email: secret}), TRANSLATION_MODE="local")
from main import app
from src.database.models import init_db, SessionLocal, DailyDigest
from src.utils.student_candidates import STUDENT_SECTIONS

init_db()
init_db()
# Unique cycle and isolated Redis database. Do not flush shared keys.
with SessionLocal() as db:
    db.add(DailyDigest(is_published=True, date=datetime.utcnow(), content_json={"top_stories": []}))
    db.commit()


async def check():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://web") as api:
        endpoint = "/api/admin/articles"
        assert (await api.get(endpoint)).status_code == 403
        auth = await api.post("/api/admin/login", json={"email": email, "password": secret})
        assert auth.status_code == 200, auth.status_code
        headers = {"Authorization": "Bearer " + auth.json()["token"]}
        ids = []
        for i, cat in enumerate(STUDENT_SECTIONS):
            data = dict(title=f"Applications open for programme {i}", category=cat,
                        description="Applications close Friday.", country="Global",
                        image_url=f"https://example.invalid/{i}.jpg",
                        redirect_url=f"https://example.invalid/{i}", access_link="")
            created = await api.post(endpoint, headers=headers, json=data)
            assert created.status_code == 200, created.status_code
            ids.append(created.json()["id"])
            admin = (await api.get(endpoint, headers=headers, params={"category":cat})).json()
            assert len(admin) == 1 and admin[0]["id"] == ids[-1]
        stats = (await api.get("/api/admin/stats", headers=headers)).json()
        assert stats["counts"]["verified_articles"] == len(ids)
        print("PASS admin login, upload, lists and count", flush=True)

        async def page(cat):
            result = (await api.get("/api/v2/get-student-news", params=dict(
                country="Global", category=cat, profile="General", lang="english", page=1))).json()
            assert result["status"] == "success", result.get("message")
            return result["articles"]

        for i, cat in enumerate(STUDENT_SECTIONS):
            rows = await page(cat)
            assert len(rows)==1 and str(rows[0]["id"])==str(ids[i]) and rows[0]["category"]==cat, (cat,len(rows))
            print("PASS", cat, flush=True)
        assert len(await page("All Updates")) == 5
        from unittest.mock import patch, AsyncMock
        from src.delivery import web_dashboard as web
        rows = await page("All Updates")
        async def partial(items, lang, **kwargs):
            return [{**v, "is_translated": i == 0} for i, v in enumerate(items)]
        with patch.object(web.translator, "translate_stories", AsyncMock(side_effect=partial)):
            result = (await api.get("/api/v2/get-student-news", params=dict(
                country="Global", category="All Updates", profile="General", lang="te", page=1))).json()
            assert result["translation_status"] == "partial" and len(result["articles"]) == 1, result.get("translation_status")
        print("PASS partial Student translation isolation")
        path = endpoint + "/" + str(ids[0])
        assert (await api.put(path, headers=headers, json={"category": STUDENT_SECTIONS[1]})).status_code == 200
        assert not await page(STUDENT_SECTIONS[0])
        assert len(await page(STUDENT_SECTIONS[1])) == 2
        assert (await api.delete(path, headers=headers)).status_code == 200
        assert len(await page("All Updates")) == 4
        print("PASS category change, deletion and cache invalidation")


asyncio.run(check())
