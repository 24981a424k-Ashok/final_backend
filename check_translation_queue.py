"""Offline regression check for international worker polling and pending pages."""
import asyncio
import os
from unittest.mock import AsyncMock, patch
import httpx

os.environ.update(PYTHON_DOTENV_DISABLED="1", DATABASE_URL="sqlite:////tmp/queue-test.db",
                  REDIS_URL="", TRANSLATION_MODE="local", MADLAD_URL="http://private",
                  ADMIN_JWT_SECRET=os.urandom(32).hex(), DATA_DIR_PATH="/tmp")
from src.utils.local_mt import translate_fields
from src.delivery import web_dashboard as web
from src.delivery.feed_features import redis_cache


async def main():
    class Engine:
        google_lang_map = {"French": "fr"}
        def is_already_in_lang(self, *_):
            return False
        def _valid_fields(self, src, out, lang):
            return out == {"title": "Bonjour"}

    req = httpx.Request('POST', 'http://private/translate')
    responses = [httpx.Response(202, request=req),
                 httpx.Response(200, json={"results": ["Bonjour"]}, request=req)]
    with patch.object(httpx.AsyncClient, "post", side_effect=responses) as post:
        result = await translate_fields({1: {"title": "Hello"}}, "fr", Engine())
        assert result == {1: {"title": "Bonjour"}} and post.await_count == 2
        assert all(c.kwargs["headers"]["Prefer"] == "respond-async" for c in post.await_args_list)
    gate = asyncio.Event()
    stories = [{"id": 11, "title": "Hello"}]
    translated = [{"id": 11, "title": "Bonjour", "is_translated": True}]
    async def slow(*args):
        await gate.wait()
        return translated
    store = {"test:previous": {"articles": [{"id": 10, "title": "Ancien"}]}}
    async def put(key, value, ttl):
        store[key] = value
    from fastapi import Response
    with patch.object(redis_cache, "get", AsyncMock(side_effect=store.get)), \
         patch.object(redis_cache, "set", AsyncMock(side_effect=put)), \
         patch.object(web.translator, "translate_stories", AsyncMock(side_effect=slow)) as call:
        async def read():
            return await web._serve_localized_page(Response(), "test:cycle=11", "french", stories)
        results = await asyncio.wait_for(asyncio.gather(*(read() for _ in range(100))), 2)
        assert all(r["previous_translation"] and r["translation_status"] == "pending"
                   and r["articles"][0]["id"] == 10 for r in results)
        assert call.await_count == 1
        gate.set()
        current = await read()
        assert current["translation_status"] == "ready" and current["articles"] == translated
        assert call.await_count == 1
    print("PASS polling, 100 concurrent readers, shared producer, previous page and new edition")


asyncio.run(main())
