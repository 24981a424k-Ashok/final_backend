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
    # A late worker failure cannot discard an earlier, complete group.
    fields = {i: {"title": f"Hello {i}"} for i in range(25)}
    completed = httpx.Response(200, json={"results": ["Bonjour"] * 24}, request=req)
    for failure in (httpx.ReadTimeout("slow"), httpx.Response(503, request=req)):
        with patch.object(httpx.AsyncClient, "post", side_effect=[completed, failure]):
            assert set(await translate_fields(fields, "fr", Engine())) == set(range(24))
    print("PASS international partial progress after timeout and outage")
    from src.utils import local_mt
    with patch.dict(os.environ, MADLAD_URL="http://127.0.0.1:18091"):
        local_mt._preferred_tunnel = None
        healthy = httpx.Response(200, headers={"Server":"BaseHTTP/0.6 Python"})
        with patch.object(httpx.AsyncClient, "get", side_effect=[httpx.ReadTimeout("stale"), healthy]), \
             patch.object(httpx.AsyncClient, "post", return_value=responses[1]) as post:
            assert await translate_fields({1: {"title":"Hello"}}, "fr", Engine()) == {1: {"title":"Bonjour"}}
            assert post.call_args.args[0] == "http://127.0.0.1:18093/translate"
        with patch.object(httpx.AsyncClient, "get", side_effect=httpx.ConnectError("offline")), \
             patch.object(httpx.AsyncClient, "post") as post:
            assert await translate_fields({1: {"title":"Hello"}}, "fr", Engine()) == {}
            post.assert_not_awaited()
        with patch.object(httpx.AsyncClient, "get", return_value=healthy), \
             patch.object(httpx.AsyncClient, "post", return_value=responses[1]) as post:
            await translate_fields({1: {"title":"Hello"}}, "fr", Engine())
            assert post.call_args.args[0] == "http://127.0.0.1:18091/translate"
        local_mt._preferred_tunnel = None
    print("PASS stale primary, private alternate, total outage, recovery")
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
