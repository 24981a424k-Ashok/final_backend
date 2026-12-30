"""Only run in the isolated staging driver with the real IndicTrans2 service."""
import asyncio
import os
from unittest.mock import patch

import httpx

from src.utils import local_mt
from src.utils.translator import NewsTranslator


async def check():
    if os.getenv("UNIARC_ISOLATED_TEST") != "1":
        raise RuntimeError("Only for isolated staging")
    engine = NewsTranslator()
    statuses = []
    post = httpx.AsyncClient.post

    async def record(self, url, **options):
        assert url == "http://indic:8090/translate"
        response = await post(self, url, **options)
        statuses.append(response.status_code)
        return response

    # Long unpunctuated reporting triggers the worker's per-sentence token limit.
    long_text = " ".join(["Students can apply for the annual scholarship at their local university"] * 32)
    fields = {
        "valid": {"t": "The state opened 38 new schools on Monday."},
        "long": {"t": long_text},
        "invalid": {"t": "x" * 8300},
    }
    try:
        with patch.dict(os.environ, INDIC_URL="http://indic:8090"), patch.object(httpx.AsyncClient, "post", record):
            translated = await local_mt.translate_fields(fields, "te", engine)
            print("worker responses", statuses, "accepted", sorted(translated), flush=True)
            assert 422 in statuses and 200 in statuses
            assert set(translated) == {"valid", "long"}
            assert "38" in translated["valid"]["t"]
            assert all(any(0xc00 <= ord(c) <= 0xc7f for c in row["t"]) for row in translated.values())
            # A rejected input must not trigger a retry storm on an outage.
            async def reject(self, url, **options):
                return httpx.Response(503, request=httpx.Request("POST", url))
            with patch.object(httpx.AsyncClient, "post", reject):
                assert await local_mt.translate_fields(fields, "te", engine) == {}
        print("PASS batch isolation, long input, numbers, script, invalid text, worker outage")
    finally:
        await engine.close()


if __name__ == "__main__":
    asyncio.run(check())
