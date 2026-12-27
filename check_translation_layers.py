"""Offline translation provider contracts. Run with network disabled."""
import asyncio
import os
from types import SimpleNamespace as Box
from unittest.mock import AsyncMock, patch

import httpx
from src.utils.translator import NewsTranslator, settings

source = "The government will open 25 new schools next month."
target = "El gobierno abrir\u00e1 25 nuevas escuelas el mes que viene."


async def check():
    with patch.dict(os.environ, TRANSLATION_MODE="legacy"), patch.multiple(
            settings, NVIDIA_API_KEYS=[], GROQ_API_KEYS=[], TRANSLATION_KEYS=[],
            HUGGINGFACE_API_KEY="fake", MICROSOFT_TRANSLATOR_KEY="fake",
            DEEPL_API_KEY="fake", create=True):
        engine = NewsTranslator()
        result = Box(choices=[Box(message=Box(content=target))])
        for name in ("Groq", "OpenAI", "NVIDIA"):
            client = AsyncMock()
            client.chat.completions.create.return_value = result
            engine.groq_keys = ["g"] if name == "Groq" else []
            engine.openai_keys = ["o"] if name == "OpenAI" else []
            with patch.object(engine, "_get_client_by_key", return_value=(client, name)):
                if name == "NVIDIA":
                    engine.nvidia_clients = [client]
                    out = await engine.translate_nvidia(source, "Spanish", attempts=1)
                else:
                    out = await engine.translate_text(source, "Spanish")
            client.chat.completions.create.assert_awaited_once()
            assert out == target and engine.valid_translation(source, out, "Spanish")
            print(name, "PASS")
        for name, data in [
            ("deepl", {"translations": [{"text": target}]}),
            ("microsoft", [{"translations": [{"text": target}]}]),
            ("nllb", [{"translation_text": target}]),
        ]:
            with patch.object(httpx.AsyncClient, "post", new_callable=AsyncMock) as post:
                post.return_value = httpx.Response(200, json=data)
                out = await getattr(engine, "translate_" + name)(source, "Spanish", attempts=1)
                post.assert_awaited_once()
                assert out == target and engine.valid_translation(source, out, "Spanish")
                print(name, "PASS")
        await engine.close()
    with patch.dict(os.environ, TRANSLATION_MODE="local", INDIC_URL="http://indic:8090",
                    MADLAD_URL=""), patch.object(httpx.AsyncClient, "post") as post:
        engine = NewsTranslator()
        assert not engine.all_keys and not engine.nvidia_clients
        assert await engine.translate_text(source, "Spanish") == source
        post.assert_not_awaited()
        post.side_effect = httpx.ConnectError("offline")
        assert await engine.translate_text(source, "Telugu") == source
        post.assert_awaited_once()
        assert not engine.valid_translation(source, target.replace("25", "26"), "Spanish")
        await engine.close()
        print("Local missing worker and fact checks PASS")


asyncio.run(check())
