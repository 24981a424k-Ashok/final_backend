"""Local no-provider tests for production retry budgets and cached partial progress."""
import asyncio
import os
if __name__ == "__main__":
    os.environ.update(PYTHON_DOTENV_DISABLED="1", TRANSLATION_MODE="local",
                      DATABASE_URL="sqlite:///:memory:", REDIS_URL="")
from unittest.mock import patch, AsyncMock

from src.analysis.llm_analyzer import LLMAnalyzer
from src.utils.translator import NewsTranslator


async def main():
    import tempfile
    with tempfile.TemporaryDirectory() as directory:
        await exercise(directory)


async def exercise(directory):
    from pathlib import Path
    articles = [{"title": f"New school opens in London {n}"} for n in range(269)]
    analyzer = LLMAnalyzer()
    analyzer.openai_keys = ["fixture-only"]
    analyzer.groq_keys = []
    analyzer.semaphore = asyncio.Semaphore(1)
    failure = AsyncMock(side_effect=RuntimeError("429 Too many requests"))
    with patch.object(analyzer, "_analyze_single", failure):
        results = await asyncio.wait_for(analyzer.analyze_batch(articles), 8)
    assert failure.await_count == 1
    assert len(results) == 269 and all(r["analysis_available"] is False for r in results)
    print("PASS 269 stories, one simulated 429, no retry storm")

    from types import SimpleNamespace
    from unittest.mock import Mock
    from src.collectors.twitter_collector import TwitterCollector
    import time
    blocked = RuntimeError("429: insufficient_quota")
    blocked.status_code = 429
    blocked.response = SimpleNamespace(headers={"Retry-After": "4500"})
    assert analyzer._limit_delay(blocked) == 4500
    assert analyzer._limit_delay(RuntimeError("quota exceeded")) == 3600
    assert analyzer._limit_delay(RuntimeError("invalid JSON")) is None
    analyzer.groq_keys = ["fixture-limited"]
    analyzer.openai_keys = ["fixture-ok"]
    with patch.object(analyzer, "_analyze_single", AsyncMock(side_effect=[blocked, {"ok": True}])):
        assert await analyzer.analyze_batch(articles[:1]) == [{"ok": True}]
    new = LLMAnalyzer()
    new.groq_keys, new.openai_keys = analyzer.groq_keys, []
    assert new._get_best_key()[2] is None
    with patch("time.time", return_value=time.time()+4501):
        assert new._get_best_key()[2] == "fixture-limited"
    print("PASS quota, alternate provider, retry header, shared cooldown and expiry")

    collector = TwitterCollector.__new__(TwitterCollector)
    collector.client = Mock()
    collector._save_tweets = Mock()
    payment = RuntimeError("Payment required")
    payment.response = SimpleNamespace(status_code=402, headers={})
    collector.client.search_recent_tweets.side_effect = payment
    assert collector.fetch_top_updates() == collector.fetch_top_updates() == 0
    assert collector.client.search_recent_tweets.call_count == 1
    collector.client = None
    assert collector.fetch_top_updates() == 0
    collector._save_tweets.assert_not_called()
    print("PASS payment failure skips source, no synthetic posts")

    async def stalled(article, i, sports):
        if i == 0:
            return {"title": article["title"]}
        await asyncio.sleep(20)

    analyzer.cycle_deadline = asyncio.get_running_loop().time() + 0.15
    with patch.object(analyzer, "_analyze_single_robust", stalled):
        out = await asyncio.wait_for(analyzer.analyze_batch(articles), 1)
    assert out[0]["title"] == articles[0]["title"] and len(out) == 269
    assert all(not r["analysis_available"] for r in out[1:])
    print("PASS deadline and ordered partial results")

    engine = NewsTranslator()
    engine.external_cache_path = Path(directory) / "sample.json"
    stories = [dict(title=row["title"], url=f"https://example.invalid/qa/{i}") for i,row in enumerate(articles[:4])]
    fields = []
    async def interrupted(batch, lang):
        fields.append(len(batch))
        if len(fields) == 2:
            raise asyncio.CancelledError()
        return batch
    with patch.object(engine, "_local_fields", interrupted), patch.object(engine, "_valid_fields", return_value=True):
        try:
            await engine.translate_stories(stories, "te")
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("expected interrupted second batch")
        out = await engine.translate_stories(stories, "te")
        assert fields == [2, 2, 2], fields
        assert all(row["is_cached"] for row in out[:2])
    await engine.close()
    print("PASS interrupted translation reused completed batch")


if __name__ == "__main__":
    asyncio.run(main())
