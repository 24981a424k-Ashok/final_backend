"""Offline market provider checks. No external requests, credentials, or writes."""
import asyncio
import os
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import httpx


async def main():
    with patch.dict(os.environ, DATABASE_URL="sqlite://", REDIS_URL="", TIINGO_API_KEY="fixture",
                    PYTHON_DOTENV_DISABLED="1"):
        from src.delivery import feed_features as feeds
        now = datetime.now(timezone.utc)
        prior = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        identity = dict(ticker="btcusd", baseCurrency="btc", quoteCurrency="usd")
        trade = dict(lastSaleTimestamp=now.isoformat(), lastPrice=105, lastExchange="TEST")
        top = [dict(identity, topOfBookData=[trade])]
        bar = dict(date=prior.isoformat(), close=100)
        daily = [dict(identity, priceData=[bar, dict(date=now.isoformat(), close=200)])]
        assert feeds.parse_tiingo(top, daily, now.timestamp())["change"] == 5
        for bad in (dict(lastSaleTimestamp=(now-timedelta(minutes=15)).isoformat()),
                    dict(lastSaleTimestamp=(now+timedelta(minutes=1)).isoformat()),
                    dict(lastPrice=None), dict(lastPrice=float("nan")), dict(lastPrice=-1),
                    dict(lastPrice=True), dict(lastExchange="")):
            assert not feeds.parse_tiingo([dict(identity, topOfBookData=[dict(trade, **bad)])],
                                         daily, now.timestamp())
        assert not feeds.parse_tiingo([dict(top[0], ticker="btcusdt")], daily, now.timestamp())
        assert not feeds.parse_tiingo(top, [dict(identity, priceData=[bar, bar])], now.timestamp())
        assert not feeds.parse_tiingo(top, [], now.timestamp())
        print("PASS BTC/USD identity, UTC close, freshness, invalid prices and dates")

        for status in (200, 401, 429, 503):
            calls = []
            async def get(client, url, **kwargs):
                calls.append(url)
                await asyncio.sleep(0.005)
                request = httpx.Request("GET", url)
                if url.startswith("https://api.tiingo.com/"):
                    assert kwargs["headers"]["Authorization"] == "Token fixture"
                    assert kwargs["params"]["tickers"] == "btcusd" and "fixture" not in url
                    return httpx.Response(status, json=top if url.endswith("/top") else daily, request=request)
                assert "Authorization" not in kwargs.get("headers", {}) and "Authorization" not in client.headers
                symbol = url.split("/")[-1]
                _, currency, kind, venue, _ = feeds.MARKET_INSTRUMENTS[symbol]
                meta = dict(symbol=symbol, currency=currency, instrumentType=kind, exchangeName=venue,
                            regularMarketTime=int(now.timestamp()), regularMarketPrice=110, previousClose=100)
                return httpx.Response(200, json={"chart":{"result":[{"meta":meta}]}}, request=request)

            assert not feeds.redis_cache.is_active
            await feeds.redis_cache.clear_pattern("*")
            with patch.object(httpx.AsyncClient, "get", get):
                results = await asyncio.gather(*(feeds.market_quotes() for _ in range(1000)))
                assert all(r == results[0] for r in results)
                quotes = results[0]["quotes"]
                assert len(quotes) == len({q["symbol"] for q in quotes}) == 4
                btc, = [q for q in quotes if q["symbol"] == "BTC-USD"]
                assert btc["source"] == ("Tiingo" if status == 200 else "Yahoo Finance")
                assert len(calls) == (6 if status == 200 else 5), len(calls)
                if status in (401, 429):
                    assert await feeds.redis_cache.get("tiingo:paused")
                print("PASS 1000 concurrent market reads, status", status, "upstream fixture calls", len(calls))


if __name__ == "__main__":
    asyncio.run(main())
