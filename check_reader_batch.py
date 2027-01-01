"""Offline regression checks for overlapping public reads."""
import asyncio
from src.delivery.reader_batch import PublicReadBatch


async def main():
    calls = 0
    async def endpoint(scope, receive, send):
        nonlocal calls
        calls += 1
        body = str(calls).encode()
        await send(dict(type="http.response.start", status=200,
                        headers=[(b"content-type", b"application/json")] + scope["extra"]))
        await send(dict(type="http.response.body", body=body, more_body=True))
        await send(dict(type="http.response.body", body=b""))

    batch = PublicReadBatch(endpoint)
    async def read(query=b"", headers=(), extra=None):
        messages = []
        async def send(msg):
            messages.append(msg)
        await batch(dict(type="http", method="GET", path="/api/v2/bootstrap",
                         query_string=query, headers=headers, extra=extra or []), None, send)
        return b"".join(m.get("body", b"") for m in messages)

    assert len(set(await asyncio.gather(*(read() for _ in range(50))))) == 1
    assert await read() == b"2"
    for extra, expected in [([], 1), ([(b"vary", b"User-Agent")], 2)]:
        values = await asyncio.gather(*(read(headers=[(b"user-agent", agent),
                                                      (b"x-forwarded-for", agent)], extra=extra)
                                        for agent in (b"a", b"b")))
        assert len(set(values)) == expected
    for a, b in [(read(b"country=India"), read(b"country=Japan")),
                 (read(headers=[(b"origin", b"a")]), read(headers=[(b"origin", b"b")]))]:
        assert len(set(await asyncio.gather(a, b))) == 2
    localized = await asyncio.gather(*(read(query=b"country=France&lang=fr") for _ in range(1000)))
    assert len(set(localized)) == 1
    assert len(set(await asyncio.gather(read(query=b"lang=te"),read(query=b"lang=fr")))) == 2
    for opts in [dict(query=b"user=1"),
                 dict(headers=[(b"authorization", b"test")]),
                 dict(headers=[(b"cookie", b"test")]),
                 dict(extra=[(b"set-cookie", b"test")]),
                 dict(extra=[(b"cache-control", b"private")])]:
        assert len(set(await asyncio.gather(read(**opts), read(**opts)))) == 2
    assert not batch.pending and not batch.limits
    print("Public read batching and isolation passed")


if __name__ == "__main__":
    asyncio.run(main())
