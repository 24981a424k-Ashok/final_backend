"""Batch overlapping reads of identical public feeds within one event loop."""
import asyncio
from urllib.parse import parse_qsl

# These public JSON handlers never select content by IP, trace or device.
_TRANSPORT = {b"x-forwarded-for", b"x-real-ip", b"x-request-id", b"traceparent",
              b"tracestate", b"user-agent", b"cf-connecting-ip", b"cf-ray"}
_PUBLIC = {
    "/api/v2/bootstrap": {"lang", "category", "country"},
    "/api/v2/cycle": set(),
    "/api/v2/markets": set(),
    "/api/v2/get-student-news": {"country", "profile", "category", "lang", "page"},
    "/api/v2/ai-briefs": {"lang", "page", "page_size", "filter"},
    "/api/v2/intel": {"lang"},
}


def _key(scope):
    if scope["type"] != "http" or scope["method"] != "GET":
        return None
    path = scope["path"]
    query = scope["query_string"]
    if path not in _PUBLIC or len(query) > 512:
        return None
    for name, value in scope["headers"]:
        if name in (b"authorization", b"cookie", b"x-api-key", b"range",
                    b"content-length", b"transfer-encoding") or name.startswith(b"if-"):
            return None
    for name, value in parse_qsl(query.decode("latin1"), keep_blank_values=True):
        # A localized Home snapshot is public and keyed by the entire raw
        # query, including country and language. Other translated pages
        # can have request-specific pending state, so exclude those.
        if name not in _PUBLIC[path] or (name == "lang" and value != "english" and path != "/api/v2/bootstrap"):
            return None
    headers = tuple((k, v) for k, v in scope["headers"] if k not in _TRANSPORT)
    return asyncio.get_running_loop(), path, query, headers


class PublicReadBatch:
    def __init__(self, app):
        self.app = app
        self.pending = {}
        self.limits = {}

    async def _bounded(self, scope, receive, send):
        # Reserve capacity for writes and background jobs. Remove idle limits
        # so short-lived test event loops are never retained.
        loop = asyncio.get_running_loop()
        if loop not in self.limits:
            self.limits[loop] = [asyncio.Semaphore(12), 0]
        state = self.limits[loop]
        state[1] += 1
        try:
            async with state[0]:
                await self.app(scope, receive, send)
        finally:
            state[1] -= 1
            if not state[1]:
                del self.limits[loop]

    async def __call__(self, scope, receive, send):
        key = _key(scope)
        if key is None:
            return await self.app(scope, receive, send)
        existing = self.pending.get(key)
        if existing is not None:
            result = await asyncio.shield(existing)
            if result is None:
                return await self._bounded(scope, receive, send)
            headers, body = result
            await send({"type": "http.response.start", "status": 200, "headers": list(headers)})
            await send({"type": "http.response.body", "body": body})
            return

        future = asyncio.get_running_loop().create_future()
        self.pending[key] = future
        headers = None
        chunks = bytearray()

        async def forward(message):
            nonlocal headers
            if message["type"] == "http.response.start" and message["status"] == 200:
                raw = message["headers"]
                fields = dict(raw)
                vary = {v.strip().lower() for k, value in raw if k == b"vary"
                        for v in value.split(b",")}
                if (not (vary & (_TRANSPORT | {b"*"})) and not (_TRANSPORT & fields.keys())
                        and fields.get(b"content-type", b"").startswith(b"application/json")
                        and b"set-cookie" not in fields
                        and b"private" not in fields.get(b"cache-control", b"").lower()):
                    headers = tuple(raw)
            elif message["type"] == "http.response.body" and headers is not None:
                body = message.get("body", b"")
                if len(chunks) + len(body) > 2_000_000:
                    headers = None
                else:
                    chunks.extend(body)
                    if not message.get("more_body", False):
                        future.set_result((headers, bytes(chunks)))
            await send(message)

        try:
            # Close admission before reading the DB. Later arrivals must see any
            # new edition, moderation action or maintenance change immediately.
            # Keep low-traffic reads fast. When a batch is queued or other
            # reads are active, coalesce overlapping work before database access.
            await asyncio.sleep(0.025 if key[0] in self.limits or len(self.pending) > 1 else 0.005)
            del self.pending[key]
            await self._bounded(scope, receive, forward)
        finally:
            if self.pending.get(key) is future:
                del self.pending[key]
            if not future.done():
                future.set_result(None)
