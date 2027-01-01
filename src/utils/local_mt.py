import asyncio
import os
import logging
from contextvars import ContextVar

import httpx

from src.utils.indic_codes import INDIC


def local_only():
    # A misspelled mode must never silently enable billing.
    return os.getenv("TRANSLATION_MODE", "legacy") != "legacy"


# Synchronous reader actions retain their shorter deadline. A background
# dashboard build may queue behind other languages on the same CPU worker.
poll_seconds = ContextVar("local_mt_poll_seconds", default=36)
_preferred_tunnel = None


async def international_route(client, endpoint):
    """Probe only the private UNIARC forwards. Never send text to an unresponsive port."""
    global _preferred_tunnel
    if endpoint.rstrip("/") != "http://127.0.0.1:18091":
        return endpoint
    routes = [f"http://127.0.0.1:{port}" for port in (18091, 18093, 18094)]
    if _preferred_tunnel in routes:
        routes.remove(_preferred_tunnel)
        routes.insert(0, _preferred_tunnel)
    for route in routes:
        try:
            reply = await client.get(route + "/health", timeout=1.5, follow_redirects=False)
            if reply.status_code == 200 and "BaseHTTP" in reply.headers.get("server", ""):
                _preferred_tunnel = route
                return route
        except httpx.HTTPError:
            continue
    _preferred_tunnel = None
    return None


async def _indic_group(client, url, code, texts, depth=0):
    """Isolate deterministic 422s. Other failures must not fan out into retries."""
    response = await client.post(url, json={"lang": code, "texts": texts})
    if response.status_code != 422:
        response.raise_for_status()
        values = response.json()["results"]
        if not isinstance(values, list) or len(values) != len(texts):
            raise ValueError("incomplete translation response")
        return [v.strip() if isinstance(v, str) else "" for v in values]
    if len(texts) > 1:
        mid = len(texts) // 2
        left = await _indic_group(client, url, code, texts[:mid], depth)
        right = await _indic_group(client, url, code, texts[mid:], depth)
        return left + right

    # The worker rejects overly long sentences. Split only at whitespace,
    # keeping punctuation and numbers, and reject an incomplete reassembly.
    value = texts[0]
    if depth >= 4 or len(value) < 64:
        return [""]
    mid = len(value) // 2
    choices = [i for i, c in enumerate(value) if c.isspace() and len(value)//4 <= i <= 3*len(value)//4]
    if not choices:
        return [""]
    cut = min(choices, key=lambda i: (value[i-1] not in ".!?;,", abs(mid-i)))
    parts = [value[:cut].strip(), value[cut:].strip()]
    if not all(parts):
        return [""]
    results = await _indic_group(client, url, code, parts, depth+1)
    return [" ".join(results) if all(results) else ""]


async def translate_fields(fields, code, engine):
    endpoint = os.getenv("INDIC_URL" if code in INDIC else "MADLAD_URL")
    if not endpoint or not code:
        return {}
    lang = engine.google_lang_map
    target = next(name for name, value in lang.items() if value == code)
    texts = list(dict.fromkeys(
        text for row in fields.values() for value in row.values()
        for text in (value if isinstance(value, list) else [value])
    ))
    lookup = {s: s for s in texts if not any(c.isalpha() for c in s)
              or engine.is_already_in_lang(s, target)}
    # Invalid fields must not poison a worker request for unrelated stories.
    pending = [s for s in texts if s not in lookup and s.strip() and len(s) <= 8192]
    async with httpx.AsyncClient(timeout=httpx.Timeout(40, connect=2), trust_env=False) as client:
        deadline = asyncio.get_running_loop().time() + poll_seconds.get()
        if pending and code not in INDIC:
            endpoint = await international_route(client, endpoint)
            if not endpoint:
                return {}
        for start in range(0, len(pending), 24):
            group = pending[start:start+24]
            url = endpoint.rstrip("/") + "/translate"
            payload = {"lang": code, "texts": group}
            if code in INDIC:
                try:
                    values = await _indic_group(client, url, code, group)
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
                    logging.getLogger(__name__).warning("Indic group unavailable (%s)", type(exc).__name__)
                    break
                lookup.update((s, v) for s, v in zip(group, values) if v)
                continue
            else:
                # A pending job is never a translation. The worker coalesces
                # identical submissions and keeps computing after cancellation.
                try:
                    async with asyncio.timeout_at(deadline):
                        while True:
                            response = await client.post(
                                url, json=payload, headers={"Prefer": "respond-async"}, timeout=5)
                            if response.status_code != 202:
                                break
                            await asyncio.sleep(2)
                    response.raise_for_status()
                    results = response.json()["results"]
                    if not isinstance(results, list) or len(results) != len(group):
                        raise ValueError("incomplete translation response")
                except (TimeoutError, httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
                    logging.getLogger(__name__).warning("International group unavailable (%s)", type(exc).__name__)
                    break
                lookup.update(zip(group, results))
    output = {}
    for key, row in fields.items():
        if any(s not in lookup for value in row.values()
               for s in (value if isinstance(value, list) else [value])):
            continue
        translated = {k: [lookup[s] for s in v] if isinstance(v, list) else lookup[v]
                      for k, v in row.items()}
        if engine._valid_fields(row, translated, target):
            output[key] = translated
    return output
