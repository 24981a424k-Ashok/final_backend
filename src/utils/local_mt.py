import asyncio
import os

import httpx

from src.utils.indic_codes import INDIC


def local_only():
    # A misspelled mode must never silently enable billing.
    return os.getenv("TRANSLATION_MODE", "legacy") != "legacy"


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
    pending = [s for s in texts if s not in lookup]
    async with httpx.AsyncClient(timeout=httpx.Timeout(40, connect=2), trust_env=False) as client:
        deadline = asyncio.get_running_loop().time() + 36
        if pending and code not in INDIC:
            endpoint = await international_route(client, endpoint)
            if not endpoint:
                return {}
        for start in range(0, len(pending), 24):
            group = pending[start:start+24]
            url = endpoint.rstrip("/") + "/translate"
            payload = {"lang": code, "texts": group}
            if code in INDIC:
                response = await client.post(url, json=payload)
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
                except TimeoutError:
                    return {}
            response.raise_for_status()
            results = response.json()["results"]
            if not isinstance(results, list) or len(results) != len(group):
                raise ValueError("incomplete translation response")
            lookup.update(zip(group, results))
    output = {}
    for key, row in fields.items():
        translated = {k: [lookup[s] for s in v] if isinstance(v, list) else lookup[v]
                      for k, v in row.items()}
        if engine._valid_fields(row, translated, target):
            output[key] = translated
    return output
