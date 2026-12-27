import os

import httpx

from src.utils.indic_codes import INDIC


def local_only():
    # A misspelled mode must never silently enable billing.
    return os.getenv("TRANSLATION_MODE", "legacy") != "legacy"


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
        for start in range(0, len(pending), 24):
            group = pending[start:start+24]
            response = await client.post(endpoint.rstrip("/") + "/translate",
                                         json={"lang": code, "texts": group})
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
