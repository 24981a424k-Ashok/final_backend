"""Exercise the optional private model without a paid fallback."""
import os
import time
import asyncio

os.environ.update(TRANSLATION_MODE="local", MADLAD_URL="http://madlad:8090")
from src.utils.translator import NewsTranslator, LANGUAGE_CODES
from src.utils.indic_codes import INDIC


async def test():
    engine = NewsTranslator()
    results = {}
    risk = {"es", "it", "nl", "de", "fr"}
    languages = set(LANGUAGE_CODES) - set(INDIC) - {"en"}
    try:
        for code in sorted(languages, key=lambda c: (c != "th", c not in risk, c)):
            lang = LANGUAGE_CODES[code].capitalize()
            t = time.monotonic()
            samples = {"0": {"t": "Heavy rain is expected in Hyderabad on Friday."},
                       "1": {"t": "The government will open 25 new schools next month."}}
            if code in risk:
                samples["2"] = {"t": "The central bank did not raise interest rates on Tuesday."}
            result = await engine._local_fields(samples, lang)
            results[code] = len(result)
            print(code, str(len(result))+"/"+str(len(samples)), round(time.monotonic()-t, 2),
                  [v["t"] for v in result.values()], flush=True)
    finally:
        await engine.close()
    count = 2 * len(languages) + len(risk)
    print("TOTAL", len(results), sum(results.values()), "of", count, flush=True)
    assert len(results) == 27 and sum(results.values()) == count


asyncio.run(test())
