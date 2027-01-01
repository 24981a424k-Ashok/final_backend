"""Bound GNews traffic to one country request per scheduled quarter hour."""
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import requests

from src.config import settings
from src.config.countries import GNEWS_COUNTRIES
from src.database.models import RawNews, SessionLocal
from src.utils.provider_health import record
from src.collectors.news_budget import claim, pause

logger = logging.getLogger(__name__)

# One request per quarter hour for the entire scheduler, including retries.
# Redis coordinates processes. A standalone scheduler uses the local guard.
_LANG = dict(jp="ja", cn="zh", ru="ru", de="de", fr="fr", it="it", es="es",
             ar="es", mx="es", br="pt", pt="pt", at="de", nl="nl", tw="zh",
             pl="pl", se="sv", tr="tr", ua="uk", kr="ko", id="id", eg="ar",
             sa="ar", ae="ar", vn="vi", il="he", th="th", ro="ro", hu="hu",
             cz="cs", fi="fi", gr="el", cl="es", co="es", pe="es", bd="bn", hk="zh", ch="de")
_FEATURES = {
    'us': '("Stock Market" OR "Fed News" OR "Corporate News" OR "AI" OR "Tech" OR "Startup")',
    'gb': '("Policy" OR "Regulation" OR "Global Finance" OR "UK–EU relations")',
    'de': '("EU economy" OR "Industry news" OR "Energy policy" OR "Climate policy")',
    'jp': '("Technology" OR "Robotics" OR "Market" OR "Currency")',
    'sg': '("Startup" OR "Fintech" OR "ASEAN economy")',
    'in': '("Policy" OR "Market" OR "Economy" OR "Tech" OR "Startup" OR "Infrastructure" OR "Education" OR "Scholarship" OR "Entrance Exam" OR "Student News")'
}


class GNewsCollector:
    def __init__(self):
        self.api_keys = []
        if settings.GNEWS_API_KEY:
            self.api_keys.append(settings.GNEWS_API_KEY)
        if settings.GNEWS_API_KEY_2:
            self.api_keys.append(settings.GNEWS_API_KEY_2)

        self.base_url = "https://gnews.io/api/v4"
        if not self.api_keys:
            logger.warning("GNews API Key is missing!")

    def fetch_country_news(self, countries: List[str] | None = None) -> int:
        self.last_fetch_status = "skipped"
        targets = tuple(dict.fromkeys(GNEWS_COUNTRIES if countries is None else countries))
        if not targets or not self.api_keys:
            return 0
        now = int(time.time())
        slot = now // 900
        country = targets[slot % len(targets)]
        try:
            key, reason = claim("gnews", self.api_keys, now)
            if not key:
                self.last_fetch_status = reason
                return 0
            # Alternate specialist searches with general headlines without
            # making a second call in the same cycle.
            params = {"lang": _LANG.get(country, "en"), "country": country, "max": 10}
            endpoint = "/top-headlines"
            if country in _FEATURES and (slot // len(targets)) % 2:
                endpoint = "/search"
                params["q"] = _FEATURES[country]
            response = requests.get(
                self.base_url + endpoint, headers={"X-Api-Key": key},
                params=params,
                timeout=(2, 6), allow_redirects=False)
            if response.status_code != 200:
                code = response.status_code
                state = {401: "invalid", 403: "forbidden", 429: "limited"}.get(code, "failed")
                self.last_fetch_status = state
                ttl = 86400 if code == 401 else 900
                if code in (403, 429):
                    ttl = max(900, 86400 - now % 86400)
                if code in (401, 403, 429):
                    pause("gnews", key, ttl)
                record(key, state, ttl)
                return 0
            rows = response.json()["articles"]
            if not isinstance(rows, list):
                raise ValueError("Missing articles")
            valid = [r for r in rows if isinstance(r, dict) and isinstance(r.get("title"), str)
                     and r["title"].strip() and isinstance(r.get("url"), str)
                     and r["url"].startswith(("http://", "https://"))]
            if rows and not valid:
                raise ValueError("No usable articles")
            record(key, "working", 3600)
            count = self._save_articles(valid, country) if valid else 0
            self.last_fetch_status = "completed" if valid else "empty"
            return count
        except Exception as exc:
            self.last_fetch_status = "failed"
            logger.warning("GNews failed for %s (%s)", country, type(exc).__name__)
            return 0

    def _save_articles(self, articles: List[Dict[str, Any]], country_code: str) -> int:
        session = SessionLocal()
        count = 0
        try:
            seen = set()
            for article in articles:
                url = article.get('url')
                if not url or url in seen:
                    continue

                seen.add(url)
                # Check for duplicates
                exists = session.query(RawNews).filter(RawNews.url == url).first()
                if exists:
                    continue

                # GNews date format: 2024-02-13T12:00:00Z
                pub_date = article.get('publishedAt')
                try:
                    pub_dt = datetime.fromisoformat(pub_date)
                    if pub_dt.tzinfo:
                        pub_dt = pub_dt.astimezone(timezone.utc).replace(tzinfo=None)
                except (ValueError, TypeError):
                    continue

                # --- DIVERSITY FILTER: CAPPING SPORTS OVER-SATURATION ---
                title_lower = (article.get('title') or "").lower()
                is_sports = any(k in title_lower for k in ["cricket", "ipl", "match", "tournament", "scored", "wicket", "stadium", "sports", "football", "olympic", "fifa", "premier league"])

                if is_sports:
                    # Check how many sports articles we already saved in THIS session (last 1 hour to be safe)
                    sports_limit = 5
                    saved_sports = session.query(RawNews).filter(
                        RawNews.published_at >= datetime.utcnow() - timedelta(hours=1),
                        (RawNews.title.like("%cricket%") | RawNews.title.like("%ipl%") | RawNews.title.like("%match%") | RawNews.title.like("%sports%"))
                    ).count()

                    if saved_sports >= sports_limit:
                        continue

                source = article.get("source")
                source_name = source.get("name") if isinstance(source, dict) else None
                raw_news = RawNews(
                    source_id=f"gnews-{country_code}-{abs(hash(url)) % 100000}",
                    source_name=source_name or "GNews",
                    author=source_name,
                    title=article.get('title'),
                    description=article.get('description'),
                    url=url,
                    url_to_image=article.get('image'),
                    published_at=pub_dt,
                    content=article.get('content'),
                    country=country_code
                )
                session.add(raw_news)
                count += 1

            session.commit()
            logger.info(f"GNews: Saved {count} articles for {country_code}.")
            return count
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

if __name__ == "__main__":
    collector = GNewsCollector()
    collector.fetch_country_news()
