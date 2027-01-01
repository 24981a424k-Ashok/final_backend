from datetime import datetime, timezone
import logging
from typing import List, Dict, Any
import time
import requests
from src.collectors.news_budget import claim, pause
from src.utils.provider_health import record
from src.config.settings import NEWS_API_KEYS
from src.database.models import SessionLocal, RawNews

logger = logging.getLogger(__name__)

class NewsCollector:
    # Preserve general, business, sport and country coverage on a rotating
    # schedule. Five requests every 15 minutes would require 480 calls/day.
    _feeds = (
        {"language": "en", "pageSize": 70},
        {"category": "business", "country": "in", "pageSize": 30},
        {"language": "en", "category": "sports", "pageSize": 30},
        {"country": "jp", "pageSize": 20},
        {"country": "us", "pageSize": 20},
    )

    def __init__(self):
        self.keys = NEWS_API_KEYS
        self.save_failed = False

    def fetch_recent_news(self, query: str = None, domains: str = None, categories: str = None) -> int:
        self.last_fetch_status = "failed"
        now = int(time.time())
        try:
            key, reason = claim("newsapi", self.keys, now)
            if not key:
                self.last_fetch_status = reason
                return 0
            params = self._feeds[(now // 900) % len(self._feeds)]
            response = requests.get(
                "https://newsapi.org/v2/top-headlines",
                headers={"X-Api-Key": key}, params=params,
                timeout=(2, 6), allow_redirects=False)
            code = response.status_code
            if code != 200:
                state = {401: "invalid", 403: "forbidden", 429: "limited"}.get(code, "failed")
                self.last_fetch_status = state
                ttl = 86400 if code in (401, 403, 429) else 900
                if ttl > 900:
                    pause("newsapi", key, ttl)
                record(key, state, ttl)
                return 0
            data = response.json()
            if data.get("status") != "ok" or not isinstance(data.get("articles"), list):
                return 0
            articles = []
            for row in data["articles"]:
                if not isinstance(row, dict) or not isinstance(row.get("title"), str):
                    continue
                if not row["title"].strip() or row["title"] == "[Removed]":
                    continue
                if not isinstance(row.get("url"), str) or not row["url"].startswith(("https://", "http://")):
                    continue
                if params.get("country"):
                    row["target_country"] = params["country"]
                articles.append(row)
            record(key, "working", 3600)
            saved_count = self._save_articles(articles) if articles else 0
            self.last_fetch_status = "failed" if self.save_failed else ("completed" if articles else "empty")
            return saved_count
        except Exception as exc:
            logger.warning("NewsAPI collection failed (%s)", type(exc).__name__)
            return 0

    def _save_articles(self, articles: List[Dict[str, Any]]) -> int:
        self.save_failed = False
        session = SessionLocal()
        count = 0
        seen_urls = set()
        try:
            for article in articles:
                url = article.get('url')
                if not url:
                    continue

                # Check for duplicates (DB + Current Batch)
                if url in seen_urls:
                    continue

                exists = session.query(RawNews).filter(RawNews.url == url).first()
                if exists:
                    continue

                seen_urls.add(url)

                try:
                    pub_dt = datetime.fromisoformat(article.get("publishedAt"))
                    if pub_dt.tzinfo:
                        pub_dt = pub_dt.astimezone(timezone.utc).replace(tzinfo=None)
                except (ValueError, TypeError):
                    # Do not stamp old or malformed stories with today's date.
                    continue
                source = article.get("source")
                if not isinstance(source, dict):
                    source = {}

                raw_news = RawNews(
                    source_id=source.get('id'),
                    source_name=source.get('name'),
                    author=article.get('author'),
                    title=article.get('title'),
                    description=article.get('description'),
                    url=url,
                    url_to_image=article.get('urlToImage'),
                    published_at=pub_dt,
                    content=article.get('content'),
                    country=article.get('target_country')
                )
                session.add(raw_news)
                count += 1

            session.commit()
            logger.info(f"Saved {count} new articles.")
            return count
        except Exception as e:
            self.save_failed = True
            logger.error(f"Database error: {type(e).__name__}")
            session.rollback()
            return 0
        finally:
            session.close()

if __name__ == "__main__":
    # Test run
    collector = NewsCollector()
    collector.fetch_recent_news()
