import os
import requests
import logging
from datetime import datetime
from typing import List, Dict, Any
from src.database.models import SessionLocal, RawNews
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

class YahooFinanceCollector:
    def __init__(self):
        self.api_key = os.getenv("YAHOO_FINANCE_API_KEY")
        self.api_host = os.getenv("YAHOO_FINANCE_API_HOST", "yahoo-finance166.p.rapidapi.com")
        self.base_url = f"https://{self.api_host}/api/news/list"

    def fetch_recent_news(self, snippet_count: int = 50, region: str = "US") -> int:
        """
        Fetch news from Yahoo Finance RapidAPI and store in the RawNews table.
        """
        if not self.api_key:
            logger.warning("Yahoo Finance RapidAPI key is missing!")
            return 0

        logger.info(f"Yahoo Finance: Fetching recent news (region={region}, snippet_count={snippet_count})...")

        headers = {
            "Content-Type": "application/json",
            "x-rapidapi-host": self.api_host,
            "x-rapidapi-key": self.api_key
        }

        params = {
            "snippetCount": str(snippet_count),
            "region": region
        }

        try:
            response = requests.get(self.base_url, headers=headers, params=params, timeout=30)
            if response.status_code == 200:
                payload = response.json()

                # Check different possible paths in payload
                articles = []
                data_obj = payload.get("data", {})

                # Look inside ntk -> stream
                ntk = data_obj.get("ntk", {})
                stream = ntk.get("stream", [])
                if not stream:
                    # Look inside main -> stream
                    main_obj = data_obj.get("main", {})
                    stream = main_obj.get("stream", [])

                for item in stream:
                    editorial = item.get("editorialContent", {})
                    if editorial:
                        articles.append(editorial)
                    else:
                        content = item.get("content", {})
                        if content:
                            articles.append({"content": content})

                return self._save_articles(articles)
            else:
                logger.error(f"Yahoo Finance API error: {response.status_code} - {response.text}")
                return 0
        except Exception as e:
            logger.error(f"Yahoo Finance fetch failed: {e}")
            return 0

    def _save_articles(self, articles: List[Dict[str, Any]]) -> int:
        session = SessionLocal()
        count = 0
        try:
            for art in articles:
                content = art.get("content") or art

                # Get URL
                url = (
                    content.get("clickThroughUrl", {}).get("url") or
                    content.get("canonicalUrl", {}).get("url") or
                    content.get("providerContentUrl") or
                    art.get("url")
                )
                if not url:
                    continue

                # Check for duplicates
                exists = session.query(RawNews).filter(RawNews.url == url).first()
                if exists:
                    continue

                # Parse date
                pub_date_str = content.get("pubDate") or content.get("pub_date") or art.get("publishTime")
                try:
                    # e.g., 2026-07-11T11:00:47Z
                    pub_dt = datetime.strptime(pub_date_str.replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
                except Exception:
                    pub_dt = datetime.utcnow()

                # Get title
                title = content.get("title") or art.get("title") or "Yahoo Finance News"

                # Get image
                image_url = None
                thumbnail = content.get("thumbnail") or art.get("thumbnail") or {}
                resolutions = thumbnail.get("resolutions", [])
                if resolutions:
                    # Try to find the original or largest image
                    orig = next((r for r in resolutions if r.get("tag") == "original"), resolutions[0])
                    image_url = orig.get("url")

                # Get source
                provider = content.get("provider") or {}
                source_name = provider.get("displayName") or content.get("source_name") or "Yahoo Finance"

                # Get description
                description = content.get("summary") or content.get("description") or art.get("summary")

                raw_news = RawNews(
                    source_id=f"yahoo-finance-{abs(hash(url)) % 100000}",
                    source_name=source_name,
                    author=source_name,
                    title=title,
                    description=description,
                    url=url,
                    url_to_image=image_url,
                    published_at=pub_dt,
                    content=description,  # Set content to summary since full content isn't in feed
                    country="us",
                    processed=False
                )
                session.add(raw_news)
                count += 1

            session.commit()
            logger.info(f"Yahoo Finance: Saved {count} articles.")
            return count
        except Exception as e:
            logger.error(f"Yahoo Finance database error: {e}")
            session.rollback()
            return 0
        finally:
            session.close()

if __name__ == "__main__":
    collector = YahooFinanceCollector()
    collector.fetch_recent_news()
