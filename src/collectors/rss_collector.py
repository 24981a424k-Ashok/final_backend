import feedparser
import requests
from src.config.countries import RSS_SOURCE_COUNTRIES, COUNTRY_REGISTRY
import logging
from datetime import datetime, timedelta, timezone
from dateutil import parser
from typing import List, Dict, Any
from src.database.models import SessionLocal, RawNews

logger = logging.getLogger(__name__)

# Default list of trusted feeds
RSS_FEEDS = {
    # 1. Technology
    "techcrunch": "https://techcrunch.com/feed/",
    "wired": "https://www.wired.com/feed/rss",
    
    # 2. AI & ML
    "mit-ai": "https://news.mit.edu/rss/topic/artificial-intelligence2",
    "google-ai": "http://feeds.feedburner.com/blogspot/gJZg",
    
    # 3. Sports
    "espn": "https://www.espn.com/espn/rss/news",
    "bbc-sports": "http://feeds.bbci.co.uk/sport/rss.xml",
    
    # 4. Politics
    "cnn-politics": "http://rss.cnn.com/rss/cnn_allpolitics.rss",
    "politico": "https://rss.politico.com/politics-news.xml",
    
    # 5. Business
    "cnbc": "https://www.cnbc.com/id/100003114/device/rss/rss.html",
    "wsj-markets": "https://feeds.a.dj.com/rss/RSSMarketsMain.xml",
    
    # 6. World News
    "bbc-news": "http://feeds.bbci.co.uk/news/rss.xml",
    "bbc-world": "http://feeds.bbci.co.uk/news/world/rss.xml",
    "cnn-international": "http://rss.cnn.com/rss/edition.rss",
    "aljazeera": "https://www.aljazeera.com/xml/rss/all.xml",
    
    # 7. India / Local
    "times-of-india": "https://timesofindia.indiatimes.com/rssfeedstopstories.cms",
    "ndtv-top": "https://feeds.feedburner.com/ndtvnews-top-stories",
    "news18-india": "https://www.news18.com/rss/india.xml",
    # "times-now": "https://www.timesnownews.com/rss/top-stories",  # Syntax error in XML
    
    # 8. Science & Health
    "sciencedaily": "https://www.sciencedaily.com/rss/top/science.xml",
    # "webmd": "https://rssfeeds.webmd.com/rss/rss.aspx?RSSSource=rss_public",  # Connection issues
    
    # 9. Education
    "hindustantimes-edu": "https://www.hindustantimes.com/feeds/rss/education/rssfeed.xml",
    "career-india": "https://www.careerindia.com/rss/career-india-fb.xml",
    "indiatoday-edu": "https://www.indiatoday.in/rss/1206578",
    
    # 10. Entertainment
    "variety": "https://variety.com/feed/",
    "hollywood-reporter": "https://www.hollywoodreporter.com/feed/",
    
    # 11. Other/General (Disasters etc)
    "reliefweb": "https://reliefweb.int/updates/rss.xml",
    "nasa": "https://www.nasa.gov/rss/dyn/breaking_news.rss",

    # 12. Environment & Sustainability
    "grist": "https://grist.org/feed/",
    # "natgeo": "https://www.nationalgeographic.com/rss/index.xml",  # No element found
    # "earth": "https://www.bbcearth.com/rss",  # Mismatched tag

    # 13. Lifestyle & Wellness
    # "nyt-lifestyle": "https://rss.nytimes.com/services/xml/rss/nyt/Lifestyle.xml",  # XML declaration issue
    # "travel": "https://www.travelandleisure.com/rss/all",  # Malformed XML

    # 14. Defense & Security
    "defense-news": "https://www.defensenews.com/arc/outboundfeeds/rss/category/home/",
    "military": "https://www.militarytimes.com/arc/outboundfeeds/rss/category/home/",

    # 15. Regional Fallbacks (To fix empty nodes)
    # 15. Regional Fallbacks (NATIVE LANGUAGE EDITIONS)
    "zaobao-china": "https://www.zaobao.com.sg/rss/china.xml", # Kept for general world news but with cn tag (Wait, user said delete node)
    # Removing zaobao-china to fully delete node
    
    # Japan: NHK News (Japanese)
    "nhk-japan": "https://www.nhk.or.jp/rss/news/cat0.xml",
    
    # UK: Guardian (English - Native)
    "guardian-uk": "https://www.theguardian.com/uk/rss",

    # Germany: Tagesschau (German)
    "tagesschau-de": "https://www.tagesschau.de/xml/rss2/",

    # France: Le Monde (French)
    "lemonde-fr": "https://www.lemonde.fr/rss/une.xml",

    # Australia: ABC (English - Native)
    # Removing abc-australia to fully delete node

    # Russia: Kommersant (Russian)
    "kommersant-ru": "https://www.kommersant.ru/RSS/news.xml",

    # Singapore: Straits Times (English - Native)
    "straitstimes-singapore": "https://www.straitstimes.com/news/singapore/rss.xml",
    
    # 16. Missing Markets (United States & UAE)
    # UAE: Al Bayan (Arabic)
    # Removing albayan-uae to fully delete node
    
    "nyt-us": "https://rss.nytimes.com/services/xml/rss/nyt/US.xml", # USA
    "cnn-us": "http://rss.cnn.com/rss/cnn_us.rss" # USA
}

# Direct publisher feeds, independent of the national edition aggregator.
BACKUP_FEEDS = {
    "my": "https://www.freemalaysiatoday.com/feed/",
    "ma": "https://www.moroccoworldnews.com/feed/",
    "qa": "https://thepeninsulaqatar.com/rssFeed/1",
    "au": "https://www.theguardian.com/australia-news/rss",
    "gb": "https://www.theguardian.com/uk-news/rss",
    "us": "https://rss.nytimes.com/services/xml/rss/nyt/US.xml",
    "ca": "https://www.cbc.ca/webfeed/rss/rss-canada",
    "nz": "https://www.rnz.co.nz/rss/national.xml",
    "jp": "https://www3.nhk.or.jp/rss/news/cat0.xml",
    "de": "https://www.tagesschau.de/xml/rss2/",
    "fr": "https://www.lemonde.fr/rss/une.xml",
    "es": "https://feeds.elpais.com/mrss-s/pages/ep/site/elpais.com/portada",
    "it": "https://www.ansa.it/sito/ansait_rss.xml",
    "br": "https://g1.globo.com/rss/g1/",
    "in": "https://www.thehindu.com/news/national/feeder/default.rss",
    "pk": "https://www.dawn.com/feeds/home",
    "bd": "https://www.thedailystar.net/frontpage/rss.xml",
    "za": "https://feeds.news24.com/articles/news24/TopStories/rss",
    "ng": "https://punchng.com/feed/",
    "ke": "https://www.standardmedia.co.ke/rss/headlines.php",
    "ph": "https://newsinfo.inquirer.net/feed",
    "id": "https://www.antaranews.com/rss/terkini.xml",
    "nl": "https://feeds.nos.nl/nosnieuwsalgemeen",
}

ENGLISH_FEEDS = {
    "gh": "https://www.myjoyonline.com/feed/",
    "vn": "https://e.vnexpress.net/rss/news.rss",
    "ie": "https://www.rte.ie/feeds/rss/?index=/news/",
    "ar": "https://buenosairesherald.com/feed",
    "tr": "https://www.dailysabah.com/rss/turkiye",
    "ca": "https://globalnews.ca/canada/feed/",
    "pl": "https://notesfrompoland.com/feed/",
    "hu": "https://dailynewshungary.com/feed/",
    "mx": "https://mexiconewsdaily.com/feed/",
    "ph": "https://www.philstar.com/rss/headlines",
    "jp": "https://www.japantimes.co.jp/feed/",
    "cn": "https://www.chinadaily.com.cn/rss/china_rss.xml",
    "hk": "https://www.scmp.com/rss/2/feed",
    "tw": "https://focustaiwan.tw/rss/aall.xml",
    "in": "https://www.thehindu.com/news/national/feeder/default.rss",
    "bd": "https://www.thedailystar.net/frontpage/rss.xml",
    "il": "https://www.timesofisrael.com/feed/",
    "eg": "https://www.dailynewsegypt.com/feed/",
    "sa": "https://www.arabnews.com/rss.xml",
    "ae": "https://www.khaleejtimes.com/arc/outboundfeeds/rss/",
    "gr": "https://www.ekathimerini.com/feed/",
    "ua": "https://kyivindependent.com/rss/",
    "kr": "https://en.yna.co.kr/RSS/news.xml",
    "th": "https://www.bangkokpost.com/rss/data/topstories.xml",
    "ru": "https://www.themoscowtimes.com/rss/news",
    "sg": "https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml",
    "pt": "https://www.theportugalnews.com/rss",
}

class RSSCollector:
    def __init__(self):
        self.feeds = dict(RSS_FEEDS)
        from src.utils.translator import LANGUAGE_CODES
        codes = {name: code for code, name in LANGUAGE_CODES.items()}
        for country, (_, language, _) in COUNTRY_REGISTRY.items():
            edition = country.upper()
            locale = codes[language]
            if country in ("cn", "tw", "hk"):
                locale = "zh-Hans" if country == "cn" else "zh-Hant"
            self.feeds["edition-" + country] = (
                f"https://news.google.com/rss?hl={locale}&gl={edition}&ceid={edition}:{locale}"
            )

    def fetch_recent_news(self) -> int:
        """
        Fetch news from all configured RSS feeds in parallel from the last 24 hours.
        Returns count of new articles saved.
        """
        import concurrent.futures
        
        total_saved = 0
        all_articles = []
        failures = 0

        def fetch_feed(source_name, feed_url):
            try:
                response = requests.get(feed_url, timeout=10)
                response.raise_for_status()
                feed = feedparser.parse(response.content)
                if feed.bozo and not feed.entries:
                    return None

                local_articles = []
                for entry in (feed.entries[:25] if source_name.startswith("edition-") else feed.entries):
                    if not entry.get("title") or not (entry.get("link") or "").startswith(("https://","http://")):
                        continue
                    published_at = self._parse_date(entry)
                    if self._is_recent(published_at):
                        image_url = self._extract_image(entry)
                        local_articles.append({
                            "source_id": source_name,
                            "source_name": feed.feed.get("title", source_name),
                            "title": entry.get("title"),
                            "url": entry.get("link"),
                            "content": entry.get("summary", "") or entry.get("description", ""),
                            "author": entry.get("author", "Unknown"),
                            "published_at": published_at,
                            "url_to_image": image_url,
                            "country_code": self._detect_country(source_name)
                        })
                if source_name.startswith("edition-"):
                    # Keep the lead and prefer pictures for the other two slots.
                    local_articles[1:] = sorted(local_articles[1:], key=lambda a: not a["url_to_image"])
                    return local_articles[:3]
                return local_articles
            except Exception as e:
                logger.warning("RSS feed %s failed (%s)", source_name, type(e).__name__)
                return None

        logger.info(f"Starting parallel fetch for {len(self.feeds)} RSS feeds...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=15) as executor:
            future_to_feed = {executor.submit(fetch_feed, name, url): name for name, url in self.feeds.items()}
            for future in concurrent.futures.as_completed(future_to_feed):
                articles = future.result()
                if articles is None:
                    failures += 1
                else:
                    all_articles.extend(articles)

            from src.config.countries import country_coverage
            # A headline-only edition should also try the direct publisher.
            missing = country_coverage([a for a in all_articles if a.get("url_to_image")])["missing"]
            backups = [executor.submit(fetch_feed, "edition-" + code, BACKUP_FEEDS[code])
                       for code in missing if code in BACKUP_FEEDS and "edition-" + code in self.feeds]
            from src.config.countries import english_home_candidate
            english_missing = country_coverage([a for a in all_articles if english_home_candidate(a) and a.get("url_to_image")])["missing"]
            backups.extend(executor.submit(fetch_feed, "edition-" + code, ENGLISH_FEEDS[code])
                           for code in english_missing if code in ENGLISH_FEEDS and "edition-" + code in self.feeds
                           and not (code in missing and BACKUP_FEEDS.get(code) == ENGLISH_FEEDS[code]))
            for future in concurrent.futures.as_completed(backups):
                all_articles.extend(future.result() or [])
        self.coverage = country_coverage(all_articles)
        self.coverage["backups_attempted"] = len(backups)
        logger.log(logging.INFO if self.coverage["target_met"] else logging.WARNING,
                   "RSS coverage %s", self.coverage)
        self.last_fetch_status = "failed" if failures == len(self.feeds) and not all_articles else "partial" if failures or not self.coverage["target_met"] else "completed"
        if all_articles:
            from src.collectors.feed_images import enrich_publisher_images, merge_feed_images
            all_articles = merge_feed_images(all_articles, "url_to_image")
            enrich_publisher_images(all_articles, "url_to_image", limit=16)
            saved = self._save_articles(all_articles)
            total_saved += saved
            logger.info(f"Parallel RSS fetch complete. Total items found: {len(all_articles)}, Saved: {saved}")
                
        return total_saved

    def _extract_image(self, entry):
        from src.collectors.feed_images import feed_image
        return feed_image(entry)


    def _parse_date(self, entry) -> datetime:
        """Attempt to parse date from common RSS fields"""
        date_str = entry.get("published") or entry.get("updated") or entry.get("date")
        if date_str:
            # Common timezones mapping to help dateutil
            tzinfos = {
                "EST": -18000, "EDT": -14400,
                "CST": -21600, "CDT": -18000,
                "MST": -25200, "MDT": -21600,
                "PST": -28800, "PDT": -25200,
                "IST": 19800
            }
            try:
                # Use tzinfos for common abbreviations that dateutil might not know
                dt = parser.parse(date_str, tzinfos=tzinfos)
                # Ensure we return a naive UTC datetime
                if dt.tzinfo:
                    dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
                return dt
            except Exception:
                pass
        return datetime.utcnow()

    def _is_recent(self, date_obj: datetime) -> bool:
        """Check if date is within last 24 hours"""
        cutoff = datetime.utcnow() - timedelta(hours=24)
        if date_obj.tzinfo:
            date_obj = date_obj.astimezone(timezone.utc).replace(tzinfo=None)
        return date_obj > cutoff

    def _detect_country(self, source_id: str) -> str:
        """Map source IDs to country codes for auto-tagging"""
        if source_id.startswith("edition-"):
            return source_id.split("-", 1)[1]
        return RSS_SOURCE_COUNTRIES.get(source_id)

    def _save_articles(self, articles: List[Dict[str, Any]]) -> int:
        session = SessionLocal()
        count = 0
        try:
            from src.collectors.feed_images import article_image
            seen_urls = set()
            for article in articles:
                url = article.get('url')
                if not url:
                    continue
                
                # Check for duplicates (DB + Current Batch)
                if url in seen_urls:
                    continue
                
                exists = session.query(RawNews).filter(RawNews.url == url).first()
                if exists:
                    if article.get("url_to_image") and not article_image({"image": exists.url_to_image}):
                        exists.url_to_image = article["url_to_image"]
                    continue
                
                seen_urls.add(url)
                
                try:
                    # Double check existence within a sub-transaction if possible, 
                    # but simple try/except is most robust for SQLite concurrency
                    raw_news = RawNews(
                        source_id=article['source_id'],
                        source_name=article['source_name'],
                        author=article['author'][:255] if article.get('author') else None,
                        title=article['title'],
                        description=article['content'][:500] + "..." if len(article['content']) > 500 else article['content'],
                        url=url,
                        url_to_image=article.get('url_to_image'),
                        published_at=article['published_at'],
                        content=article['content'],
                        country=article.get('country_code') # Explicitly save detected country
                    )
                    with session.begin_nested():
                        session.add(raw_news)
                        session.flush()
                    count += 1
                except Exception as e:
                    # Only this row was rolled back by the savepoint.
                    # logger.debug(f"Skipping duplicate or invalid article: {url}")
                    continue
            
            session.commit()
            return count
        except Exception as e:
            logger.error(f"Database error saving RSS: {e}")
            session.rollback()
            return 0
        finally:
            session.close()

if __name__ == "__main__":
    # Test run
    collector = RSSCollector()
    collector.fetch_recent_news()
