import os
import tweepy
import logging
import time
from typing import List, Dict, Any
from src.database.models import SessionLocal, RawNews
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

logger = logging.getLogger(__name__)

class TwitterCollector:
    """
    Collects top news and updates from X (Twitter) using Tweepy.
    Skip unavailable feeds without publishing synthetic posts.
    """
    
    _resume_at = 0.0

    def __init__(self):
        # API Keys from environment
        self.consumer_key = os.getenv("TWITTER_CONSUMER_KEY")
        self.consumer_secret = os.getenv("TWITTER_CONSUMER_SECRET")
        self.access_token = os.getenv("TWITTER_ACCESS_TOKEN")
        self.access_token_secret = os.getenv("TWITTER_ACCESS_SECRET")
        self.bearer_token = os.getenv("TWITTER_BEARER_TOKEN")
        
        try:
            # Initialize Tweepy Client (API v2)
            if self.bearer_token:
                self.client = tweepy.Client(
                    bearer_token=self.bearer_token,
                    consumer_key=self.consumer_key,
                    consumer_secret=self.consumer_secret,
                    access_token=self.access_token,
                    access_token_secret=self.access_token_secret,
                    wait_on_rate_limit=False
                )
            else:
                self.client = None
                logger.warning("Twitter token missing. Skipping source.")
        except Exception as e:
            logger.error(f"Failed to initialize Twitter client: {e}")
            self.client = None

    def fetch_top_updates(self, limit: int = 25) -> int:
        """Fetch news from X and save to database."""
        self.last_fetch_status = "skipped"
        if not self.client or time.monotonic() < self._resume_at:
            return 0
        
        self.last_fetch_status = "completed"
        all_tweets = []
        try:
            # Expanded Query for major tech/news/leadership/space handles (25+ variety)
            queries = [
                "(from:OpenAI OR from:GoogleDeepMind OR from:NASA OR from:ISRO OR from:NarendraModi) news",
                "(from:TechCrunch OR from:TheVerge OR from:Wired OR from:BBCWorld OR from:Reuters) news",
                "(from:ElonMusk OR from:SatyaNadella OR from:SundarPichai OR from:SamA OR from:JeffBezos) AI"
            ]
            
            for query in queries:
                response = self.client.search_recent_tweets(
                    query=query, 
                    tweet_fields=['created_at', 'public_metrics', 'entities', 'author_id'],
                    max_results=min(limit, 20),
                    expansions=['author_id']
                )
                
                if response.data:
                    authors = {u.id: u for u in response.includes.get('users', [])}
                    for tweet in response.data:
                        author = authors.get(tweet.author_id)
                        author_name = author.username if author else "Unknown"
                        
                        img_url = None
                        if 'entities' in tweet and 'urls' in tweet.entities:
                            for url_obj in tweet.entities['urls']:
                                if 'images' in url_obj:
                                    img_url = url_obj['images'][0]['url']
                                    break

                        all_tweets.append({
                            "source_id": f"x-{tweet.id}",
                            "source_name": f"X (@{author_name})",
                            "author": author_name,
                            "title": tweet.text,
                            "url": f"https://twitter.com/{author_name}/status/{tweet.id}",
                            "content": tweet.text,
                            "published_at": tweet.created_at,
                            "url_to_image": img_url,
                            "engagement": tweet.public_metrics
                        })

        except Exception as e:
            self.last_fetch_status = "partial" if all_tweets else "failed"
            response = getattr(e, "response", None)
            code = getattr(response, "status_code", None)
            if code in (401, 402, 403, 429):
                delay = 900 if code == 429 else 3600
                reset = getattr(response, "headers", {}).get("x-rate-limit-reset", "")
                if str(reset).isdigit() and len(str(reset)) <= 12:
                    delay = max(delay, int(reset) - time.time())
                type(self)._resume_at = time.monotonic() + delay
            logger.warning("Twitter unavailable (status %s), skipping source", code)
        return self._save_tweets(all_tweets) if all_tweets else 0

    def _save_tweets(self, items: List[Dict[str, Any]]) -> int:
        session = SessionLocal()
        count = 0
        try:
            seen_urls = set()
            for item in items:
                if item['url'] in seen_urls: continue
                exists = session.query(RawNews).filter(RawNews.url == item['url']).first()
                if exists: continue
                
                seen_urls.add(item['url'])
                
                raw_news = RawNews(
                    source_id=item['source_id'],
                    source_name=item['source_name'],
                    author=item['author'],
                    title=item['title'],
                    description=item['content'][:500],
                    url=item['url'],
                    url_to_image=item['url_to_image'],
                    published_at=item['published_at'],
                    content=item['content']
                )
                session.add(raw_news)
                count += 1
            session.commit()
            return count
        except Exception as e:
            # Handle unique constraint explicitly to avoid noise
            if "UNIQUE constraint failed" in str(e) or "IntegrityError" in str(e):
                logger.info("Duplicate tweets skipped during save.")
                session.rollback()
                return count
            
            logger.error(f"Error saving tweets: {e}")
            session.rollback()
            return 0
        finally:
            session.close()
