import os
import sys
from datetime import datetime, timedelta
import logging

# Add project root to sys.path
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.database.models import PublisherStory, ArticleShare, SessionLocal, RawNews, VerifiedNews, SavedArticle, TopicTracking, ReadHistory, BreakingNews, FlaggedArticle, TrackNotification

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("DataRetention")

def prune_old_data(days=10):
    """
    Deletes news articles older than the specified number of days (default 10) to save space and egress.
    Articles saved by users or tracked are preserved.
    """
    db = SessionLocal()
    threshold = datetime.utcnow() - timedelta(days=days)
    
    try:
        logger.info(f"Starting data pruning (Threshold: articles older than {threshold})")
        
        # Age out history first, then preserve all articles still referenced.
        db.query(ReadHistory).filter(ReadHistory.read_at < datetime.utcnow() - timedelta(days=30)).delete(
            synchronize_session=False
        )
        db.query(PublisherStory).filter(PublisherStory.expires_at <= datetime.utcnow()).delete(synchronize_session=False)
        db.query(ArticleShare).filter(ArticleShare.expires_at <= datetime.utcnow()).delete(synchronize_session=False)
        references = (
            ArticleShare.news_id,
            SavedArticle.news_id, TopicTracking.news_id, TrackNotification.news_id,
            BreakingNews.verified_news_id, ReadHistory.news_id, FlaggedArticle.news_id,
        )
        verified_query = db.query(VerifiedNews).filter(
            VerifiedNews.published_at < threshold,
            *(~VerifiedNews.id.in_(db.query(column).filter(column.is_not(None))) for column in references),
        )
        verified_to_delete = verified_query.count()
        if verified_to_delete > 0:
            logger.info(f"Deleting {verified_to_delete} old VerifiedNews records...")
            verified_query.delete(synchronize_session=False)
        else:
            logger.info("No old VerifiedNews to delete.")
            
        referenced = db.query(VerifiedNews.raw_news_id).filter(VerifiedNews.raw_news_id.is_not(None))
        raw_query = db.query(RawNews).filter(RawNews.published_at < threshold, ~RawNews.id.in_(referenced))
        raw_to_delete = raw_query.count()
        if raw_to_delete > 0:
            logger.info(f"Deleting {raw_to_delete} old RawNews records...")
            raw_query.delete(synchronize_session=False)
        else:
            logger.info("No old RawNews to delete.")
            
        db.commit()
        logger.info("Pruning completed successfully.")
        
    except Exception as e:
        db.rollback()
        logger.error(f"Error during pruning: {e}")
    finally:
        db.close()

if __name__ == "__main__":
    # Default to 10 days as requested
    prune_old_data(days=10)
