from loguru import logger
from sqlalchemy.orm import Session
from src.database.models import User, VerifiedNews, TrackNotification
from src.utils.twilio_helper import twilio_helper
from src.delivery.notification_destinations import notification_phone

class SmsNotifier:
    @staticmethod
    async def broadcast_breaking_news(db: Session, news_item: VerifiedNews):
        """
        Send SMS alerts to opted-in users with a verified phone number for major breaking news (Impact Score >= 9).
        """
        if not news_item or news_item.impact_score is None or news_item.impact_score < 9:
            return

        logger.info(f"🚨 MAJOR BREAKING NEWS DETECTED: {news_item.title} (Score: {news_item.impact_score})")
        
        users = db.query(User).filter(User.verified_login_phone.is_not(None)).all()

        # 2. Define message
        article_url = f"https://ai-news-intelligence-41bab.web.app/share?id={news_item.id}"
        message_body = f"🚨 BREAKING: {news_item.title}\n\nImpact Score: {news_item.impact_score}/10\nRead More: {article_url}\n- AI News Intelligence"

        count = 0
        for user in users:
            phone = notification_phone(db, user)
            if not phone:
                continue
            # CHECK HISTORY: Simple check to avoid double-sending the same breaking news item
            already_notified = db.query(TrackNotification).filter(
                TrackNotification.user_id == user.id,
                TrackNotification.news_id == news_item.id
            ).first()
            
            if already_notified:
                continue

            try:
                success = await twilio_helper.send_sms(phone, message_body)
                if success:
                    # Record that we notified them
                    db.add(TrackNotification(user_id=user.id, news_id=news_item.id))
                    count += 1
            except Exception as e:
                logger.error("Breaking SMS delivery failed ({})", type(e).__name__)

        db.commit()
        logger.info(f"Broadcasted breaking news SMS to {count} users.")
