from src.database.models import PushRegistration
import asyncio
from html import escape
from datetime import datetime, timedelta
from typing import List
from firebase_admin import messaging
from loguru import logger
from sqlalchemy.orm import Session
from src.database.models import User, Subscription, TrackNotification
from src.utils.twilio_helper import twilio_helper
from src.delivery.notification_destinations import notification_phone

_CATEGORY_NAMES = {
    "tech": "technology", "finance": "business & economy", "business": "business & economy",
    "ai": "ai & machine learning", "geopolitics": "politics",
}


def _category_name(value):
    key = (value or "").strip().lower()
    return _CATEGORY_NAMES.get(key, key)


def push_kind(category, sub_category=None, default="breaking"):
    if category and _category_name(category) in {"politics", "defense & security"}:
        return "policy"
    section = (category or "") + " " + (sub_category or "")
    if any(word in section.lower() for word in ("scholarship", "exam", "admission", "deadline", "internship")):
        return "deadline"
    return default


def push_users(db):
    active_ids = db.query(PushRegistration.user_id).filter(PushRegistration.expires_at > datetime.utcnow())
    return db.query(User).filter((User.push_token.is_not(None)) | User.id.in_(active_ids))


def active_push_tokens(db, user):
    current = db.query(PushRegistration.token).filter(
        PushRegistration.user_id == user.id, PushRegistration.expires_at > datetime.utcnow(),
    ).all()
    return list(dict.fromkeys([token for (token,) in current] + ([user.push_token] if user.push_token else [])))


def push_allowed(db, user, category=None, kind="breaking"):
    if not active_push_tokens(db, user):
        return False
    prefs = user.notification_preferences or {}
    flag = "deadlinesEnabled" if kind == "deadline" else kind + "Enabled"
    if not prefs.get("globalEnabled", True) or not prefs.get(flag, kind != "digest"):
        return False
    categories = prefs.get("selectedCats")
    if categories is not None and category and _category_name(category) not in {_category_name(name) for name in categories}:
        return False
    frequency = prefs.get("frequency", "immediate")
    if frequency == "immediate":
        return True
    now = datetime.utcnow()
    if kind == "digest":
        return frequency == "daily" or now.weekday() == 0
    cutoff = now - timedelta(days=7 if frequency == "weekly" else 1)
    return not db.query(TrackNotification.id).filter(
        TrackNotification.user_id == user.id, TrackNotification.notified_at >= cutoff
    ).first()


class NotificationManager:
    @staticmethod
    def send_push_notification(tokens: List[str], title: str, body: str, data: dict = None):
        """Send each device token through its matching push provider."""
        import os
        import httpx
        accepted = set()
        expo, fcm = [], []
        for token in dict.fromkeys(tokens):
            (expo if token.startswith(("ExpoPushToken[", "ExponentPushToken[")) else fcm).append(token)

        if expo:
            secret = os.getenv("EXPO_PUSH_ACCESS_TOKEN")
            headers = {"Authorization": f"Bearer {secret}"} if secret else {}
            for offset in range(0, len(expo), 100):
                try:
                    result = httpx.post(
                        "https://exp.host/--/api/v2/push/send", headers=headers, timeout=10,
                        json=[{"to": token, "title": title, "body": body, "data": data or {}}
                              for token in expo[offset:offset + 100]],
                    )
                    result.raise_for_status()
                    counts = result.json().get("data", [])
                    accepted.update(token for token, item in zip(expo[offset:offset + 100], counts)
                                    if item.get("status") == "ok")
                    logger.info("Expo push accepted {} of {} registrations",
                                sum(item.get("status") == "ok" for item in counts), len(counts))
                except Exception as exc:
                    logger.warning("Expo push failed ({})", type(exc).__name__)

        if fcm:
            from src.config.firebase_config import initialize_firebase
            try:
                initialize_firebase()
            except Exception as exc:
                logger.warning("FCM setup unavailable ({})", type(exc).__name__)
                return accepted
        for offset in range(0, len(fcm), 500):
            try:
                message = messaging.MulticastMessage(
                    notification=messaging.Notification(title=title, body=body),
                    data=data or {}, tokens=fcm[offset:offset + 500],
                )
                response = messaging.send_each_for_multicast(message)
                accepted.update(token for token, item in zip(fcm[offset:offset + 500], response.responses)
                                if item.success)
                logger.info("Firebase push accepted {} registrations", response.success_count)
            except Exception as exc:
                logger.warning("Firebase push failed ({})", type(exc).__name__)
        return accepted

    @staticmethod
    def send_email(email: str, title: str, body: str):
        from src.services.resend_email import ResendEmailManager
        return ResendEmailManager().send_email(email, title, escape(body).replace("\n", "<br>"))

    @staticmethod
    async def send_sms(phone: str, body: str):
        """Send SMS via Twilio helper."""
        if not phone: return
        return await twilio_helper.send_sms(phone, body)

    @staticmethod
    async def notify_subscribers(db: Session, category: str, news_title: str, news_url: str, news_id: int):
        """Find users subscribed to a category and notify them via all available channels. Ensures no duplicates."""
        from src.database.models import TrackNotification, User, Subscription
        from datetime import datetime
        
        subscribers = db.query(User).join(Subscription).filter(
            (Subscription.category == category) | (Subscription.category == "All")
        ).all()

        # Group tokens for batch push
        valid_push_tokens = {}
        sent = set()
        for user in subscribers:
            if not (user.notification_preferences or {}).get("globalEnabled", True):
                continue
            # CHECK HISTORY: Absolütely zero duplicates
            already_notified = db.query(TrackNotification).filter(
                TrackNotification.user_id == user.id,
                TrackNotification.news_id == news_id
            ).first()
            
            if already_notified:
                logger.info(f"Skipping duplicate notification for User {user.id} - News {news_id}")
                continue

            # Check daily notification limit (5 per day max)
            today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
            sent_today = db.query(TrackNotification).filter(
                TrackNotification.user_id == user.id,
                TrackNotification.notified_at >= today_start
            ).count()
            if sent_today >= 5:
                logger.info(f"Notification limit reached for User {user.id} ({sent_today} sent today). Skipping.")
                continue

            if push_allowed(db, user, category, push_kind(category)):
                valid_push_tokens.update({token: user.id for token in active_push_tokens(db, user)})
            if user.email and await asyncio.to_thread(
                    NotificationManager.send_email, user.email, f"AI News: {category}",
                    f"{news_title}\nRead more: {news_url}"):
                sent.add(user.id)
            phone = notification_phone(db, user)
            if phone and await NotificationManager.send_sms(phone, f"AI News [{category}]: {news_title}. {news_url}"):
                sent.add(user.id)

        if valid_push_tokens:
            accepted = await asyncio.to_thread(
                NotificationManager.send_push_notification, tokens=list(valid_push_tokens),
                title=f"New in {category}", body=news_title,
                data={"news_id": str(news_id), "articleId": str(news_id)}
            )
            sent.update(valid_push_tokens[token] for token in accepted)
        db.add_all(TrackNotification(user_id=uid, news_id=news_id) for uid in sent)
        db.commit()

    @staticmethod
    def send_daily_brief(db: Session, brief_list: List[dict]):
        """Send the 60-second brief to all users."""
        if not brief_list:
            return

        users = push_users(db).all()
        groups = {}
        for user in users:
            headlines = tuple(item["title"] for item in brief_list
                              if push_allowed(db, user, item.get("category"), "digest"))[:5]
            if headlines:
                groups.setdefault(headlines, []).extend(active_push_tokens(db, user))
        for headlines, tokens in groups.items():
            NotificationManager.send_push_notification(
                tokens=tokens,
                title="⭐ Today's 60-Second Brief",
                body="\n".join(f"• {headline}" for headline in headlines),
                data={"type": "brief"},
            )
