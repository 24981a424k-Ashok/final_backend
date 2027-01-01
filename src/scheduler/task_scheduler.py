import os
import random
import json
import asyncio
import time
from threading import Lock
from datetime import datetime, timedelta
from typing import List, Dict, Any
from apscheduler.schedulers.background import BackgroundScheduler
from sqlalchemy import text
from sqlalchemy.orm import Session, defer
from loguru import logger

from src.config.settings import SCHEDULE_TIME
from src.database.models import SessionLocal, RawNews, SystemConfig, VerifiedNews, engine
from src.collectors.news_api import NewsCollector
from src.collectors.twitter_collector import TwitterCollector
from src.verification.verifier import VerificationEngine
from src.collectors.social_media_collector import SocialMediaCollector
from src.utils.translator import NewsTranslator
from src.analysis.llm_analyzer import LLMAnalyzer
from src.digest.generator import DigestGenerator
from src.delivery.notifications import NotificationManager, push_allowed, push_kind
from src.delivery.notification_destinations import notification_phone
from src.delivery.notifications import active_push_tokens, push_users
from src.delivery.sms_notifier import SmsNotifier
from src.config.firebase_config import initialize_firebase

_cycle_lock = Lock()
_CYCLE_ADVISORY_LOCK = 178640421


def _set_cycle_status(**details):
    with SessionLocal() as db:
        for key, value in details.items():
            entry = db.query(SystemConfig).filter_by(config_key=key).first()
            if entry is None:
                entry = SystemConfig(config_key=key)
                db.add(entry)
            entry.config_value = value
        db.commit()


async def run_news_cycle():
    """Use the same lock for scheduled, startup, and manual ingestion."""
    if not _cycle_lock.acquire(blocking=False):
        logger.info("News cycle already running, skipping overlap")
        return False
    connection = None
    locked = False
    try:
        if engine.dialect.name == "postgresql":
            connection = engine.connect()
            locked = connection.execute(text("SELECT pg_try_advisory_xact_lock(:key)"),
                                        {"key": _CYCLE_ADVISORY_LOCK}).scalar()
            if not locked:
                return False
        _set_cycle_status(last_news_cycle_attempt=datetime.utcnow().isoformat(),
                          last_news_cycle_status="running", last_news_cycle_translation="pending")
        return await _run_news_cycle()
    except Exception:
        logger.exception("News cycle failed before completion")
        return False
    finally:
        try:
            if connection is not None:
                # Closing rolls back the lock transaction, including through transaction pooling.
                connection.close()
        finally:
            _cycle_lock.release()


async def _run_news_cycle():
    logger.info("Starting news cycle")
    try:
        initialize_firebase()
        # 1. Collect
        logger.info("Step 1: Parallel Collection")
        
        async def fetch_api():
            try:
                collector = NewsCollector()
                count = await asyncio.to_thread(collector.fetch_recent_news)
                return count, getattr(collector, "last_fetch_status", "completed")
            except Exception as e:
                logger.error(f"NewsAPI Collector failed: {e}")
                return None

        async def fetch_rss():
            try:
                from src.collectors.rss_collector import RSSCollector
                collector = RSSCollector()
                count = await asyncio.to_thread(collector.fetch_recent_news)
                _set_cycle_status(last_rss_coverage=json.dumps(collector.coverage))
                return count, collector.last_fetch_status
            except Exception as e:
                logger.error(f"RSS Collector failed: {e}")
                return None

        async def fetch_twitter():
            try:
                collector = TwitterCollector()
                count = await asyncio.to_thread(collector.fetch_top_updates)
                return count, getattr(collector, "last_fetch_status", "completed")
            except Exception as e:
                logger.error(f"Twitter Collector failed: {e}")
                return None

        async def fetch_trending():
            try:
                collector = SocialMediaCollector()
                return await asyncio.to_thread(collector.fetch_trending_india)
            except Exception as e:
                logger.error(f"Social Media Collector failed: {e}")
                return None

        async def fetch_gnews():
            try:
                from src.collectors.gnews_collector import GNewsCollector
                collector = GNewsCollector()
                count = await asyncio.to_thread(collector.fetch_country_news)
                return count, collector.last_fetch_status
            except Exception as e:
                logger.error(f"GNews Collector failed: {e}")
                return None

        async def fetch_ai_tech():
            """Collect AI Briefs — AI news, research papers, company blogs (every 15 min)."""
            try:
                from src.collectors.ai_tech_collector import AiTechCollector
                collector = AiTechCollector()
                return await asyncio.to_thread(collector.fetch_and_save)
            except Exception as e:
                logger.error(f"AI Tech Collector failed: {e}")
                return None

        async def fetch_yahoo_finance():
            try:
                from src.collectors.yahoo_finance_collector import YahooFinanceCollector
                collector = YahooFinanceCollector()
                return await asyncio.to_thread(collector.fetch_recent_news)
            except Exception as e:
                logger.error(f"Yahoo Finance Collector failed: {e}")
                return None

        # Run all collectors in parallel
        from src.collectors.world_news import collect as collect_world
        results = await asyncio.gather(
            fetch_api(),
            fetch_rss(),
            fetch_twitter(),
            fetch_trending(),
            fetch_gnews(),
            fetch_ai_tech(),
            fetch_yahoo_finance(),
            asyncio.to_thread(collect_world)
        )
        
        names = ("news_api", "rss", "twitter", "trending", "gnews", "ai_tech", "yahoo_finance", "worldnews")
        collection = {name: result[1] if isinstance(result, tuple) else
                      ("failed" if result is None else "completed") for name, result in zip(names, results)}
        _set_cycle_status(last_news_cycle_collection=json.dumps(collection))
        counts = [result[0] if isinstance(result, tuple) else result for result in results]
        api_count, rss_count, twitter_result, trending_result, gnews_count, ai_tech_count, yahoo_count, world_count = counts
        
        # Safe count extraction
        t_count = twitter_result.get('new', 0) if isinstance(twitter_result, dict) else (twitter_result or 0)
        s_count = trending_result.get('new', 0) if isinstance(trending_result, dict) else (trending_result or 0)
        ai_t_count = ai_tech_count if isinstance(ai_tech_count, int) else 0
        y_count = yahoo_count if isinstance(yahoo_count, int) else 0
        
        total_count = (api_count or 0) + (rss_count or 0) + t_count + s_count + (gnews_count or 0) + ai_t_count + y_count + (world_count or 0)
        logger.info(f"✅ Collection complete. Total new articles: {total_count} (AI Briefs: {ai_t_count}, Yahoo: {y_count})")
        
        # 2. Verify
        logger.info("Step 2: Verification")
        with SessionLocal() as db:
            if total_count == 0 and not db.query(RawNews.id).filter(RawNews.processed.is_(False)).first():
                logger.warning("No new articles or backlog; retaining the published edition.")
                _set_cycle_status(last_news_cycle_status="no_articles")
                return False

            verifier = VerificationEngine()
            # Verification fetches its own rows. Do not retain all raw article
            # bodies through analysis, translation and notification delivery.
            pending_ids = [row.id for row in db.query(RawNews.id).filter(RawNews.processed.is_(False))]
            verified_count = verifier.verify_batch(db, pending_ids)
            del pending_ids, verifier
            logger.info(f"Verified {verified_count} articles.")
            if not verified_count:
                logger.warning("No newly verified articles; retaining the published edition.")
                _set_cycle_status(last_news_cycle_status="no_articles")
                return False

        # 4. Analyze (Deep Intelligence)
        logger.info("Step 4: AI Analysis")
        with SessionLocal() as db:
            analyzer = LLMAnalyzer()
            analyzer.cycle_deadline = asyncio.get_running_loop().time() + 180
            unanalyzed = db.query(VerifiedNews).options(defer(VerifiedNews.translation_cache)).filter(
                VerifiedNews.impact_score.is_(None)).all()
            
            if unanalyzed:
                sports_articles = []
                other_articles = []
                
                for n in unanalyzed:
                    is_likely_sports = False
                    if n.raw_news and n.raw_news.source_id:
                        sid = n.raw_news.source_id.lower()
                        if any(k in sid for k in ["sport", "espn", "football", "cricket"]):
                            is_likely_sports = True
                    
                    if not is_likely_sports and n.title:
                        title_lower = n.title.lower()
                        if any(k in title_lower for k in ["match", "tournament", "scored", "wicket", "stadium", "athlete", "cricket", "football", "olympic", "fifa", "premier league"]):
                            is_likely_sports = True
                    
                    article_data = {
                        "title": n.title, 
                        "content": n.content,
                        "source_name": n.raw_news.source_name if n.raw_news else "Source"
                    }
                    
                    if is_likely_sports:
                        sports_articles.append((n, article_data))
                    else:
                        other_articles.append((n, article_data))
                
                def apply_analysis_to_news(news, result):
                    news.analysis = result
                    headline = result.get("headline")
                    if isinstance(headline, str) and headline.strip() and not (news.title or "").isascii():
                        news.title = headline.strip()
                    news.summary_bullets = result.get("summary_bullets", [])
                    news.why_it_matters = str(result.get("why_it_matters", ""))
                    who = result.get("who_is_affected", "")
                    if isinstance(who, dict): news.who_is_affected = json.dumps(who)
                    else: news.who_is_affected = str(who)
                    news.short_term_impact = str(result.get("short_term_impact", ""))
                    news.long_term_impact = str(result.get("long_term_impact", ""))
                    news.sentiment = str(result.get("sentiment", "Neutral"))
                    news.impact_tags = result.get("impact_tags", [])
                    news.bias_rating = str(result.get("bias_rating", "Neutral"))
                    try:
                        news.impact_score = max(1, min(10, int(result.get("impact_score", 5))))
                    except (TypeError, ValueError):
                        news.impact_score = 1
                    
                    if result.get("category") == "Sports" or news.category == "Sports":
                        is_major_event = any(k in (news.title or "").lower() for k in ["olympic", "fifa", "world cup", "championship", "final"])
                        if not is_major_event and news.impact_score > 6: news.impact_score = 6
                    from src.config.countries import normalize_country
                    reported = result.get("country") or result.get("primary_geography")
                    code = normalize_country(reported)[3] if isinstance(reported, str) else None
                    news.country = code if code and code != "global" else news.raw_news.country if news.raw_news else None
                    news.category = result.get("category", "General")

                if sports_articles:
                    sports_results = await analyzer.analyze_batch([a[1] for a in sports_articles], is_sports=True)
                    for (news, _), result in zip(sports_articles, sports_results):
                        apply_analysis_to_news(news, result)
                        news.category = "Sports"
                    del sports_results
                
                if other_articles:
                    other_results = await analyzer.analyze_batch([a[1] for a in other_articles], is_sports=False)
                    for (news, _), result in zip(other_articles, other_results):
                        apply_analysis_to_news(news, result)
                    del other_results
                
                db.commit()
                logger.info(f"AI Intelligence applied to {len(unanalyzed)} articles.")
                del sports_articles, other_articles, unanalyzed
            
            # Cleanup un-verified processed raw news (exclude news that became verified)
            db.execute(text("""
                DELETE FROM raw_news 
                WHERE processed = true 
                  AND collected_at < :cutoff 
                  AND id NOT IN (SELECT raw_news_id FROM verified_news WHERE raw_news_id IS NOT NULL)
            """), {"cutoff": datetime.utcnow() - timedelta(days=2)})
            db.commit()

        # Publish once, after analysis. Earlier readers continue using the previous digest.
        from src.delivery.web_dashboard import cleanup_expired_manual_articles
        with SessionLocal() as db:
            await cleanup_expired_manual_articles(db)
            digest = await DigestGenerator().create_daily_digest(db)
        from src.config.countries import country_coverage
        _set_cycle_status(last_home_coverage=json.dumps(digest.get("coverage") or country_coverage([])))
        if not digest.get("top_stories"):
            _set_cycle_status(last_news_cycle_status="no_digest")
            return False

        # Publication succeeded. Translation availability is independent of
        # collection and must not suppress notifications or the next run.
        try:
            async with asyncio.timeout(315):
                translated = await pre_translate_top_stories()
        except Exception as exc:
            logger.warning("Translation pending ({})", type(exc).__name__)
            translated = False
        _set_cycle_status(last_news_cycle_translation="ready" if translated else "pending")

        # 6. Deliver
        logger.info("Step 6: Delivering Intelligence Notifications")
        with SessionLocal() as db:
            newly_analyzed = db.query(VerifiedNews).filter(
                VerifiedNews.impact_score >= 9, VerifiedNews.archived_at.is_(None), VerifiedNews.is_fake.is_not(True),
                VerifiedNews.created_at >= (datetime.utcnow() - timedelta(minutes=60))
            ).all()
            
            # Prefer topic-specific alerts, then push, then SMS for unsent stories.
            await check_topic_tracking(db)

            # Broadcast FCM push notifications for hot articles
            if newly_analyzed:
                from src.database.models import TrackNotification, User
                users = push_users(db).all()
                if users:
                    for item in newly_analyzed:
                        tokens_to_notify = {}
                        for user in users:
                            if not push_allowed(db, user, item.category, push_kind(item.category, item.sub_category)):
                                continue
                            # Avoid duplicate notification
                            already_notified = db.query(TrackNotification).filter(
                                TrackNotification.user_id == user.id,
                                TrackNotification.news_id == item.id
                            ).first()
                            if not already_notified:
                                # Check daily notification limit (5 per day max)
                                today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
                                sent_today = db.query(TrackNotification).filter(
                                    TrackNotification.user_id == user.id,
                                    TrackNotification.notified_at >= today_start
                                ).count()
                                if sent_today < 5:
                                    tokens_to_notify.update({token: user.id for token in active_push_tokens(db, user)})
                                else:
                                    logger.info(f"Notification limit reached for User {user.id} ({sent_today} sent today). Skipping.")
                        
                        if tokens_to_notify:
                            accepted = await asyncio.to_thread(
                                NotificationManager.send_push_notification,
                                tokens=list(tokens_to_notify),
                                title=f"🔥 Hot Article (Impact {item.impact_score}/10)",
                                body=item.title,
                                data={"news_id": str(item.id), "articleId": str(item.id), "type": "hot_article"}
                            )
                            successful = {tokens_to_notify[token] for token in accepted}
                            db.add_all(TrackNotification(user_id=uid, news_id=item.id) for uid in successful)
                            db.flush()
                    db.commit()

            for item in newly_analyzed:
                await SmsNotifier.broadcast_breaking_news(db, item)

        # Source diagnostics stay available in /system/health. Only reach
        # ready after new verification, a nonempty digest and successful delivery work.
        failed = [name for name, state in collection.items() if state in ("failed", "partial")]
        if failed:
            logger.warning("Published with source warnings: {}", ", ".join(failed))
        _set_cycle_status(last_news_cycle_run=datetime.utcnow().isoformat(),
                          last_news_cycle_status="ready")
        return True

    except Exception as e:
        logger.error(f"Error in news cycle: {e}")
        try:
            import traceback
            from src.services.resend_email import ResendEmailManager
            email_mgr = ResendEmailManager()
            email_mgr.send_developer_error_alert(
                error_type=type(e).__name__,
                error_msg=str(e),
                traceback_str=traceback.format_exc(),
                context_details="Background Task: run_news_cycle"
            )
        except Exception as alert_err:
            logger.error(f"Failed to dispatch background error email: {alert_err}")
        _set_cycle_status(last_news_cycle_status="failed")
        return False


async def check_topic_tracking(db: Session):
    """Check for new articles matching tracked topics and notify users via SMS and/or email."""
    try:
        from src.database.models import TopicTracking, VerifiedNews, User, TrackNotification
        from src.delivery.notifications import NotificationManager
        from src.services.resend_email import ResendEmailManager
        from datetime import datetime, timedelta
        
        # Look for news from the last hour that matches active tracks
        one_hour_ago = datetime.utcnow() - timedelta(hours=1)
        new_articles = db.query(VerifiedNews).options(defer(VerifiedNews.translation_cache)).filter(VerifiedNews.created_at > one_hour_ago, VerifiedNews.is_fake.is_(False),
                                                   VerifiedNews.archived_at.is_(None)).all()
        
        if not new_articles:
            return

        tracks = db.query(TopicTracking).filter(
            TopicTracking.expires_at > datetime.utcnow()
        ).all()
        
        email_mgr = ResendEmailManager()
        
        for track in tracks:
            user = track.user
            if not user or not (user.notification_preferences or {}).get("globalEnabled", True):
                continue
            phone = notification_phone(db, user)
            if not phone and not user.email and not active_push_tokens(db, user):
                continue
            
            for article in new_articles:
                if article.id == track.news_id or article.created_at <= track.created_at:
                    continue
                from src.delivery.user_retention import topic_terms
                terms = set(topic_terms(article.title, article.summary_bullets))
                tracked = {str(word).casefold() for word in track.topic_keywords or []}
                match = bool(tracked) and len(terms & tracked) >= min(2, len(tracked))
                if match:
                    # CHECK FOR DUPLICATE
                    already_notified = db.query(TrackNotification).filter(
                        TrackNotification.user_id == user.id,
                        TrackNotification.news_id == article.id
                    ).first()
                    
                    if not already_notified:
                        # Check daily notification limit (5 per day max)
                        today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
                        sent_today = db.query(TrackNotification).filter(
                            TrackNotification.user_id == user.id,
                            TrackNotification.notified_at >= today_start
                        ).count()
                        if sent_today >= 5:
                            logger.info(f"Notification limit reached for User {user.id} ({sent_today} sent today). Skipping.")
                            continue

                        logger.info(f"Topic Match Found! Notifying user {user.id} for '{article.title}'")
                        
                        delivered = False
                        # Send SMS if phone exists
                        if phone:
                            try:
                                delivered = await NotificationManager.send_sms(
                                    phone,
                                    f"Tracked Intelligence: '{article.title}' matches your search. Read more: {article.url}"
                                )
                            except Exception as se:
                                logger.warning(f"Failed to send tracking SMS: {se}")
                                
                        # Send Email if email exists
                        if user.email:
                            try:
                                subject = f"📡 Intelligence Alert: {article.title}"
                                html_body = email_mgr.build_topic_tracking_html(article, user.email)
                                delivered = await asyncio.to_thread(email_mgr.send_email, user.email, subject, html_body) or delivered
                            except Exception as ee:
                                logger.warning(f"Failed to send tracking Email: {ee}")
                                
                        # Send Push Notification if push_token exists
                        if push_allowed(db, user, article.category, push_kind(article.category, article.sub_category)):
                            try:
                                accepted = await asyncio.to_thread(
                                    NotificationManager.send_push_notification,
                                    tokens=active_push_tokens(db, user),
                                    title=f"📡 Tracked Topic: {track.topic_keywords[0] if track.topic_keywords else 'Intelligence Alert'}",
                                    body=article.title,
                                    data={"news_id": str(article.id), "articleId": str(article.id), "type": "tracked_alert"}
                                )
                                delivered = bool(accepted) or delivered
                            except Exception as pe:
                                logger.warning(f"Failed to send tracking push notification: {pe}")
                                
                        if not delivered:
                            continue
                        # RECORD NOTIFICATION
                        db.add(TrackNotification(user_id=user.id, news_id=article.id))
                        db.commit()
                    
    except Exception as e:
        logger.error(f"Error in topic tracking check: {e}")



async def pre_translate_top_stories():
    from src.delivery.web_dashboard import warm_localized_dashboards

    # The configured languages are warmed first, followed by other supported feeds.
    languages = os.getenv("PRETRANSLATE_LANGUAGES", "hi,te,ta,kn,ml").split(",")
    from src.utils.translator import LANGUAGE_CODES, normalize_language
    selected = [lang for lang in map(normalize_language, languages)
                if lang != "english" and lang in LANGUAGE_CODES.values()]
    translator = NewsTranslator()
    try:
        with SessionLocal() as db:
            return await warm_localized_dashboards(db, translator, selected)
    finally:
        await translator.close()


async def run_twitter_only_cycle():
    """Lightweight cycle just for Twitter and Dashboard updates."""
    logger.info("Starting Lightweight Twitter Cycle...")
    initialize_firebase()
    db = SessionLocal()
    try:
        # 1. Collect Twitter
        twitter_collector = TwitterCollector()
        twitter_result = twitter_collector.fetch_top_updates()
        twitter_count = twitter_result.get('new', 0) if isinstance(twitter_result, dict) else (twitter_result or 0)
        logger.info(f"Collected {twitter_count} tweets.")

        # 2. Force Digest Generation (This also promotes raw tweets to verified in our patched generator)
        generator = DigestGenerator()
        await generator.create_daily_digest(db)
        logger.info("Digest updated with fresh Twitter intelligence.")

    except Exception as e:
        logger.error(f"Error in twitter cycle: {e}")
    finally:
        db.close()
        logger.info("Twitter Cycle Completed.")

def start_scheduler(stopping=None):
    scheduler = BackgroundScheduler()
    
    # Run every 15 minutes (Balanced Update Cycle)
    from datetime import datetime, timedelta
    # Increase delay to 10 seconds to allow web server to fully stabilize and pass health checks on HF
    run_date = datetime.now() + timedelta(seconds=10)
    
    # helper to run async in background
    def _run_async_cycle():
        import asyncio
        from datetime import datetime, timedelta
        started = time.monotonic()
        run_time = datetime.now()
        next_run = run_time + timedelta(minutes=15)
        logger.info(f"--- 🚀 NEWS CYCLE START: {run_time.strftime('%H:%M:%S')} (Next: {next_run.strftime('%H:%M:%S')}) ---")
        
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            async def run_until_stopped():
                if stopping is None:
                    return await run_news_cycle()
                if stopping.is_set():
                    return False
                task = asyncio.create_task(run_news_cycle())
                while not task.done():
                    if stopping.is_set():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        _set_cycle_status(last_news_cycle_status="interrupted")
                        logger.info("Stopped active news cycle on shutdown")
                        return False
                    await asyncio.wait({task}, timeout=0.25)
                return task.result()

            completed = loop.run_until_complete(run_until_stopped())
        finally:
            loop.close()
            asyncio.set_event_loop(None)
            if os.getenv("UNIARC_ROLE") == "scheduler":
                # Only trim the isolated scheduler between editions. Never
                # pause web workers or require glibc for correctness.
                import gc
                gc.collect()
                try:
                    import ctypes
                    ctypes.CDLL(None).malloc_trim(0)
                except (ImportError, AttributeError, OSError):
                    pass
        
        duration = time.monotonic() - started
        
        logger.info("News cycle finished after {:.1f}s, complete={}", duration, completed)


    def _run_async_twitter():
        import asyncio
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(run_twitter_only_cycle())
        loop.close()

    def _run_data_retention():
        try:
            from src.utils.data_retention import prune_old_data
            logger.info("--- 🧹 DATA RETENTION START: Cleaning old articles (>10 days) ---")
            prune_old_data(days=10)
            logger.info("--- ✅ DATA RETENTION SUCCESSFUL ---")
        except Exception as e:
            logger.error(f"Data retention failed: {e}")

    def _run_daily_digest_email():
        import asyncio
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        async def run_email_digest():
            logger.info("--- 📧 DAILY NEWS DIGEST EMAIL JOB START ---")
            with SessionLocal() as db:
                from src.services.resend_email import ResendEmailManager
                from src.database.models import User
                
                # Fetch latest 3-5 verified articles
                articles = db.query(VerifiedNews).order_by(VerifiedNews.created_at.desc()).limit(5).all()
                if not articles:
                    logger.warning("No articles found to send daily digest email.")
                    return
                
                users = db.query(User).filter(User.email != None).all()
                if not users:
                    logger.warning("No users with emails registered.")
                    return
                
                email_mgr = ResendEmailManager()
                success_count = 0
                
                for u in users:
                    try:
                        html_content = email_mgr.build_daily_digest_html(articles, u.email)
                        subject = "📡 Your Daily UniArc Intelligence Briefing"
                        sent = email_mgr.send_email(u.email, subject, html_content)
                        if sent:
                            success_count += 1
                    except Exception as ex:
                        logger.error(f"Failed to send daily digest email to {u.email}: {ex}")
                logger.info(f"--- 📧 DAILY NEWS DIGEST EMAIL JOB SUCCESSFUL (Sent to {success_count}/{len(users)} users) ---")
                
        loop.run_until_complete(run_email_digest())
        loop.close()

    def _run_morning_brief_push():
        import asyncio
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        async def run_push():
            logger.info("--- 🚨 MORNING BRIEF PUSH NOTIFICATION JOB START ---")
            with SessionLocal() as db:
                from src.database.models import DailyDigest
                latest = db.query(DailyDigest).filter(DailyDigest.is_published == True).order_by(DailyDigest.date.desc()).first()
                if latest and latest.content_json:
                    brief_list = latest.content_json.get("brief", [])
                    if not brief_list:
                        brief_list = latest.content_json.get("top_stories", [])
                    
                    if brief_list:
                        from src.delivery.notifications import NotificationManager
                        formatted_brief = []
                        for b in brief_list:
                            title = b.get("title") or b.get("headline")
                            if title:
                                formatted_brief.append({"title": title, "category": b.get("category")})
                        
                        if formatted_brief:
                            await asyncio.to_thread(NotificationManager.send_daily_brief, db, formatted_brief)
                            logger.info(f"Morning brief push sent with {len(formatted_brief)} items.")
                        else:
                            logger.warning("No titles found in brief list for push.")
                    else:
                        logger.warning("Brief list and top stories are empty.")
                else:
                    logger.warning("No published DailyDigest found for morning push.")
                    
        loop.run_until_complete(run_push())
        loop.close()

    # FULL NEWS CYCLE (Every 15 minutes for updates)
    scheduler.add_job(
        _run_async_cycle, 
        'interval', 
        minutes=15, 
        next_run_time=run_date, 
        id='full_news_cycle',
        max_instances=1,
        misfire_grace_time=3600,
        coalesce=True
    )
    
    try:
        morning_hour, morning_minute = map(int, SCHEDULE_TIME.split(":"))
        if morning_hour not in range(24) or morning_minute not in range(60):
            raise ValueError
    except ValueError:
        logger.warning("Invalid SCHEDULE_TIME field. Using 06:00 Asia/Kolkata.")
        morning_hour, morning_minute = 6, 0

    # Daily morning push in Asia/Kolkata.
    scheduler.add_job(
        _run_morning_brief_push,
        'cron',
        hour=morning_hour,
        minute=morning_minute,
        timezone='Asia/Kolkata',
        id='daily_morning_brief_push',
        misfire_grace_time=3600,
        coalesce=True
    )
    
    # Daily Newspaper Update
    scheduler.add_job(
        _run_async_cycle, 
        'cron', 
        hour=6, 
        minute=30, 
        timezone='Asia/Kolkata',
        id='daily_newspaper_update',
        max_instances=1,
        misfire_grace_time=3600,
        coalesce=True
    )

    # Daily Intelligence Email Digest (Everyday at 8:00 AM Asia/Kolkata)
    scheduler.add_job(
        _run_daily_digest_email,
        'cron',
        hour=8,
        minute=0,
        timezone='Asia/Kolkata',
        id='daily_intelligence_email_digest',
        misfire_grace_time=3600,
        coalesce=True
    )

    # DATA RETENTION (Every 24 hours at 3 AM)
    scheduler.add_job(
        _run_data_retention,
        'cron',
        hour=3,
        minute=0,
        timezone='Asia/Kolkata',
        id='data_retention_job',
        misfire_grace_time=3600,
        coalesce=True
    )
    
    scheduler.start()
    return scheduler

