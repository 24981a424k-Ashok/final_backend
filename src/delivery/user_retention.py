import asyncio
from threading import BoundedSemaphore
import hashlib
import secrets
from fastapi import APIRouter, Depends, HTTPException, Body
from sqlalchemy import String, cast, func
from sqlalchemy.exc import IntegrityError
from typing import Literal
from urllib.parse import urlsplit
from sqlalchemy.orm import Session
from src.database.models import RawNews, SessionLocal, User, Folder, SavedArticle, ReadHistory, VerifiedNews, TopicTracking
from pydantic import BaseModel, Field
from typing import List, Optional
from datetime import datetime, timedelta
import logging
logger = logging.getLogger(__name__)

router = APIRouter(tags=["Retention"], prefix="/api/v2/retention")
router_legacy = APIRouter(tags=["Retention Legacy"], prefix="/api/retention")
router_api = APIRouter(tags=["User API"])
from src.delivery.admin_auth import verify_admin
from src.delivery.notification_destinations import notification_phone, save_notification_phone
from src.delivery.reader_auth import ReaderUID, check_reader_uid
from src.database.locking import transaction_lock
from src.database.models import ArticleReport, PushRegistration, resolve_article_image
from fastapi.responses import JSONResponse

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# These synchronous routes run in worker threads. Release the slot and
# connection together before FastAPI encodes or transmits the response.
_account_slots = BoundedSemaphore(12)


def _status_rows(uids):
    # A batch shares database round trips only. No account data is cached.
    with _account_slots, SessionLocal() as db:
        query = db.query(User.id, User.firebase_uid, User.current_streak,
                         User.verified_login_phone, User.notification_preferences)
        users = query.filter(User.firebase_uid.in_(uids)).all()
        missing = sorted(set(uids) - {u.firebase_uid for u in users})
        if missing:
            # Multiple workers may receive the same first-login request.
            if db.get_bind().dialect.name == "postgresql":
                from sqlalchemy.dialects.postgresql import insert
            else:
                from sqlalchemy.dialects.sqlite import insert
            db.execute(insert(User.__table__).values(
                [{"firebase_uid": uid} for uid in missing]
            ).on_conflict_do_nothing(index_elements=["firebase_uid"]))
            users.extend(query.filter(User.firebase_uid.in_(missing)).all())
            db.commit()

        histories = {u.id: {} for u in users}
        dates = db.query(ReadHistory.user_id, func.date(ReadHistory.read_at)).filter(
            ReadHistory.user_id.in_(list(histories)), ReadHistory.read_at.isnot(None)
        ).distinct()
        for user_id, day in dates:
            histories[user_id][str(day)] = True
        return {u.firebase_uid: {
            "status": "success",
            "current_streak": u.current_streak,
            "best_streak": u.current_streak,
            "phone": notification_phone(db, u),
            "history": histories[u.id],
        } for u in users}


_status_batches = {}


async def _load_status_batch(loop, uids):
    try:
        await asyncio.sleep(0.01)
    finally:
        if _status_batches.get(loop, (None,))[0] is uids:
            del _status_batches[loop]
    return await asyncio.to_thread(_status_rows, tuple(uids))


@router.get("/status")
async def get_user_status(reader_uid: ReaderUID, firebase_uid: str | None = None):
    check_reader_uid(reader_uid, firebase_uid)
    loop = asyncio.get_running_loop()
    batch = _status_batches.get(loop)
    if batch is None or len(batch[0]) >= 64:
        uids = set()
        batch = (uids, loop.create_task(_load_status_batch(loop, uids)))
        _status_batches[loop] = batch
    batch[0].add(reader_uid)
    statuses = await asyncio.shield(batch[1])
    return statuses[reader_uid]


@router.post("/ping_streak")
@router_legacy.post("/ping_streak")
async def ping_streak(reader_uid: ReaderUID, payload: dict | None = Body(default=None),
                      db: Session = Depends(get_db)):
    check_reader_uid(reader_uid, (payload or {}).get("firebase_uid"))
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if not user:
        user = User(firebase_uid=reader_uid)
        db.add(user)
        db.commit()
        db.refresh(user)

    today = datetime.utcnow().date()
    last_active = user.last_active_date.date() if user.last_active_date else None
    
    milestone_hit = None
    if not last_active:
        user.current_streak = 1
    elif last_active == today:
        pass # Already active
    elif last_active == today - timedelta(days=1):
        user.current_streak += 1
        # Simple Milestone Logic
        if user.current_streak in [7, 30, 100]:
            milestone_hit = user.current_streak
    else:
        user.current_streak = 1
        
    user.last_active_date = datetime.utcnow()
    db.commit()
    
    return {
        "status": "success", 
        "current_streak": user.current_streak,
        "milestone_hit": milestone_hit
    }

class SaveRequest(BaseModel):
    firebase_uid: str | None = None
    news_id: Optional[int] = None
    article_id: Optional[str] = None
    folder_id: Optional[int] = None

class FolderRequest(BaseModel):
    firebase_uid: str | None = None
    name: str

class HistoryRequest(BaseModel):
    firebase_uid: str | None = None
    news_id: Optional[int] = None
    article_id: Optional[str] = None

class DeleteSaveRequest(BaseModel):
    article_id: Optional[str] = None

_reader_batches = {}


async def _run_reader_batch(key, requests, handler):
    try:
        await asyncio.sleep(0.012)
    finally:
        if _reader_batches.get(key, (None,))[0] is requests:
            del _reader_batches[key]
    return await asyncio.to_thread(handler, tuple(requests))


async def _submit_reader_request(handler, item):
    # Partition reads and writes. Results are indexed by request, never cached.
    loop = asyncio.get_running_loop()
    key = (loop, handler)
    batch = _reader_batches.get(key)
    if batch is None or len(batch[0]) >= 32:
        requests = []
        batch = (requests, loop.create_task(_run_reader_batch(key, requests, handler)))
        _reader_batches[key] = batch
    index = len(batch[0])
    batch[0].append(item)
    results = await asyncio.shield(batch[1])
    return results[index]


def _lock_readers(db, uids):
    # Both saves and history lock readers in the same order across workers.
    if db.get_bind().dialect.name == "sqlite":
        db.connection().exec_driver_sql("BEGIN IMMEDIATE")
    query = db.query(User.firebase_uid, User.id, User.current_streak,
                     User.last_active_date).order_by(User.id).with_for_update()
    owners = {r.firebase_uid: r for r in query.filter(User.firebase_uid.in_(uids))}
    missing = sorted(set(uids) - owners.keys())
    if missing:
        if db.get_bind().dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        else:
            from sqlalchemy.dialects.sqlite import insert
        db.execute(insert(User.__table__).values(
            [{"firebase_uid": uid} for uid in missing]
        ).on_conflict_do_nothing(index_elements=["firebase_uid"]))
        owners.update((r.firebase_uid, r) for r in query.filter(User.firebase_uid.in_(missing)))
    return owners


def _available_stories(db, ids):
    return {row.id for row in db.query(VerifiedNews.id).filter(
        VerifiedNews.id.in_(ids)).with_for_update(read=True, key_share=True)}


def _write_saves(items):
    with _account_slots, SessionLocal() as db, db.begin():
        readers = _lock_readers(db, {uid for uid, _, _ in items})
        owners = {uid: row.id for uid, row in readers.items()}
        ids = {story for _, story, _ in items}
        stories = _available_stories(db, ids)
        folders = {folder for _, _, folder in items if folder is not None}
        allowed = dict(db.query(Folder.id, Folder.user_id).filter(
            Folder.id.in_(folders)).with_for_update(read=True).all()) if folders else {}
        existing = set(db.query(SavedArticle.user_id, SavedArticle.news_id).filter(
            SavedArticle.user_id.in_(list(owners.values())), SavedArticle.news_id.in_(ids)))
        writes, outcomes = [], []
        for uid, story, folder in items:
            owner = owners[uid]
            if folder is not None and allowed.get(folder) != owner:
                outcomes.append("Folder not found")
            elif story not in stories:
                outcomes.append("This article is no longer available for syncing.")
            elif (owner, story) in existing:
                outcomes.append("already_saved")
            else:
                existing.add((owner, story))
                writes.append(dict(user_id=owner, news_id=story, folder_id=folder))
                outcomes.append("success")
        if writes:
            db.execute(SavedArticle.__table__.insert(), writes)
        return outcomes


@router.post("/save")
@router_legacy.post("/save")
async def save_article(payload: SaveRequest, reader_uid: ReaderUID):
    check_reader_uid(reader_uid, payload.firebase_uid)
    try:
        story = payload.news_id if payload.news_id is not None else int(payload.article_id or "")
    except ValueError:
        raise HTTPException(status_code=422, detail="A valid article ID is required.")
    if not 0 < story <= 2147483647:
        raise HTTPException(status_code=422, detail="A valid article ID is required.")
    if payload.folder_id is not None and not 0 < payload.folder_id <= 2147483647:
        raise HTTPException(status_code=404, detail="Folder not found")
    result = await _submit_reader_request(_write_saves, (reader_uid, story, payload.folder_id))
    if result == "already_saved":
        return {"status": result, "message": "Article already in saves"}
    if result != "success":
        raise HTTPException(status_code=404, detail=result)
    return {"status": "success", "message": "Article saved"}


def _write_history(items):
    with _account_slots, SessionLocal() as db, db.begin():
        readers = _lock_readers(db, {uid for uid, _ in items})
        stories = _available_stories(db, {story for _, story in items})
        now = datetime.utcnow()
        midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        recorded = set(db.query(ReadHistory.user_id, ReadHistory.news_id).filter(
            ReadHistory.user_id.in_([r.id for r in readers.values()]),
            ReadHistory.news_id.in_(stories),
            ReadHistory.read_at >= midnight,
            ReadHistory.read_at < midnight + timedelta(days=1)))
        writes, updates = [], {}
        for uid, story in items:
            reader = readers[uid]
            pair = (reader.id, story)
            if story not in stories or pair in recorded:
                continue
            recorded.add(pair)
            writes.append(dict(user_id=reader.id, news_id=story, read_at=now))
            if reader.id in updates:
                continue
            last = reader.last_active_date.date() if reader.last_active_date else None
            streak = reader.current_streak or 0
            if last != now.date():
                streak = streak + 1 if last == now.date() - timedelta(days=1) else 1
            updates[reader.id] = dict(id=reader.id, current_streak=streak, last_active_date=now)
        if writes:
            db.execute(ReadHistory.__table__.insert(), writes)
            db.bulk_update_mappings(User, list(updates.values()))
        return [updates.get(readers[uid].id, {}).get("current_streak", readers[uid].current_streak or 0)
                if story in stories else None for uid, story in items]


@router.post("/history")
@router_legacy.post("/history")
async def track_history(payload: HistoryRequest, reader_uid: ReaderUID):
    check_reader_uid(reader_uid, payload.firebase_uid)
    try:
        story = payload.news_id if payload.news_id is not None else int(payload.article_id or "")
    except ValueError:
        raise HTTPException(status_code=422, detail="A valid article ID is required.")
    if not 0 < story <= 2147483647:
        raise HTTPException(status_code=422, detail="A valid article ID is required.")
    streak = await _submit_reader_request(_write_history, (reader_uid, story))
    if streak is None:
        raise HTTPException(status_code=404, detail="This article is no longer available for syncing.")
    return {"status": "success", "message": "History tracked", "streak": streak}


@router.get("/saved/{firebase_uid}")
async def get_saved_articles(firebase_uid: str, reader_uid: ReaderUID):
    check_reader_uid(reader_uid, firebase_uid)
    return await _submit_reader_request(_read_saves, reader_uid)


@router.get("/saved-articles")
@router_legacy.get("/saved-articles")
async def get_saved_articles_alias(reader_uid: ReaderUID, uid: str | None = None):
    check_reader_uid(reader_uid, uid)
    return await _submit_reader_request(_read_saves, reader_uid)


def _read_saves(uids):
    articles = {uid: [] for uid in uids}
    with _account_slots, SessionLocal() as db:
        rows = db.query(
            User.firebase_uid, SavedArticle.saved_at, VerifiedNews.id, VerifiedNews.title,
            VerifiedNews.category, VerifiedNews.summary_bullets, VerifiedNews.why_it_matters,
            VerifiedNews.analysis, RawNews.id.label("source_id"), RawNews.source_name,
            RawNews.url, RawNews.url_to_image, RawNews.description,
            func.substr(RawNews.content, 1, 24000).label("excerpt")
        ).select_from(User).join(SavedArticle, SavedArticle.user_id == User.id).join(
            VerifiedNews, VerifiedNews.id == SavedArticle.news_id
        ).outerjoin(RawNews, RawNews.id == VerifiedNews.raw_news_id).filter(
            User.firebase_uid.in_(list(articles))
        ).order_by(SavedArticle.saved_at.desc(), SavedArticle.id.desc()).all()

    images = {}
    for row in rows:
        if row.id not in images:
            images[row.id] = resolve_article_image(
                row.url_to_image, row.analysis, row.url, row.description, row.excerpt)
        articles[row.firebase_uid].append({
            "id": row.id, "title": row.title,
            "source": row.source_name if row.source_id is not None else "Unknown",
            "category": row.category, "image_url": images[row.id],
            "bullets": row.summary_bullets or [], "summary": row.why_it_matters,
            "saved_at": row.saved_at.isoformat() if row.saved_at else None,
            "url": row.url if row.source_id is not None else "#",
        })
    return [JSONResponse({"status": "success", "articles": articles[uid]},
                         headers={"Cache-Control": "private, no-store"}) for uid in uids]


@router.get("/history/{firebase_uid}")
async def get_history(firebase_uid: str, reader_uid: ReaderUID):
    check_reader_uid(reader_uid, firebase_uid)
    return await _submit_reader_request(_read_history, reader_uid)


def _read_history(uids):
    # Deduplicate the database lookup, never share an account's response.
    articles = {uid: [] for uid in uids}
    with _account_slots, SessionLocal() as db:
        rows = db.query(
            User.firebase_uid, ReadHistory.read_at, VerifiedNews.id, VerifiedNews.title,
            RawNews.source_name, RawNews.url, RawNews.id.label("source_id")
        ).select_from(User).join(ReadHistory, ReadHistory.user_id == User.id).join(
            VerifiedNews, ReadHistory.news_id == VerifiedNews.id
        ).outerjoin(RawNews, VerifiedNews.raw_news_id == RawNews.id).filter(
            User.firebase_uid.in_(list(articles))
        ).order_by(ReadHistory.read_at.desc(), VerifiedNews.id.desc()).all()
    for h in rows:
        articles[h.firebase_uid].append({
            "id": h.id, "title": h.title,
            "source": h.source_name if h.source_id is not None else "Unknown",
            "read_at": h.read_at.isoformat(), "url": h.url if h.source_id is not None else "#",
        })
    return [JSONResponse(articles[uid], headers={"Cache-Control": "private, no-store"})
            for uid in uids]


@router_api.get("/api/user/read-history")
async def get_history_api(reader_uid: ReaderUID, uid: str | None = None):
    check_reader_uid(reader_uid, uid)
    return await _submit_reader_request(_read_history, reader_uid)


@router.delete("/history/{firebase_uid}")
async def clear_history(firebase_uid: str, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    check_reader_uid(reader_uid, firebase_uid)
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    db.query(ReadHistory).filter(ReadHistory.user_id == user.id).delete()
    db.commit()
    return {"status": "success", "message": "History cleared"}

@router.delete("/saved/{firebase_uid}")
@router_legacy.delete("/saved/{firebase_uid}")
async def clear_saved_articles(
    firebase_uid: str,
    reader_uid: ReaderUID,
    payload: Optional[DeleteSaveRequest] = Body(default=None),
    db: Session = Depends(get_db),
):
    check_reader_uid(reader_uid, firebase_uid)
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    if payload and payload.article_id:
        try:
            news_id_int = int(payload.article_id)
        except Exception:
            raise HTTPException(status_code=422, detail="Invalid article_id format")
        
        db.query(SavedArticle).filter(
            SavedArticle.user_id == user.id,
            SavedArticle.news_id == news_id_int
        ).delete()
    else:
        db.query(SavedArticle).filter(SavedArticle.user_id == user.id).delete()
        
    db.commit()
    return {"status": "success", "message": "Saved articles cleared"}

@router.post("/folders")
async def create_folder(payload: FolderRequest, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    check_reader_uid(reader_uid, payload.firebase_uid)
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    folder = Folder(user_id=user.id, name=payload.name)
    db.add(folder)
    db.commit()
    return {"status": "success", "folder_id": folder.id}

class PhoneUpdateRequest(BaseModel):
    firebase_uid: str | None = None
    phone: str

class TrackTopicRequest(BaseModel):
    article_id: str
    firebase_uid: str | None = None
    language: str = "english"

@router.post("/update_phone")
async def update_phone(payload: PhoneUpdateRequest, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    from src.delivery.web_dashboard import _normalized_phone
    check_reader_uid(reader_uid, payload.firebase_uid)
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")
    phone = _normalized_phone(payload.phone) if payload.phone else ""
    save_notification_phone(db, user, phone)
    db.commit()
    return {"status": "success", "message": "Notification phone number updated"}


def topic_terms(title, bullets):
    import re
    from collections import Counter
    ignored = set("from with into that this after more will about news their says over under have new latest they been than amid through today year first".split())
    import unicodedata
    details = bullets if isinstance(bullets, list) else [bullets or ""]
    text = " ".join([title or "", title or "", *map(str, details)])
    words = "".join(c if c.isalnum() or unicodedata.category(c).startswith("M") else " " for c in text).split()
    counts = Counter(word.casefold() for word in words if (len(word) >= 4 or word.isupper()) and word.casefold() not in ignored)
    return [word for word, _ in counts.most_common(12)]


@router.post("/track_topic")
@router_legacy.post("/track_topic")
async def track_topic(payload: TrackTopicRequest, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    """Permanent topic tracking for 30 days via email and SMS."""
    from src.delivery.notifications import NotificationManager
    
    # Ensure user exists
    check_reader_uid(reader_uid, payload.firebase_uid)
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if not user:
        user = User(firebase_uid=reader_uid)
        db.add(user)
        db.commit()
        db.refresh(user)

    # Sync email from Firebase Auth if not set locally
    if not user.email:
        try:
            from firebase_admin import auth as firebase_auth
            fb_user = firebase_auth.get_user(reader_uid)
            if fb_user and fb_user.email:
                user.email = fb_user.email
                db.commit()
                logger.info(f"[FirebaseSync] Synced email {user.email} for user {user.id}")
        except Exception as fe:
            logger.warning(f"[FirebaseSync] Could not fetch user from Firebase Auth: {fe}")
        
    # Check if communication channel exists (allow either phone, email, or push_token)
    phone = notification_phone(db, user)
    from src.delivery.notifications import active_push_tokens
    if not phone and not user.email and not active_push_tokens(db, user):
        raise HTTPException(
            status_code=400,
            detail="Email, phone number, or push notifications must be enabled for intelligence alerts."
        )
        
    from src.database.models import RawNews
    ref = payload.article_id
    if ref.isdecimal() and len(ref) < 19:
        article = db.get(VerifiedNews, int(ref))
    else:
        article = db.query(VerifiedNews).join(RawNews).filter(RawNews.url == ref).first()
    from src.delivery.publisher_stories import lookup_publisher_story
    if article and (article.is_fake or article.archived_at):
        raise HTTPException(404, "Article unavailable for tracking")
    snapshot = article.to_dict() if article else lookup_publisher_story(db, ref)
    if not snapshot:
        raise HTTPException(404, "Article unavailable for tracking")
    keywords = topic_terms(snapshot["title"], snapshot.get("summary_bullets") or snapshot.get("bullets"))
    if not keywords:
        raise HTTPException(status_code=422, detail="No specific topic found in this article")
    news_id = article.id if article else None
    transaction_lock(db, f"track:{user.id}:{news_id or hashlib.sha256(ref.encode()).hexdigest()}")
    matches = db.query(TopicTracking).filter_by(user_id=user.id, news_id=news_id)
    existing = matches.first() if article else next((row for row in matches if row.topic_keywords == keywords), None)
    if existing is None:
        existing = TopicTracking(user_id=user.id, news_id=news_id)
        db.add(existing)
    existing.topic_keywords = keywords
    existing.language = payload.language
    existing.expires_at = datetime.utcnow() + timedelta(days=30)
    db.commit()

    return {"status": "success", "message": "Topic tracked for 30 days"}


@router.post("/send_daily_digest_email")
async def manual_send_daily_digest_email(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    """
    Broadcasts the daily intelligence email digest containing the latest 3-5 verified articles
    to all registered users with email addresses.
    """
    from src.services.resend_email import ResendEmailManager
    
    # Fetch latest 3-5 verified articles
    articles = db.query(VerifiedNews).order_by(VerifiedNews.created_at.desc()).limit(5).all()
    if not articles:
        return {"status": "error", "message": "No news articles found in the database to compile a digest."}
        
    # Fetch all users with email
    users = db.query(User).filter(User.email != None).all()
    if not users:
        return {"status": "success", "message": "No users with registered email addresses found."}
        
    email_mgr = ResendEmailManager()
    success_count = 0
    fail_count = 0
    
    for u in users:
        # Build custom beautiful newsletter for each user
        html_content = email_mgr.build_daily_digest_html(articles, u.email)
        subject = "📡 Your Daily UniArc Intelligence Briefing"
        sent = email_mgr.send_email(u.email, subject, html_content)
        if sent:
            success_count += 1
        else:
            fail_count += 1
            
    return {
        "status": "success",
        "message": f"Daily digest broadcast complete.",
        "recipients_queried": len(users),
        "successful_sends": success_count,
        "failed_sends": fail_count,
        "articles_included": len(articles)
    }


class PushTokenRequest(BaseModel):
    firebase_uid: str | None = None
    push_token: str = Field(min_length=1, max_length=4096)


@router.post("/register_push_token")
@router_legacy.post("/register_push_token")
def register_push_token(payload: PushTokenRequest, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    check_reader_uid(reader_uid, payload.firebase_uid)
    token = payload.push_token.strip()
    if not token:
        raise HTTPException(status_code=422, detail="Push token is required")
    transaction_lock(db, "device:" + token)
    db.query(User).filter(User.push_token == token).update(
        {User.push_token: None}, synchronize_session=False,
    )
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if user is None:
        user = User(firebase_uid=reader_uid)
        db.add(user)
        db.flush()
    registration = db.get(PushRegistration, token)
    if registration is None:
        registration = PushRegistration(token=token)
        db.add(registration)
    revocation = secrets.token_urlsafe(32)
    registration.user_id = user.id
    registration.revocation_hash = hashlib.sha256(revocation.encode()).hexdigest()
    registration.expires_at = datetime.utcnow() + timedelta(days=30)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(status_code=409, detail="Device registration changed. Please retry.") from None
    return {"status": "success", "revocation": revocation}


@router.delete("/register_push_token")
def unregister_push_token(payload: PushTokenRequest, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    check_reader_uid(reader_uid, payload.firebase_uid)
    token = payload.push_token.strip()
    owner = db.query(User.id).filter_by(firebase_uid=reader_uid).scalar()
    if owner is not None:
        db.query(PushRegistration).filter_by(token=token, user_id=owner).delete(synchronize_session=False)
        db.query(User).filter_by(id=owner, push_token=token).update(
            {User.push_token: None}, synchronize_session=False,
        )
        db.commit()
    return {"status": "success"}


class RevokeDeviceRequest(BaseModel):
    revocation: str = Field(min_length=32, max_length=96)


@router.post("/revoke-push-registration")
def revoke_push_registration(payload: RevokeDeviceRequest, db: Session = Depends(get_db)):
    # The grant authorizes only revocation of this registration, even after sign-out.
    revocation_hash = hashlib.sha256(payload.revocation.encode()).hexdigest()
    db.query(PushRegistration).filter_by(revocation_hash=revocation_hash).delete(synchronize_session=False)
    db.commit()
    return {"status": "success"}


class NotificationPreferences(BaseModel):
    globalEnabled: bool = True
    smsEnabled: bool = False
    breakingEnabled: bool = True
    digestEnabled: bool = False
    deadlinesEnabled: bool = True
    policyEnabled: bool = True
    fiveTimesDaily: bool = True
    selectedCats: list[str] | None = Field(default=None, max_length=40)
    frequency: Literal["immediate", "daily", "weekly"] = "immediate"


@router.get("/notification-preferences")
def read_notification_preferences(reader_uid: ReaderUID, db: Session = Depends(get_db)):
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    return {
        "status": "success",
        "preferences": user.notification_preferences or {} if user else {},
        "has_verified_phone": bool(user and user.verified_login_phone),
    }


@router.put("/notification-preferences")
def update_notification_preferences(payload: NotificationPreferences, reader_uid: ReaderUID,
                                    db: Session = Depends(get_db)):
    user = db.query(User).filter_by(firebase_uid=reader_uid).first()
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")
    if any(len(category) > 100 for category in (payload.selectedCats or [])):
        raise HTTPException(status_code=422, detail="Invalid notification category")
    if payload.smsEnabled and not user.verified_login_phone:
        raise HTTPException(status_code=422, detail="Use a verified phone sign-in before enabling news texts.")
    user.notification_preferences = payload.model_dump()
    db.commit()
    return {"status": "success"}


class ArticleReportRequest(BaseModel):
    article_id: str = Field(min_length=1, max_length=1024)
    url: str | None = Field(default=None, max_length=2048)
    reason: Literal["AI update requested", "Personal Agent Report"]


@router.post("/article-reports", status_code=202)
def submit_article_report(payload: ArticleReportRequest, reader_uid: ReaderUID, db: Session = Depends(get_db)):
    ref = payload.article_id.strip()
    if ref.isascii() and ref.isdecimal() and len(ref) < 19:
        ref = str(int(ref))
        if db.get(VerifiedNews, int(ref)) is None:
            raise HTTPException(status_code=404, detail="Article not found")
    else:
        try:
            link = urlsplit(payload.url if payload.url and payload.url != "#" else ref)
            if link.scheme not in ("http", "https") or not link.hostname:
                raise ValueError
        except ValueError:
            raise HTTPException(status_code=422, detail="Article link is required") from None
    existing = db.query(ArticleReport).filter_by(reader_uid=reader_uid, article_ref=ref, reason=payload.reason).first()
    if not existing:
        db.add(ArticleReport(reader_uid=reader_uid, article_ref=ref, url=payload.url, reason=payload.reason))
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            if not db.query(ArticleReport).filter_by(reader_uid=reader_uid, article_ref=ref, reason=payload.reason).first():
                raise
    return {"status": "success"}
