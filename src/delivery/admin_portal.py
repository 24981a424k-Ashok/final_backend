import logging
import asyncio
from datetime import datetime
from typing import List, Optional, Dict, Any
from fastapi import APIRouter, Request, Depends, HTTPException, Body, Query
from sqlalchemy.orm import Session, joinedload
from sqlalchemy import or_, and_
from sqlalchemy.exc import IntegrityError
from datetime import timedelta, timezone
from urllib.parse import urlsplit
from src.utils.student_candidates import STUDENT_SECTIONS
from src.database.models import SessionLocal, VerifiedNews, Advertisement, Newspaper, ProtocolHistory, SystemConfig
from pydantic import BaseModel

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/admin", tags=["Admin Portal"])
from src.utils.redis_cache import redis_cache
from src.database.session import get_db, SessionLocal
from src.delivery.admin_auth import create_admin_session, verify_admin, revoke_admin_session, security
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from fastapi import Request, BackgroundTasks
import os

# Setup templates with failsafe fallback
templates_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "web", "templates")
try:
    os.makedirs(templates_dir, exist_ok=True)
    fallback_file = os.path.join(templates_dir, "admin_dashboard_enhanced.html")
    if not os.path.exists(fallback_file):
        with open(fallback_file, "w", encoding="utf-8") as f:
            f.write("<!DOCTYPE html><html><body><h1>Admin Dashboard (Pure API Mode)</h1></body></html>")
except Exception as e:
    logger.error(f"Failsafe templates setup failed: {e}")
    # fallback to current directory to avoid crash
    templates_dir = os.path.dirname(os.path.abspath(__file__))
    try:
        fallback_file = os.path.join(templates_dir, "admin_dashboard_enhanced.html")
        if not os.path.exists(fallback_file):
            with open(fallback_file, "w", encoding="utf-8") as f:
                f.write("<!DOCTYPE html><html><body><h1>Admin Dashboard (Pure API Mode)</h1></body></html>")
    except Exception as ie:
        logger.error(f"Secondary fallback templates setup failed: {ie}")

templates = Jinja2Templates(directory=templates_dir)

class LoginRequest(BaseModel):
    email: str
    password: str


@router.post("/login")
async def admin_login(payload: LoginRequest, db: Session = Depends(get_db)):
    token = create_admin_session(payload.email, payload.password, db)
    log_protocol_action(db, "auth_success", "admin", None, "Admin login", admin_user=payload.email.strip().lower())
    return {"status": "success", "token": token, "role": "admin"}


@router.post("/logout")
def admin_logout(auth: str = Depends(verify_admin), credentials=Depends(security),
                 db: Session = Depends(get_db)):
    revoke_admin_session(credentials.credentials, db)
    return {"status": "success"}


@router.get("/article-reports")
def list_article_reports(limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0),
                         db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    from src.database.models import ArticleReport
    rows = db.query(ArticleReport).order_by(ArticleReport.id.desc()).offset(offset).limit(limit).all()
    return {"status": "success", "reports": [
        {"id": row.id, "article_id": row.article_ref, "url": row.url, "reason": row.reason,
         "created_at": row.created_at} for row in rows
    ]}


# --- UI Route ---
@router.get("/dashboard", response_class=HTMLResponse)
async def serve_admin_dashboard(request: Request):
    """Serve the enhanced admin dashboard UI."""
    return templates.TemplateResponse("admin_dashboard_enhanced.html", {"request": request})

# --- Analytics & Stats ---
def _cycle_health(db):
    values = dict(db.query(SystemConfig.config_key, SystemConfig.config_value).filter(
        SystemConfig.config_key.in_(("last_news_cycle_run", "last_news_cycle_attempt",
                                     "last_news_cycle_status"))).all())
    state = values.get("last_news_cycle_status") or "unknown"
    stamp = values.get("last_news_cycle_attempt" if state == "running" else "last_news_cycle_run")
    if state not in ("ready", "running"):
        return state
    try:
        date = datetime.fromisoformat(stamp)
        if date.tzinfo:
            date = date.astimezone(timezone.utc).replace(tzinfo=None)
        age = (datetime.utcnow() - date).total_seconds()
        return state if -60 <= age <= 1800 else "stale"
    except (TypeError, ValueError):
        return "unknown"


@router.get("/stats")
async def get_admin_stats(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    """Retrieve high-level system analytics for Play Store launch."""
    from src.database.models import User, VerifiedNews, RawNews, DailyDigest
    from datetime import datetime, timedelta
    
    today = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    
    return {
        "status": "success",
        "counts": {
            "users": db.query(User).count(),
            "verified_articles": db.query(VerifiedNews).count(),
            "published_articles": db.query(VerifiedNews).filter(
                VerifiedNews.archived_at.is_(None), VerifiedNews.is_fake.is_not(True)).count(),
            "raw_collected": db.query(RawNews).count(),
            "digests": db.query(DailyDigest).count()
        },
        "engagement": {
            "active_today": db.query(User).filter(User.last_active_date >= today).count(),
            "premium_users": db.query(User).filter(User.subscription_status != "free").count()
        },
        "system": {
            "cycle_status": _cycle_health(db),
            "db_engine": "PostgreSQL" if "postgresql" in str(db.bind.url) else "Neural Edge (SQLite)",
        }
    }


# --- Audit Helper ---
def log_protocol_action(db: Session, action: str, target: str, target_id: str = None, details: str = None,
                        *, admin_user: str):
    try:
        new_log = ProtocolHistory(
            action=action,
            target_type=target,
            target_id=target_id,
            admin_user=admin_user,
            details=details
        )
        db.add(new_log)
        db.commit()
    except Exception as e:
        logger.error(f"Audit Log Failed: {e}")

# --- Pydantic Schemas ---
class AdCreate(BaseModel):
    image_url: str
    caption: Optional[str] = None
    position: str = "mobile"
    target_node: str = "Global"
    target_url: Optional[str] = None
    target_platform: str = "both"

class ArticleCreate(BaseModel):
    title: str
    content: Optional[str] = None
    description: Optional[str] = None
    category: str
    sub_category: Optional[str] = None
    country: str = "Global"
    impact_score: int = 5
    image_url: Optional[str] = None
    image_url_manual: Optional[str] = None
    why_it_matters: Optional[str] = None
    who_is_affected: Optional[str] = None
    short_term_impact: Optional[str] = None
    long_term_impact: Optional[str] = None
    sentiment: Optional[str] = "Neutral"
    bias_rating: Optional[str] = "Neutral"
    credibility_score: Optional[float] = 10.0
    lang: Optional[str] = "english"
    summary_bullets: Optional[List[str]] = None
    impact_tags: Optional[List[str]] = None
    redirect_url: Optional[str] = None
    access_link: Optional[str] = None

class ArticleUpdate(BaseModel):
    title: Optional[str] = None
    content: Optional[str] = None
    description: Optional[str] = None
    category: Optional[str] = None
    sub_category: Optional[str] = None
    country: Optional[str] = None
    bias_rating: Optional[str] = None
    impact_score: Optional[int] = None
    credibility_score: Optional[float] = None
    lang: Optional[str] = None
    image_url_manual: Optional[str] = None
    image_url: Optional[str] = None
    why_it_matters: Optional[str] = None
    who_is_affected: Optional[str] = None
    access_link: Optional[str] = None
    short_term_impact: Optional[str] = None
    long_term_impact: Optional[str] = None
    sentiment: Optional[str] = None
    summary_bullets: Optional[List[str]] = None
    impact_tags: Optional[List[str]] = None
    redirect_url: Optional[str] = None

class AdUpdate(BaseModel):
    image_url: Optional[str] = None
    caption: Optional[str] = None
    position: Optional[str] = None
    target_node: Optional[str] = None
    target_url: Optional[str] = None
    target_platform: Optional[str] = None
    is_active: Optional[bool] = None

class NewspaperCreate(BaseModel):
    name: str
    url: str
    country: str = "Global"
    logo_text: Optional[str] = None
    logo_color: Optional[str] = None

class NewspaperUpdate(BaseModel):
    name: Optional[str] = None
    url: Optional[str] = None
    country: Optional[str] = None
    logo_text: Optional[str] = None
    logo_color: Optional[str] = None

# --- Article CRUD ---
def _article_url(value, required=False):
    value = (value or "").strip()
    if not value and not required:
        return ""
    try:
        parsed = urlsplit(value)
        valid = (parsed.scheme in ("http", "https") and parsed.hostname and
                 not parsed.username and not parsed.password and
                 not any(c.isspace() or ord(c) < 32 for c in value) and
                 chr(92) not in value and parsed.port != 0 and
                 not (parsed.hostname == "finalbackend-production-9218.up.railway.app"
                      and parsed.path.startswith("/article/placeholder-")))
    except ValueError:
        valid = False
    if not valid:
        raise HTTPException(422, "Enter a valid HTTP or HTTPS article link.")
    return value


def _article_row(article):
    row = article.to_dict()
    meta = article.analysis if isinstance(article.analysis, dict) else {}
    row.update(access_link=meta.get("access_link") or "", redirect_url=article.url,
               lang=article.lang, archived=article.archived_at is not None)
    return row


@router.get("/articles")
def get_admin_articles(category: Optional[str] = None, scope: str = Query("all", pattern="^(all|student)$"),
                       page: Optional[int] = Query(None, ge=1, le=1000000),
                       page_size: int = Query(50, ge=1, le=100), q: str = Query("", max_length=200),
                       db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    from src.database.models import RawNews
    query = db.query(VerifiedNews).filter(VerifiedNews.archived_at.is_(None))
    if scope == "student":
        cutoff = datetime.utcnow() - timedelta(hours=24)
        query = query.filter(VerifiedNews.category.in_(STUDENT_SECTIONS),
                             VerifiedNews.archived_at.is_(None), VerifiedNews.is_fake.is_not(True),
                             ~VerifiedNews.raw_news.has(and_(RawNews.source_id == "manual",
                                                             VerifiedNews.published_at < cutoff)))
    if category and category != "All":
        query = query.filter(VerifiedNews.category == category)
    if q.strip():
        term = q.strip().replace("!", "!!").replace("%", "!%").replace("_", "!_")
        query = query.filter(or_(VerifiedNews.title.ilike(f"%{term}%", escape="!"),
                                 VerifiedNews.content.ilike(f"%{term}%", escape="!")))
    size = page_size if page else 100
    rows = query.options(joinedload(VerifiedNews.raw_news)).order_by(
        VerifiedNews.created_at.desc(), VerifiedNews.id.desc()).offset(((page or 1)-1)*size).limit(size+1).all()
    items = [_article_row(article) for article in rows[:size]]
    if page is None:
        return items  # Existing clients use an array.
    return {"articles": items, "page": page, "has_more": len(rows) > size}


@router.post("/articles")
async def create_admin_article(article: ArticleCreate, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    from src.database.models import RawNews, VerifiedNews
    
    content_val = article.content or article.description or ""
    image_val = article.image_url_manual or article.image_url or ""
    redirect_val = _article_url(article.redirect_url or article.access_link, required=True)
    access_link = _article_url(article.access_link)
    if not article.title.strip():
        raise HTTPException(422, "Enter an article title.")
    
    # Process custom metadata inputs with fallbacks
    why_it_matters = article.why_it_matters or content_val
    who_is_affected = article.who_is_affected
    short_term_impact = article.short_term_impact
    long_term_impact = article.long_term_impact
    sentiment = article.sentiment or "Neutral"
    bias_rating = article.bias_rating or "Neutral"
    credibility_score = article.credibility_score or 10.0
    lang = article.lang or "english"
    summary_bullets = article.summary_bullets or ["Verified manual injection"]
    impact_tags = article.impact_tags or []
    
    # 1. Create a RawNews record first so image_url and url properties function correctly on VerifiedNews
    new_raw = RawNews(
        source_id="manual",
        source_name="Global Intel",
        author="Admin",
        title=article.title,
        description=content_val,
        url=redirect_val,
        url_to_image=image_val,
        published_at=datetime.utcnow(),
        is_verified=True,
        verification_score=1.0,
        processed=True,
        country=article.country
    )
    try:
        db.add(new_raw)
        db.flush()

        # Detect if category is a student category
        student_cats = ["Scholarships & Internships", "Exams & Results", "Admissions & Courses", "Career & Jobs", "Education & Policy", "All Updates"]
        is_student = (article.category in student_cats) or (article.sub_category and "student" in article.sub_category.lower())
        sub_cat_val = article.sub_category or ("Student" if is_student else None)

        # 2. Create the VerifiedNews record linking back to raw_news
        new_art = VerifiedNews(
            raw_news_id=new_raw.id,
            title=article.title,
            content=content_val,
            category=article.category,
            sub_category=sub_cat_val,
            country=article.country,
            impact_score=article.impact_score,
            summary_bullets=summary_bullets,
            bias_rating=bias_rating,
            credibility_score=credibility_score,
            sentiment=sentiment,
            impact_tags=impact_tags,
            why_it_matters=why_it_matters,
            who_is_affected=who_is_affected,
            short_term_impact=short_term_impact,
            long_term_impact=long_term_impact,
            lang=lang,
            published_at=datetime.utcnow(),
            created_at=datetime.utcnow(),
            analysis={
                "is_manual": True,
                "is_student": is_student,
                "access_link": access_link,
                "image_url": image_val
            }
        )
        db.add(new_art)
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        if db.query(RawNews.id).filter_by(url=redirect_val).first():
            raise HTTPException(409, "An article with this source URL already exists.") from exc
        raise
    except Exception:
        db.rollback()
        raise
    db.refresh(new_art)
    
    log_protocol_action(db, 'deploy', 'article', str(new_art.id), f"Manual Article: {article.title}", admin_user=auth)
    await redis_cache.clear_pattern("uniarc:bootstrap:*")
    await redis_cache.clear_pattern("uniarc:student:*")
    return {"status": "success", "id": new_art.id}

@router.delete("/articles/{article_id}")
async def delete_admin_article(article_id: int, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    art = db.get(VerifiedNews, article_id)
    if not art:
        raise HTTPException(404, "Article not found")
    # Withdraw public access without erasing reader history or breaking foreign keys.
    if art.archived_at is None:
        art.archived_at = datetime.utcnow()
        db.commit()
        log_protocol_action(db, "archive", "article", str(article_id), "Removed from feeds", admin_user=auth)
    await _invalidate_articles(article_id)
    return {"status": "archived"}


async def _invalidate_articles(article_id):
    for pattern in ("uniarc:bootstrap:*", "uniarc:student:*", f"uniarc:article:v4:{article_id}_*",
                    "quiz:v4:*"):
        await redis_cache.clear_pattern(pattern)


@router.put("/articles/{article_id}")
async def update_admin_article(article_id: int, payload: ArticleUpdate, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    from src.database.models import VerifiedNews, RawNews
    import json
    
    art = db.query(VerifiedNews).filter(VerifiedNews.id == article_id).first()
    if not art:
        raise HTTPException(status_code=404, detail="Article not found")
        
    if payload.title is not None and not payload.title.strip():
        raise HTTPException(422, "Enter an article title.")
    if payload.title is not None:
        art.title = payload.title
    if payload.description is not None and art.why_it_matters == art.content and payload.why_it_matters is None:
        art.why_it_matters = payload.description
    if payload.content is not None:
        art.content = payload.content
    elif payload.description is not None:
        art.content = payload.description
        
    if payload.category is not None:
        art.category = payload.category
    if payload.sub_category is not None:
        art.sub_category = payload.sub_category
    if payload.country is not None:
        art.country = payload.country
    if payload.bias_rating is not None:
        art.bias_rating = payload.bias_rating
    if payload.impact_score is not None:
        art.impact_score = payload.impact_score
    if payload.credibility_score is not None:
        art.credibility_score = payload.credibility_score
    if payload.lang is not None:
        art.lang = payload.lang
    if payload.why_it_matters is not None:
        art.why_it_matters = payload.why_it_matters
    if payload.who_is_affected is not None:
        art.who_is_affected = payload.who_is_affected
    if payload.short_term_impact is not None:
        art.short_term_impact = payload.short_term_impact
    if payload.long_term_impact is not None:
        art.long_term_impact = payload.long_term_impact
    if payload.sentiment is not None:
        art.sentiment = payload.sentiment
    if payload.summary_bullets is not None:
        art.summary_bullets = payload.summary_bullets
    if payload.impact_tags is not None:
        art.impact_tags = payload.impact_tags
        
    # Access/Image Link storage in analysis blob
    current_analysis = art.analysis or {}
    if isinstance(current_analysis, str):
        try:
            current_analysis = json.loads(current_analysis)
        except Exception:
            current_analysis = {}
            
    current_analysis = dict(current_analysis) if isinstance(current_analysis, dict) else {}
    if payload.access_link is not None:
        current_analysis["access_link"] = _article_url(payload.access_link)
    if payload.image_url_manual is not None:
        current_analysis["image_url"] = payload.image_url_manual
    elif payload.image_url is not None:
        current_analysis["image_url"] = payload.image_url
        
    if payload.category is not None and current_analysis.get("is_manual"):
        current_analysis["is_student"] = payload.category in STUDENT_SECTIONS
    art.analysis = current_analysis
    art.translation_cache = {}
    
    if payload.redirect_url is not None:
        payload.redirect_url = _article_url(payload.redirect_url, required=True)
    # Update RawNews relationship if it exists
    if art.raw_news:
        if payload.redirect_url is not None and art.raw_news.url != payload.redirect_url:
            existing_url = db.query(RawNews).filter(RawNews.url == payload.redirect_url).first()
            if existing_url and existing_url.id != art.raw_news.id:
                raise HTTPException(status_code=400, detail="Redirect URL already exists in another node.")
            art.raw_news.url = payload.redirect_url
            
        if payload.country is not None:
            art.raw_news.country = payload.country
        if payload.title is not None:
            art.raw_news.title = payload.title
        if payload.content is not None:
            art.raw_news.description = payload.content
        elif payload.description is not None:
            art.raw_news.description = payload.description
        if payload.image_url_manual is not None:
            art.raw_news.url_to_image = payload.image_url_manual
        elif payload.image_url is not None:
            art.raw_news.url_to_image = payload.image_url

    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(409, "Article update conflicts with another record.") from exc
    log_protocol_action(db, 'update', 'article', str(article_id), f"Updated: {art.title}", admin_user=auth)
    await _invalidate_articles(article_id)
    return {"status": "success", "id": article_id}

# --- Ad Management (CRUD) ---
@router.get("/ads")
async def get_admin_ads(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    return db.query(Advertisement).order_by(Advertisement.created_at.desc()).all()

@router.post("/ads")
async def create_admin_ad(ad: AdCreate, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    new_ad = Advertisement(
        image_url=ad.image_url,
        caption=ad.caption,
        position=ad.position,
        target_node=ad.target_node,
        target_url=ad.target_url,
        target_platform=ad.target_platform
    )
    db.add(new_ad)
    db.commit()
    db.refresh(new_ad)
    log_protocol_action(db, 'deploy', 'ad', str(new_ad.id), f"New Campaign Banner: {ad.caption}", admin_user=auth)
    await redis_cache.clear_pattern("uniarc:bootstrap:*")
    await redis_cache.clear_pattern("uniarc:student:*")
    return {"status": "success", "id": new_ad.id}

@router.delete("/ads/{ad_id}")
async def delete_admin_ad(ad_id: int, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    ad = db.query(Advertisement).filter(Advertisement.id == ad_id).first()
    if ad:
        db.delete(ad)
        db.commit()
        log_protocol_action(db, 'purge', 'ad', str(ad_id), "Purged campaign banner", admin_user=auth)
        await redis_cache.clear_pattern("uniarc:bootstrap:*")
        await redis_cache.clear_pattern("uniarc:student:*")
    return {"status": "purged"}

@router.put("/ads/{ad_id}")
async def update_admin_ad(ad_id: int, payload: AdUpdate, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    ad = db.query(Advertisement).filter(Advertisement.id == ad_id).first()
    if not ad:
        raise HTTPException(status_code=404, detail="Ad campaign banner not found")
    
    if payload.image_url is not None:
        ad.image_url = payload.image_url
    if payload.caption is not None:
        ad.caption = payload.caption
    if payload.position is not None:
        ad.position = payload.position
    if payload.target_node is not None:
        ad.target_node = payload.target_node
    if payload.target_url is not None:
        ad.target_url = payload.target_url
    if payload.target_platform is not None:
        ad.target_platform = payload.target_platform
    if payload.is_active is not None:
        ad.is_active = payload.is_active
        
    db.commit()
    log_protocol_action(db, 'update', 'ad', str(ad_id), f"Updated campaign banner: {ad.caption}", admin_user=auth)
    await redis_cache.clear_pattern("uniarc:bootstrap:*")
    await redis_cache.clear_pattern("uniarc:student:*")
    return {"status": "success", "id": ad_id}

# --- Source Management ---
@router.get("/newspapers")
async def get_admin_sources(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    return db.query(Newspaper).all()

@router.post("/newspapers")
async def create_admin_source(source: NewspaperCreate, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    existing = db.query(Newspaper).filter(Newspaper.url == source.url).first()
    if existing:
        raise HTTPException(status_code=400, detail="Newspaper source URL already exists.")
        
    new_source = Newspaper(
        name=source.name,
        url=source.url,
        country=source.country,
        logo_text=source.logo_text,
        logo_color=source.logo_color
    )
    db.add(new_source)
    db.commit()
    db.refresh(new_source)
    log_protocol_action(db, 'deploy', 'source', str(new_source.id), f"Registered source: {source.name}", admin_user=auth)
    return {"status": "success", "id": new_source.id}

@router.put("/newspapers/{source_id}")
async def update_admin_source(source_id: int, payload: NewspaperUpdate, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    source = db.query(Newspaper).filter(Newspaper.id == source_id).first()
    if not source:
        raise HTTPException(status_code=404, detail="Newspaper source not found")
        
    if payload.name is not None:
        source.name = payload.name
    if payload.url is not None:
        existing = db.query(Newspaper).filter(Newspaper.url == payload.url).first()
        if existing and existing.id != source_id:
            raise HTTPException(status_code=400, detail="Newspaper source URL already exists on another node.")
        source.url = payload.url
    if payload.country is not None:
        source.country = payload.country
    if payload.logo_text is not None:
        source.logo_text = payload.logo_text
    if payload.logo_color is not None:
        source.logo_color = payload.logo_color
        
    db.commit()
    log_protocol_action(db, 'update', 'source', str(source_id), f"Updated source: {source.name}", admin_user=auth)
    return {"status": "success", "id": source_id}

@router.delete("/newspapers/{source_id}")
async def delete_admin_source(source_id: int, db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    source = db.query(Newspaper).filter(Newspaper.id == source_id).first()
    if source:
        db.delete(source)
        db.commit()
        log_protocol_action(db, 'purge', 'source', str(source_id), f"Unregistered source: {source.name}", admin_user=auth)
    return {"status": "purged"}

# --- System Audit & History ---
@router.post("/refresh-digest")
async def force_intelligence_sync(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    try:
        from src.scheduler.task_scheduler import run_news_cycle
        import threading
        # Run in background to avoid timeout
        def run_sync():
            try:
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                loop.run_until_complete(run_news_cycle())
                loop.close()
            except Exception as e:
                logger.error(f"Background Sync Failed: {e}")

        threading.Thread(target=run_sync, daemon=True).start()
        log_protocol_action(db, 'sync_trigger', 'intelligence_nodes', None, "Manual Intelligence Refresh Initiated", admin_user=auth)
        return {"status": "sync_initiated", "message": "Neural nodes are fetching fresh intelligence."}
    except Exception as e:
        logger.error(f"Sync Trigger Failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/history")
async def get_admin_history(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    return db.query(ProtocolHistory).order_by(ProtocolHistory.timestamp.desc()).limit(100).all()

# --- Config Management ---
@router.get("/config")
async def get_admin_config(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    configs = db.query(SystemConfig).all()
    return {c.config_key: c.config_value for c in configs}

@router.post("/config")
async def update_admin_config(payload: Dict[str, str], db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    for key, value in payload.items():
        cfg = db.query(SystemConfig).filter(SystemConfig.config_key == key).first()
        if cfg:
            cfg.config_value = value
        else:
            db.add(SystemConfig(config_key=key, config_value=value))
    db.commit()
    log_protocol_action(db, 'config_update', 'system', None, f"Updated System Parameters: {list(payload.keys())}", admin_user=auth)
    return {"status": "updated"}

# --- Pipeline & Key Pool Control ---
@router.post("/trigger-ingest")
async def trigger_news_ingestion(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    try:
        from src.scheduler.task_scheduler import run_news_cycle
        import threading
        # Launch cycle asynchronously in the background
        threading.Thread(target=lambda: asyncio.run(run_news_cycle()), daemon=True).start()
        log_protocol_action(db, 'ingest_trigger', 'news_pipeline', None, "Manual News Ingestion Pipeline Started", admin_user=auth)
        return {"status": "success", "message": "News ingestion cycle running in background."}
    except Exception as e:
        logger.error(f"Ingestion trigger failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/clear-cache")
async def clear_translation_cache(db: Session = Depends(get_db), auth: str = Depends(verify_admin)):
    from src.delivery.web_dashboard import _BOOTSTRAP_SNAPSHOT_PREFIX, _AI_BRIEFS_CACHE
    from src.config.settings import DATA_DIR

    try:
        num_updated = db.query(VerifiedNews).update({VerifiedNews.translation_cache: {}})
        snapshots = db.query(SystemConfig).filter(SystemConfig.config_key.startswith(
            _BOOTSTRAP_SNAPSHOT_PREFIX, autoescape=True
        )).delete(synchronize_session=False)
        db.commit()
        for filename in ("external_translations.json", "external_translations_v2.json"):
            (DATA_DIR / filename).unlink(missing_ok=True)
        _AI_BRIEFS_CACHE.clear()
        cleared = await asyncio.gather(*(redis_cache.clear_pattern(pattern) for pattern in (
            "uniarc:article:*", "uniarc:bootstrap:*", "uniarc:student:page:*"
        )))
        log_protocol_action(db, "clear_cache", "translation_cache", None,
                            f"Cleared translations for {num_updated} articles and {snapshots} snapshots", admin_user=auth)
        return {"status": "success" if all(cleared) else "partial", "articles_cleared": num_updated,
                "snapshots_cleared": snapshots, "response_caches_cleared": all(cleared)}
    except Exception as exc:
        db.rollback()
        logger.exception("Cache clear failed")
        raise HTTPException(status_code=500, detail="Cache clear failed") from exc


@router.get("/keypool-status")
async def get_keypool_status(auth: str = Depends(verify_admin)):
    from src.utils.provider_health import provider_report
    return await provider_report()
