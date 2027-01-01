import os
# Suppress TensorFlow oneDNN info logs
os.environ['TF_ENABLE_ONEDNN_OPTS'] = '0'
os.environ['TF_CPP_MIN_LOG_LEVEL'] = '2'

import sys
import asyncio
import logging

# ---------------------------------------------------------------
# PATH SETUP: Allow imports from THIS backend folder
# ---------------------------------------------------------------
BACKEND_DIR = os.path.dirname(os.path.abspath(__file__))
if BACKEND_DIR not in sys.path:
    sys.path.insert(0, BACKEND_DIR)

import uvicorn
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from src.delivery.reader_batch import PublicReadBatch
from fastapi.responses import FileResponse, HTMLResponse
from loguru import logger
# pyrefly: ignore [missing-import]
import sentry_sdk
# pyrefly: ignore [missing-import]
from sentry_sdk.integrations.fastapi import FastApiIntegration
from src.config.settings import SENTRY_DSN

def _sanitize_sentry_event(event, hint):
    request = event.get("request", {})
    event["request"] = {"method": request.get("method")} if request.get("method") else {}
    event.pop("user", None)
    event.pop("extra", None)
    event.pop("breadcrumbs", None)
    for entry in (event.get("exception") or {}).get("values", []):
        entry["value"] = entry.get("type", "Exception")
    return event


if SENTRY_DSN:
    sentry_sdk.init(
        dsn=SENTRY_DSN,
        integrations=[FastApiIntegration()],
        traces_sample_rate=1.0,
        send_default_pii=False,
        include_local_variables=False,
        before_send=_sanitize_sentry_event,
        before_send_transaction=_sanitize_sentry_event
    )
    logger.info("Sentry SDK initialized successfully.")
else:
    logger.info("Sentry DSN not configured. Sentry telemetry is bypassed, relying fully on Resend Exception Alerts.")

# Silence noisy external libraries
logging.getLogger("httpx").setLevel(logging.WARNING)

from src.delivery.web_dashboard import router as dashboard_router
from src.delivery.user_retention import (
    router as retention_router,
    router_legacy as retention_legacy_router,
    router_api as retention_api_router
)
from src.delivery.admin_portal import router as admin_router

from src.config.settings import DATA_DIR

# Configure logging
try:
    log_dir = DATA_DIR / "logs"
    log_dir.mkdir(exist_ok=True, parents=True)
    logger.add(log_dir / "app.log", rotation="500 MB", level="INFO")
except Exception as e:
    print(f"File logging disabled due to error: {e}")

from src.database.models import init_db

# GLOBAL STATE FOR MONITORING
LAST_CYCLE_RUN = "Never"
DB_TYPE = "Unknown"

# Suppress noisy polling logs (No longer needed for cricket, but kept structure for future noisy endpoints if needed)
class EndpointFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        # Template for future noisy endpoints
        return True

logging.getLogger("uvicorn.access").addFilter(EndpointFilter())

def _background_startup_tasks():
    try:
        from seed_newspapers import seed_newspapers
        seed_newspapers()
    except Exception as e:
        logger.error(f"Newspaper seeding failed: {e}")

    try:
        from src.utils.fix_data import fix_data
        fix_data()
    except Exception as e:
        logger.error(f"Data fix failed: {e}")

    try:
        from src.database.models import SessionLocal, VerifiedNews, SystemConfig
        db_cfg = SessionLocal()
        if db_cfg.query(SystemConfig).count() == 0:
            logger.info("Initializing SystemConfig defaults...")
            defaults = [
                SystemConfig(config_key="show_scholarships", config_value="true"),
                SystemConfig(config_key="show_exams", config_value="true"),
                SystemConfig(config_key="show_admissions", config_value="true"),
                SystemConfig(config_key="show_career", config_value="true"),
                SystemConfig(config_key="maintenance_mode", config_value="false"),
                SystemConfig(config_key="app_version", config_value="1.0.0"),
            ]
            db_cfg.add_all(defaults)
            db_cfg.commit()
        db_cfg.close()
    except Exception as e:
        logger.error(f"SystemConfig seeding failed: {e}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting AI News Intelligence Agent (Backend API)...")
    
    init_db()
    logger.info("Database initialized.")

    from src.config.firebase_config import initialize_firebase
    initialize_firebase()

    role = os.environ.get("UNIARC_ROLE", "combined")
    if role == "web":
        logger.info("Web-only worker ready, pid={}", os.getpid())
        yield
        return
    if role != "combined":
        raise RuntimeError("Use the scheduler command for the scheduler role")

    import threading
    threading.Thread(target=_background_startup_tasks, daemon=True).start()

    from src.scheduler.task_scheduler import start_scheduler
    scheduler = start_scheduler()
    logger.info("Scheduler started.")

    yield

    logger.info("Shutting down...")
    if scheduler:
        scheduler.shutdown()


app = FastAPI(title="AI News Intelligence Agent - Backend API", lifespan=lifespan)

import traceback
import json
import uuid
from fastapi.responses import JSONResponse
from src.services.resend_email import ResendEmailManager

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    error_type = type(exc).__name__
    route = getattr(request.scope.get("route"), "path", "<unmatched>")
    request_id = uuid.uuid4().hex
    context_details = f"{request.method} {route} (request {request_id})"
    traceback_str = "\n".join(f"{frame.name}:{frame.lineno}" for frame in traceback.extract_tb(exc.__traceback__))
    logger.error("Unhandled {} on {}", error_type, context_details)

    try:
        email_mgr = ResendEmailManager()
        await asyncio.to_thread(
            email_mgr.send_developer_error_alert,
            error_type=error_type,
            error_msg="See safe diagnostic frames and request ID.",
            traceback_str=traceback_str,
            context_details=context_details,
        )
    except Exception as email_err:
        logger.warning("Developer alert failed ({})", type(email_err).__name__)

    # 3. Return a premium production-safe JSON response to prevent API locks
    return JSONResponse(
        status_code=500,
        content={
            "status": "error",
            "message": "A critical server error occurred. The developer team has been instantly notified.",
            "error_type": error_type
        }
    )

@app.get("/api/v2/system/health")
def system_health():
    """Reader-safe deployment health with separate attempt and success timestamps."""
    from datetime import datetime
    from src.database.models import SessionLocal, VerifiedNews, SystemConfig, engine

    cycle_keys = ("last_news_cycle_run", "last_news_cycle_attempt", "last_news_cycle_status", "last_news_cycle_collection", "last_news_cycle_translation")
    settings = {}
    count = 0
    last_id, created = None, None
    database_status = "Connected"
    try:
        with SessionLocal() as db:
            count = db.query(VerifiedNews).count()
            row = db.query(VerifiedNews.id, VerifiedNews.created_at).order_by(VerifiedNews.id.desc()).first()
            if row:
                last_id, created = row
            settings = dict(db.query(SystemConfig.config_key, SystemConfig.config_value).filter(
                SystemConfig.config_key.in_(cycle_keys)
            ).all())
    except Exception:
        logger.exception("Database health check failed")
        database_status = "Unavailable"
    state = settings.get("last_news_cycle_status", "unknown")
    return {
        "status": "degraded" if database_status != "Connected" or state in (
            "failed", "no_articles", "no_digest", "translation_pending", "collection_partial", "unknown"
        ) else "online",
        "timestamp": datetime.utcnow().isoformat(),
        "database": {
            "status": database_status, "type": engine.dialect.name, "article_count": count,
            "last_article_id": last_id, "last_article_time": created.isoformat() if created else "Unknown",
        },
        "scheduler": {
            "last_run": settings.get("last_news_cycle_run", "Never"),
            "last_attempt": settings.get("last_news_cycle_attempt"),
            "status": state,
            "translation": settings.get("last_news_cycle_translation", "unknown"),
            "collection": json.loads(settings.get("last_news_cycle_collection") or "{}"),
            "interval": "15 Minutes",
        },
    }


# --- CORS FOR ANDROID .AAB & DECOUPLED FRONTEND ---
# Using allow_credentials=False is required by the CORS protocol when using allow_origins=["*"].
# This is perfectly fine because Firebase handles our Authentication tokens, not server cookies.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], 
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Include Routers (Now only serving API and necessary Admin logic)
app.include_router(retention_router)
app.include_router(retention_legacy_router)
app.include_router(retention_api_router)
from src.delivery.student_jobs import router as jobs_router
app.include_router(jobs_router)
app.include_router(dashboard_router)
app.include_router(admin_router)


_maintenance_reads = {}


_EDITION_PATHS = frozenset({
    "/api/v2/bootstrap", "/api/v2/cycle", "/api/v2/intel",
    "/api/v2/ai-briefs", "/api/v2/get-student-news",
})


def _read_flags(with_edition):
    from sqlalchemy import select, true
    from src.database.models import SessionLocal, SystemConfig, DailyDigest
    mode = select(SystemConfig.config_value).where(
        SystemConfig.config_key == "maintenance_mode"
    ).scalar_subquery()
    with SessionLocal() as db:
        if not with_edition:
            value = db.scalar(select(mode))
            return (value or "").lower() == "true", None
        # A single snapshot for the flag and the two latest published dates.
        recent = (select(DailyDigest.date).where(DailyDigest.is_published.is_(True))
                  .distinct().order_by(DailyDigest.date.desc()).limit(2).subquery())
        flags = select(mode.label("flag")).subquery()
        rows = db.execute(select(flags.c.flag, recent.c.date).select_from(
            flags.outerjoin(recent, true())
        ).order_by(recent.c.date.desc())).all()
        return (rows[0][0] or "").lower() == "true", tuple(
            row[1].isoformat() for row in rows if row[1] is not None)


async def _request_flags(with_edition):
    # Only group requests received before the database read starts.
    loop = asyncio.get_running_loop()
    key = (loop, with_edition)
    if key not in _maintenance_reads:
        async def read():
            try:
                await asyncio.sleep(0.012 if with_edition else 0.005)
            finally:
                _maintenance_reads.pop(key, None)
            return await asyncio.to_thread(_read_flags, with_edition)
        _maintenance_reads[key] = loop.create_task(read())
    return await asyncio.shield(_maintenance_reads[key])


class MaintenanceMiddleware:
    """Check flags without creating an extra streaming task for every request."""
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and not scope["path"].startswith(
                ("/api/admin", "/admin", "/static", "/health", "/favicon.ico")):
            try:
                maintenance, dates = await _request_flags(scope["path"] in _EDITION_PATHS)
            except Exception as exc:
                logger.error("Maintenance check failed: {}", exc)
            else:
                if maintenance:
                    response = HTMLResponse(
                        '<!DOCTYPE html><html><head><title>Maintenance</title></head>'
                        '<body style="background:#020617;color:white;font-family:sans-serif;text-align:center;padding:4rem;">'
                        "<h1>Neural Maintenance</h1><p>We'll be back online within minutes.</p></body></html>",
                        status_code=503)
                    return await response(scope, receive, send)
                if dates is not None:
                    scope.setdefault("state", {})["published_dates"] = dates
        await self.app(scope, receive, send)


app.add_middleware(MaintenanceMiddleware)
app.add_middleware(PublicReadBatch)

# Re-enable backend static file serving specifically for user-uploaded images and generated graphics
from fastapi.staticfiles import StaticFiles

# --- PERSISTENT AUDIO SERVING ---
# We serve audio from the persistent DATA_DIR/audio folder (Railway Persistence)
from src.config.settings import DATA_DIR
audio_dir = DATA_DIR / "audio"
audio_dir.mkdir(parents=True, exist_ok=True)
app.mount("/static/audio", StaticFiles(directory=str(audio_dir)), name="static_audio")
profile_dir = DATA_DIR / "profiles"
profile_dir.mkdir(parents=True, exist_ok=True)
app.mount("/static/profiles", StaticFiles(directory=str(profile_dir)), name="static_profiles")

static_path = os.path.join(BACKEND_DIR, "static")
if os.path.exists(static_path):
    app.mount("/static", StaticFiles(directory=static_path), name="static")

# (Backend does not serve UI assets like favicon anymore)


@app.get("/health")
async def health_check():
    return {"status": "healthy", "mode": "separated-backend"}


def main():
    if len(sys.argv) > 1:
        command = sys.argv[1]
        if command == "scheduler":
            from src.scheduler.service import run_service
            run_service(_background_startup_tasks)
        elif command == "run-once":
            logger.info("Running manual news cycle...")
            from src.scheduler.task_scheduler import run_news_cycle
            asyncio.run(run_news_cycle())
        elif command == "init-db":
            from src.utils.init_db import init_db
            init_db()
        else:
            logger.error(f"Unknown command: {command}")
    else:
        port = int(os.environ.get("PORT", 8000))
        logger.info(f"Launching backend server on port {port}...")
        uvicorn.run("main:app", host="0.0.0.0", port=port, reload=False)


if __name__ == "__main__":
    main()
