"""Standalone service for the single APScheduler instance in split mode."""
import os
import signal
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Timer

from loguru import logger
from sqlalchemy import text

from src.database.models import engine, init_db
from src.scheduler.clock_guard import ScheduleClock

# Separate from the per-edition transaction lock in task_scheduler.
_SERVICE_LOCK = 178640422
_HEARTBEAT = Path("/tmp/uniarc-scheduler-ready")


@contextmanager
def scheduler_lease():
    if engine.dialect.name != "postgresql":
        raise RuntimeError("The standalone scheduler requires a direct PostgreSQL connection")
    # Detach the dedicated session so closing it always releases the session
    # lock instead of returning a locked connection to SQLAlchemy's pool.
    with engine.connect() as connection:
        connection.detach()
        acquired = connection.scalar(text("SELECT pg_try_advisory_lock(:key)"), {"key": _SERVICE_LOCK})
        connection.commit()
        if not acquired:
            raise RuntimeError("Another UNIARC scheduler already owns this database")
        yield connection


def run_service(startup_tasks):
    from src.config.firebase_config import initialize_firebase
    from src.scheduler.task_scheduler import start_scheduler

    # Lower priority only for the separate scheduler, never for web workers.
    if hasattr(os, "nice"):
        try:
            if os.nice(0) < 5:
                os.nice(5)
        except OSError as exc:
            logger.warning("Could not lower scheduler priority: {}", exc)
    stopping = Event()
    def request_stop(*_):
        if stopping.is_set():
            return
        stopping.set()
        # A blocking SDK or executor thread cannot be cancelled by asyncio.
        # Give transactions time to unwind before the service manager's kill.
        watchdog = Timer(45, os._exit, args=(1,))
        watchdog.daemon = True
        watchdog.start()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, request_stop)
    with scheduler_lease() as connection:
        init_db()
        initialize_firebase()
        startup_tasks()
        if stopping.is_set():
            return
        clock = ScheduleClock()
        scheduler = start_scheduler(stopping=stopping)
        logger.info("Standalone scheduler started, pid={}", os.getpid())
        try:
            while scheduler.running and not stopping.is_set():
                # Never silently continue after loss of the lock connection.
                connection.execute(text("SELECT 1"))
                connection.commit()
                _HEARTBEAT.touch()
                for _ in range(5):
                    if stopping.wait(2):
                        break
                    drift = clock.reconcile(scheduler)
                    if drift:
                        logger.warning("Clock changed by {:.2f}s, rechecking due jobs", drift)
            if not stopping.is_set():
                raise RuntimeError("Scheduler stopped unexpectedly")
        finally:
            _HEARTBEAT.unlink(missing_ok=True)
            if scheduler.running:
                scheduler.shutdown(wait=True)
