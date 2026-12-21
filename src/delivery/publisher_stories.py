"""Only preserve stories received from a configured publisher feed."""
from datetime import datetime, timedelta
from hashlib import sha256
from urllib.parse import urlsplit
from sqlalchemy.exc import IntegrityError
from src.database.models import PublisherStory, SessionLocal


def remember_publisher_stories(items):
    batch = {}
    for item in items:
        url = item.get("url")
        title = item.get("title") or item.get("news_headline")
        if not title or not isinstance(url, str) or len(url) > 2048 or item.get("id"):
            continue
        try:
            parsed = urlsplit(url)
            if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username:
                continue
        except ValueError:
            continue
        snapshot = {name: item.get(name) for name in (
            "summary", "source_name", "category", "published_at", "image_url")}
        snapshot.update(id=url, url=url, title=title, bullets=item.get("intelligence_summary") or item.get("bullets") or [])
        batch[sha256(url.encode()).hexdigest()] = snapshot
    if not batch:
        return
    expiry = datetime.utcnow() + timedelta(days=31)
    with SessionLocal() as db:
        existing = {r.ref: r for r in db.query(PublisherStory).filter(PublisherStory.ref.in_(list(batch)))}
        for ref, snapshot in batch.items():
            if ref in existing:
                existing[ref].snapshot = snapshot
                existing[ref].expires_at = expiry
                continue
            try:
                with db.begin_nested():
                    db.add(PublisherStory(ref=ref, snapshot=snapshot, expires_at=expiry))
            except IntegrityError:
                # Another collector saved the same URL.
                if db.get(PublisherStory, ref) is None:
                    raise
        db.commit()


def lookup_publisher_story(db, url):
    row = db.get(PublisherStory, sha256(url.encode()).hexdigest())
    if row and row.expires_at > datetime.utcnow() and row.snapshot.get("url") == url:
        return dict(row.snapshot)
    return None
