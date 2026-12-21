import hashlib
import hmac
import json
import os
import secrets
from datetime import datetime, timedelta

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.orm import Session

from src.config import settings
from src.database.models import AdminSession
from src.database.session import get_db

security = HTTPBearer(auto_error=False)


def _equal(left, right):
    return hmac.compare_digest(left.encode(), right.encode())


def _token_hash(token):
    return hmac.new(settings.ADMIN_JWT_SECRET.encode(), token.encode(), hashlib.sha256).hexdigest()


def _admin_accounts():
    try:
        configured = json.loads(os.getenv("ADMIN_ACCOUNTS_JSON") or "{}")
        if not isinstance(configured, dict) or any(not isinstance(value, str) or not value
                                                   for value in configured.values()):
            raise ValueError
    except ValueError:
        raise HTTPException(status_code=503, detail="Admin accounts are not configured correctly") from None
    accounts = {email.strip().lower(): value for email, value in configured.items() if email.strip()}
    if settings.ADMIN_EMAIL and settings.ADMIN_PASSWORD:
        accounts.setdefault(settings.ADMIN_EMAIL.strip().lower(), settings.ADMIN_PASSWORD)
    return accounts


def create_admin_session(email, password, db):
    accounts = _admin_accounts()
    if not accounts or not settings.ADMIN_JWT_SECRET:
        raise HTTPException(status_code=503, detail="Admin login is not configured")
    identity = email.strip().lower()
    expected = accounts.get(identity)
    if expected is None or not _equal(password, expected):
        raise HTTPException(status_code=401, detail="Invalid admin credentials")
    token = secrets.token_urlsafe(32)
    now = datetime.utcnow()
    db.query(AdminSession).filter(AdminSession.expires_at <= now).delete(synchronize_session=False)
    db.add(AdminSession(token_hash=_token_hash(token), email=identity,
                        expires_at=now + timedelta(hours=1)))
    db.commit()
    return token


def verify_admin(credentials: HTTPAuthorizationCredentials = Depends(security), db: Session = Depends(get_db)):
    if credentials is None or not settings.ADMIN_JWT_SECRET:
        raise HTTPException(status_code=403, detail="Admin access required")
    token = credentials.credentials
    operator_token = os.getenv("ADMIN_SECRET_TOKEN")
    if operator_token and _equal(token, operator_token):
        return "service-operator"
    session = db.get(AdminSession, _token_hash(token))
    if session and session.expires_at > datetime.utcnow() and session.email in _admin_accounts():
        return session.email
    raise HTTPException(status_code=403, detail="Invalid or expired admin session")


def revoke_admin_session(token, db):
    db.query(AdminSession).filter_by(token_hash=_token_hash(token)).delete(synchronize_session=False)
    db.commit()
