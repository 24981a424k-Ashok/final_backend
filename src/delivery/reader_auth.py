import asyncio
from typing import Annotated

from fastapi import Depends, HTTPException, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from src.config.firebase_config import verify_token

security = HTTPBearer(auto_error=False)


def is_unverified_password_session(claims: dict) -> bool:
    return (
        (claims.get("firebase") or {}).get("sign_in_provider") == "password"
        and claims.get("email_verified") is not True
    )


async def require_reader_uid(
    response: Response,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(security)],
) -> str:
    if credentials is not None:
        claims = await asyncio.to_thread(verify_token, credentials.credentials)
        uid = claims.get("uid") if claims else None
        if isinstance(uid, str) and uid:
            if is_unverified_password_session(claims):
                raise HTTPException(status_code=403, detail="Verify your email before signing in.")
            response.headers["Cache-Control"] = "private, no-store"
            return uid
    raise HTTPException(
        status_code=401,
        detail="Sign in with a valid Firebase session",
        headers={"WWW-Authenticate": "Bearer"},
    )


ReaderUID = Annotated[str, Depends(require_reader_uid)]


def check_reader_uid(uid: str, claimed_uid: str | None) -> None:
    """Legacy clients may still include a UID, which must match the token."""
    if claimed_uid is not None and claimed_uid != uid:
        raise HTTPException(status_code=403, detail="Account ownership required")
