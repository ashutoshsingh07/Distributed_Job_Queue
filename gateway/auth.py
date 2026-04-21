"""
JWT Authentication.

INTERVIEW NOTES:

  JWT (JSON Web Token) structure: header.payload.signature
    - header: algorithm (HS256)
    - payload: claims (sub=user_id, exp=expiry, iat=issued_at)
    - signature: HMAC-SHA256(header + payload, secret_key)

  Why JWT over sessions?
    - Stateless: no server-side session storage needed
    - Scales horizontally: any server can verify any token
    - Useful for microservices: token validated locally, no DB hit

  Why JWT over API keys?
    - API keys never expire → security risk if leaked
    - JWTs expire (exp claim) → limited blast radius if stolen
    - JWTs can carry user claims (role, permissions) in the token itself

  Security considerations in this implementation:
    - Short expiry (60 min default) → reduces window if token stolen
    - HS256 symmetric signing (simpler than RS256 for single-service)
    - In production: use RS256 (asymmetric) so multiple services can
      verify tokens without sharing the private key

  INTERVIEW: What's the token revocation problem with JWTs?
    Tokens can't be "invalidated" before they expire (unlike sessions).
    Solutions:
      1. Short expiry (implemented here)
      2. Token blacklist in Redis (revoked_tokens SET with TTL)
      3. Refresh tokens + short-lived access tokens
"""
from datetime import datetime, timedelta, timezone

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import JWTError, jwt
from pydantic import BaseModel

from .config import settings

security = HTTPBearer()


class TokenData(BaseModel):
    user_id: str
    role: str = "user"


def create_token(user_id: str, role: str = "user") -> str:
    """Create a signed JWT with expiry."""
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user_id,
        "role": role,
        "iat": now,
        "exp": now + timedelta(minutes=settings.jwt_expire_minutes),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)) -> TokenData:
    """
    FastAPI dependency: verify JWT and return token claims.

    Usage:
        @app.get("/protected")
        async def protected_route(user: TokenData = Depends(verify_token)):
            return {"user_id": user.user_id}
    """
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(
            credentials.credentials,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
        user_id: str = payload.get("sub")
        if user_id is None:
            raise credentials_exception
        return TokenData(user_id=user_id, role=payload.get("role", "user"))
    except JWTError:
        raise credentials_exception


def require_admin(token_data: TokenData = Depends(verify_token)) -> TokenData:
    """Additional dependency: require admin role."""
    if token_data.role != "admin":
        raise HTTPException(status_code=403, detail="Admin role required")
    return token_data
