import hashlib
import hmac
import json
import os
import secrets
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, status
from pydantic import BaseModel, Field

from core.broker import RedisBroker
from core.models import utc_now

router = APIRouter(prefix="/auth", tags=["auth"])

SESSION_TTL_SEC = int(os.getenv("AUTH_SESSION_TTL_SEC", str(60 * 60 * 24)))


class SignupRequest(BaseModel):
    username: str = Field(min_length=3, max_length=40, pattern=r"^[a-zA-Z0-9_.-]+$")
    password: str = Field(min_length=8, max_length=128)
    role: str = Field(default="operator")


class LoginRequest(BaseModel):
    username: str
    password: str


class AuthResponse(BaseModel):
    token: str
    username: str
    role: str
    expires_in: int


def _user_key(username: str) -> str:
    return f"auth:user:{username.strip().lower()}"


def _session_key(token: str) -> str:
    return f"auth:session:{token}"


def _hash_password(password: str, salt_hex: str | None = None) -> tuple[str, str]:
    salt = bytes.fromhex(salt_hex) if salt_hex else os.urandom(16)
    digest = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=16384, r=8, p=1)
    return salt.hex(), digest.hex()


def _verify_password(password: str, salt_hex: str, expected_hex: str) -> bool:
    _, actual_hex = _hash_password(password, salt_hex=salt_hex)
    return hmac.compare_digest(actual_hex, expected_hex)


def _get_broker() -> RedisBroker:
    return RedisBroker()


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    parts = authorization.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    return parts[1].strip() or None


def get_current_user(
    authorization: str | None = Header(default=None),
    broker: RedisBroker = Depends(_get_broker),
) -> dict[str, Any] | None:
    token = _extract_bearer_token(authorization)
    if not token:
        return None
    session_raw = broker.client.get(_session_key(token))
    if not session_raw:
        return None
    username = session_raw.decode("utf-8") if isinstance(session_raw, bytes) else str(session_raw)
    user_raw = broker.client.get(_user_key(username))
    if not user_raw:
        return None
    user = json.loads(user_raw.decode("utf-8") if isinstance(user_raw, bytes) else user_raw)
    return {"username": user["username"], "role": user.get("role", "operator"), "token": token}


def require_auth(
    user: dict[str, Any] | None = Depends(get_current_user),
) -> dict[str, Any]:
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return user


@router.post("/signup", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
def signup(payload: SignupRequest, broker: RedisBroker = Depends(_get_broker)):
    normalized = payload.username.strip().lower()
    user_key = _user_key(normalized)
    if broker.client.exists(user_key):
        raise HTTPException(status_code=409, detail="Username already exists")

    salt_hex, digest_hex = _hash_password(payload.password)
    role = payload.role if payload.role in {"admin", "operator", "viewer"} else "operator"
    record = {
        "username": normalized,
        "role": role,
        "salt": salt_hex,
        "password_hash": digest_hex,
        "created_at": utc_now().isoformat(),
    }
    broker.client.set(user_key, json.dumps(record))

    token = secrets.token_urlsafe(32)
    broker.client.setex(_session_key(token), SESSION_TTL_SEC, normalized)
    return AuthResponse(token=token, username=normalized, role=role, expires_in=SESSION_TTL_SEC)


@router.post("/login", response_model=AuthResponse)
def login(payload: LoginRequest, broker: RedisBroker = Depends(_get_broker)):
    normalized = payload.username.strip().lower()
    user_raw = broker.client.get(_user_key(normalized))
    if not user_raw:
        raise HTTPException(status_code=401, detail="Invalid credentials")

    record = json.loads(user_raw.decode("utf-8") if isinstance(user_raw, bytes) else user_raw)
    if not _verify_password(payload.password, record["salt"], record["password_hash"]):
        raise HTTPException(status_code=401, detail="Invalid credentials")

    token = secrets.token_urlsafe(32)
    role = record.get("role", "operator")
    broker.client.setex(_session_key(token), SESSION_TTL_SEC, normalized)
    return AuthResponse(token=token, username=normalized, role=role, expires_in=SESSION_TTL_SEC)


@router.post("/logout", status_code=status.HTTP_204_NO_CONTENT)
def logout(
    user: dict[str, Any] = Depends(require_auth),
    broker: RedisBroker = Depends(_get_broker),
):
    broker.client.delete(_session_key(user["token"]))


@router.get("/me")
def me(user: dict[str, Any] = Depends(require_auth)):
    return {"username": user["username"], "role": user["role"]}