import hashlib
import hmac
import secrets
import time
from collections import defaultdict, deque
from dataclasses import dataclass

from sqlalchemy import select

from streamsearch.db import ApiKey, AuditEvent, GroupMember, Membership, Tenant, User

ROLE_RANK = {"viewer": 0, "editor": 1, "admin": 2, "owner": 3}


class AuthError(Exception):
    pass


class RateLimited(Exception):
    pass


@dataclass(frozen=True)
class Caller:
    """Identity resolved by the server from an API key. Never built from request data."""

    tenant_id: str
    user_id: str
    role: str
    principals: tuple[str, ...]
    key_id: int = 0


class RateLimiter:
    def __init__(self, per_minute: int, clock=time.monotonic):
        self.per_minute, self.clock, self.hits = per_minute, clock, defaultdict(deque)

    def check(self, key_id: int) -> None:
        if not self.per_minute:
            return
        now, window = self.clock(), self.hits[key_id]
        while window and now - window[0] > 60:
            window.popleft()
        if len(window) >= self.per_minute:
            raise RateLimited
        window.append(now)


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def _new_key(session, tenant_id: str, user_id: str, name: str = "default") -> tuple[str, int]:
    prefix = secrets.token_hex(4)
    key = f"ss_{prefix}_{secrets.token_urlsafe(24)}"
    row = ApiKey(key_prefix=prefix, key_hash=hash_key(key), tenant_id=tenant_id, user_id=user_id, name=name)
    session.add(row)
    session.flush()
    return key, row.id


def _ensure_user(session, email: str, display_name: str | None = None) -> User:
    user = session.scalars(select(User).where(User.email == email)).first()
    if user is None:
        user = User(id=f"u_{secrets.token_hex(4)}", email=email, display_name=display_name)
        session.add(user)
        session.flush()
    return user


def create_tenant(session, tenant_id: str, name: str, owner_email: str) -> tuple[str, str, int]:
    """Returns (user_id, api_key, key_id). The key is shown once and never stored in clear."""
    if session.get(Tenant, tenant_id):
        raise ValueError(f"tenant {tenant_id} already exists")
    session.add(Tenant(id=tenant_id, name=name))
    return create_member(session, tenant_id, owner_email, "owner")


def create_member(session, tenant_id: str, email: str, role: str, display_name: str | None = None) -> tuple[str, str, int]:
    if role not in ROLE_RANK:
        raise ValueError(f"unknown role {role}")
    user = _ensure_user(session, email, display_name)
    membership = session.get(Membership, (tenant_id, user.id))
    if membership:
        membership.role = role
    else:
        session.add(Membership(tenant_id=tenant_id, user_id=user.id, role=role))
    key, key_id = _new_key(session, tenant_id, user.id)
    session.commit()
    return user.id, key, key_id


def principals_for(session, tenant_id: str, user_id: str) -> tuple[str, ...]:
    groups = session.scalars(
        select(GroupMember.group_name).where(GroupMember.tenant_id == tenant_id, GroupMember.user_id == user_id)
    ).all()
    return (f"tenant:{tenant_id}", f"user:{user_id}", *[f"group:{g}" for g in groups])


def authenticate(session, authorization: str | None, limiter: RateLimiter) -> Caller:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise AuthError
    key = authorization[7:].strip()
    parts = key.split("_", 2)
    if len(parts) != 3 or parts[0] != "ss":
        raise AuthError
    candidates = session.scalars(select(ApiKey).where(ApiKey.key_prefix == parts[1], ApiKey.revoked.is_(False))).all()
    digest = hash_key(key)
    row = next((c for c in candidates if hmac.compare_digest(c.key_hash, digest)), None)
    if row is None:
        raise AuthError
    membership = session.get(Membership, (row.tenant_id, row.user_id))
    tenant = session.get(Tenant, row.tenant_id)
    if membership is None or tenant is None or tenant.status != "active":
        raise AuthError
    limiter.check(row.id)
    return Caller(row.tenant_id, row.user_id, membership.role,
                  principals_for(session, row.tenant_id, row.user_id), row.id)


def audit(session, caller: Caller, action: str, resource_id: str | None = None, meta: dict | None = None) -> None:
    session.add(AuditEvent(tenant_id=caller.tenant_id, actor_id=caller.user_id, action=action,
                           resource_id=resource_id, meta=meta or {}))
