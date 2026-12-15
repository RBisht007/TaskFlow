"""API key creation and authentication primitives."""

import hashlib
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from taskflow.db.models import ApiKey, Tenant

API_ROLES = frozenset({"admin", "operator", "viewer"})


@dataclass(frozen=True, slots=True)
class Principal:
    tenant_id: UUID
    api_key_id: UUID
    role: str


def hash_api_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


async def issue_api_key(
    session: AsyncSession,
    tenant_id: UUID,
    label: str,
    role: str,
    expires_at: datetime | None = None,
) -> tuple[ApiKey, str]:
    if role not in API_ROLES:
        raise ValueError("unsupported API key role")
    raw_key = f"tf_live_{secrets.token_urlsafe(32)}"
    api_key = ApiKey(
        id=uuid4(),
        tenant_id=tenant_id,
        key_hash=hash_api_key(raw_key),
        label=label,
        role=role,
        expires_at=expires_at,
    )
    session.add(api_key)
    await session.flush()
    return api_key, raw_key


async def authenticate_api_key(session: AsyncSession, raw_key: str) -> Principal | None:
    now = datetime.now(UTC)
    api_key = await session.scalar(
        select(ApiKey).where(
            ApiKey.key_hash == hash_api_key(raw_key),
            ApiKey.revoked_at.is_(None),
        )
    )
    if api_key is None:
        return None
    if api_key.expires_at is not None:
        expires_at = api_key.expires_at
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=UTC)
        if expires_at <= now:
            return None
    tenant = await session.get(Tenant, api_key.tenant_id)
    if tenant is None or not tenant.is_active:
        return None
    if api_key.role not in API_ROLES:
        return None
    return Principal(tenant_id=tenant.id, api_key_id=api_key.id, role=api_key.role)
