"""Create a tenant and its initial administrator API key."""

import argparse
import asyncio

from sqlalchemy import select

from taskflow.api.auth import issue_api_key
from taskflow.db.models import Tenant
from taskflow.db.session import SessionFactory, engine


async def provision_tenant(slug: str, name: str) -> str:
    async with SessionFactory() as session, session.begin():
        existing = await session.scalar(select(Tenant).where(Tenant.slug == slug))
        if existing is not None:
            raise ValueError(f"tenant slug {slug!r} already exists")
        tenant = Tenant(slug=slug, name=name)
        session.add(tenant)
        await session.flush()
        _, raw_key = await issue_api_key(session, tenant.id, "initial-admin", "admin")
    return raw_key


async def _run(slug: str, name: str) -> None:
    try:
        print(await provision_tenant(slug, name))
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant-slug", required=True)
    parser.add_argument("--tenant-name", required=True)
    args = parser.parse_args()
    asyncio.run(_run(args.tenant_slug, args.tenant_name))


if __name__ == "__main__":
    main()
