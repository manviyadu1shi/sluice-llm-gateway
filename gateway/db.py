"""Postgres connection pool and a tiny migration runner.

Migrations are plain numbered `.sql` files in `migrations/`. On startup each file
that is not yet listed in `schema_migrations` runs inside a transaction. A Postgres
advisory lock makes sure only one gateway replica migrates at a time; the others
wait, then see the migrations are already applied and skip them.
"""

import logging
from pathlib import Path

import asyncpg

logger = logging.getLogger(__name__)

MIGRATION_LOCK_ID = 7_412_001  # any constant shared by all replicas


async def create_pool(database_url: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(database_url, min_size=1, max_size=10)


def read_migration_files(migrations_dir: Path) -> list[tuple[str, str]]:
    """Return (filename, sql) pairs sorted by filename. Runs once at startup."""
    return [(p.name, p.read_text()) for p in sorted(migrations_dir.glob("*.sql"))]


async def run_migrations(pool: asyncpg.Pool, migrations_dir: Path) -> list[str]:
    """Apply pending migrations in filename order. Returns the versions applied."""
    files = read_migration_files(migrations_dir)
    applied_now: list[str] = []
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", MIGRATION_LOCK_ID)
        try:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version     TEXT PRIMARY KEY,
                    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            done = {r["version"] for r in await conn.fetch("SELECT version FROM schema_migrations")}
            for name, sql in files:
                if name in done:
                    continue
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute("INSERT INTO schema_migrations (version) VALUES ($1)", name)
                logger.info("applied migration %s", name)
                applied_now.append(name)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", MIGRATION_LOCK_ID)
    return applied_now
