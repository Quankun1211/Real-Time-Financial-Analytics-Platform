"""
db/connection.py — Async PostgreSQL connection pool (asyncpg).
Uses a module-level pool that is initialised once at startup and
injected into FastAPI routes via dependency injection.
"""
import asyncpg
import os

_pool: asyncpg.Pool | None = None

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://analytics_user:analytics_pass@postgres:5432/analytics",
)


async def init_pool():
    """Call once in FastAPI lifespan startup."""
    global _pool
    _pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=2,
        max_size=10,
        command_timeout=30,
    )


async def close_pool():
    """Call once in FastAPI lifespan shutdown."""
    global _pool
    if _pool:
        await _pool.close()
        _pool = None


async def get_db() -> asyncpg.Connection:
    """FastAPI dependency — yields a connection from the pool."""
    if _pool is None:
        raise RuntimeError("Database pool not initialised")
    async with _pool.acquire() as conn:
        yield conn
