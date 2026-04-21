"""
Async database and Redis connection management.

INTERVIEW NOTES on async DB:
  - asyncpg is the fastest PostgreSQL driver for Python (C extension)
  - SQLAlchemy async mode wraps asyncpg with ORM convenience
  - Connection pool (pool_size=10, max_overflow=20) means we maintain
    10 persistent connections and can burst to 30 total.
  - Why pool? Opening a new DB connection is expensive (~20ms).
    Pooling amortizes this cost across requests.

  Connection pool sizing rule of thumb:
    pool_size = num_workers × avg_concurrent_db_ops_per_worker
    For our gateway: 4 workers × 2-3 ops = 8-12, so pool_size=10 is right.
"""
import redis.asyncio as aioredis
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker

from .config import settings

# PostgreSQL async engine
engine = create_async_engine(
    settings.database_url,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,   # INTERVIEW: ping connection before use — handles stale connections
    echo=False,           # Set True to log all SQL (useful for debugging)
)

AsyncSessionLocal = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,  # Don't expire objects after commit (safer for async)
)

# Redis client (async)
redis_client = aioredis.from_url(
    settings.redis_url,
    encoding="utf-8",
    decode_responses=True,
    max_connections=20,
)


async def get_db() -> AsyncSession:
    """FastAPI dependency: yields a DB session, closes on exit."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


async def get_redis():
    """FastAPI dependency: yields the shared Redis client."""
    return redis_client
