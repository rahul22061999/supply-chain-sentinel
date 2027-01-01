from __future__ import annotations

from contextlib import asynccontextmanager

from sqlalchemy import URL
from sqlalchemy.ext.asyncio import (
    create_async_engine, AsyncSession, async_sessionmaker
)

from backend.config import settings



def _create_async_engine(*args, **kwargs):
    """``create_async_engine`` with the app JSON codec wired in."""
    return create_async_engine(*args, **kwargs)

_DATABASE_URL = URL.create(
    drivername="postgresql+asyncpg",
    username=settings.postgres.username.get_secret_value(),
    password=settings.postgres.password.get_secret_value(),
    host=settings.postgres.host,
    port=settings.postgres.port,
    database=settings.postgres.database,
)

_async_engine = _create_async_engine(
    _DATABASE_URL,
    pool_size=10,
    max_overflow=5,
    pool_timeout=5,
    pool_pre_ping=True,
    connect_args={
        "server_settings": {
            "search_path": settings.postgres.schema_name
        }
    }
)

AsyncSessionLocal = async_sessionmaker(
    bind=_async_engine,
    class_=AsyncSession,
    autocommit=False,
    autoflush=False,
    expire_on_commit=False,
)

@asynccontextmanager
async def get_async_db():
    """Async context manager for use outside of FastAPI dependency injection."""
    async with AsyncSessionLocal() as db:
        yield db

async def get_async_session():
    """Async session generator for FastAPI Depends()."""
    async with AsyncSessionLocal() as db:
        yield db

@asynccontextmanager
async def get_async_db_context(db: AsyncSession | None = None):
    """Async context manager that reuses an existing session if provided and session sharing is enabled."""
    if isinstance(db, AsyncSession):
        yield db
    else:
        async with get_async_db() as session:
            yield session