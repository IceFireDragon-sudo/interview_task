from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings


engine = create_async_engine(url=settings.database_url, echo=False)

SessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_session():
    async with SessionLocal() as session:
        yield session


@asynccontextmanager
async def locked_payment_session(payment_id: UUID) -> AsyncIterator[AsyncSession]:
    params = {"payment_id": str(payment_id)}
    # The session-level lock serializes redeliveries across commits.
    async with engine.connect() as connection:
        try:
            await connection.execute(
                text("SELECT pg_advisory_lock(hashtextextended(:payment_id, 0))"), params
            )
            await connection.commit()
            async with SessionLocal(bind=connection) as session:
                yield session
        finally:
            if not connection.invalidated:
                try:
                    await connection.rollback()
                    await connection.execute(
                        text("SELECT pg_advisory_unlock(hashtextextended(:payment_id, 0))"), params
                    )
                    await connection.commit()
                except BaseException:
                    await connection.invalidate()
                    raise
