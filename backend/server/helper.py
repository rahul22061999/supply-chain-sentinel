from backend.server.db import get_async_db
from sqlalchemy import text


# agent helper functions

async def is_exception_resolved(thread_id: str) -> bool:
    """check if an exception has been resolved before running the agent"""
    async with get_async_db() as db:
        return await db.scalar(
            text("""
                SELECT EXISTS (
                    SELECT 1
                    FROM wms.sla_exceptions
                    WHERE event_id = :thread_id
                      AND status IN ('RESOLVED', 'CANCELLED')
                )
            """),
            {"thread_id": thread_id},
        )


async def resolve_exception(thread_id: str) -> bool:
    async with get_async_db() as db:
        result = await db.execute(
            text("""
                UPDATE wms.sla_exceptions
                SET status = 'RESOLVED',
                    resolved_at = now()
                WHERE event_id = :thread_id
                  AND status = 'PENDING'
                RETURNING event_id
            """),
            {"thread_id": thread_id}
        )
        await db.commit()

    return result.scalar_one_or_none() is not None
