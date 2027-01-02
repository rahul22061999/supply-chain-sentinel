# all agent tools

# scheduler
# db access

"""Agent tools: read-only SQL, follow-up goals, and closing an exception."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Literal, Any
from uuid import uuid4

from langchain.tools import ToolRuntime, tool
from sqlalchemy import text

from backend.server.db import get_async_db
from backend.server.event_types import GOAL_WAKEUP
from backend.server.events import InMemoryEventBus

MAX_ROWS = 50
# TEST ONLY: every goal wakes after this many seconds. Set to None for the real delay.
TEST_WAKEUP_SECONDS: float | None = 10
_wakeups: set[
    asyncio.Task
] = set()  # pending wake-ups; kept in memory


def _thread_id(runtime: ToolRuntime) -> str:
    return runtime.config["configurable"]["thread_id"]


async def _publish_later(bus: InMemoryEventBus, event: dict, delay: float) -> None:
    await asyncio.sleep(delay)
    await bus.publish(GOAL_WAKEUP, event)

def cancel_scheduled_goal(thread_id: str) -> int:
    """Cancel the pending wake-ups of one thread and return how many there were."""
    tasks = [task for task in _wakeups if task.get_name() == thread_id]
    for task in tasks:
        task.cancel()
    return len(tasks)

def make_tools(bus: InMemoryEventBus) -> list:
    @tool
    async def run_sql(query: str) -> str:
        """Run one read-only SELECT on the WMS database. Returns up to 50 rows as JSON."""
        try:
            async with get_async_db() as db:
                await db.execute(text("set transaction read only"))
                await db.execute(text("set local statement_timeout = '10s'"))
                rows = (await db.execute(text(query))).mappings().fetchmany(MAX_ROWS)
                return json.dumps([dict(row) for row in rows], default=str)
        except Exception as error:  # hand SQL errors back to the agent so it can fix the query
            return f"SQL error: {error}"

    @tool
    async def schedule_goal(
            reason: str,
            wakeup_in_minutes: int,
            runtime: ToolRuntime,
            goal_id: str | None = None,
            retry_count: int = 0,
            comments: list[str] | str | None = None,
    ) -> str:
        """Schedule a follow-up check on this thread. To reschedule a goal, pass its goal_id,
        retry_count + 1 and all its comments with one new line added."""
        thread_id = _thread_id(runtime)
        delay = wakeup_in_minutes * 60 if TEST_WAKEUP_SECONDS is None else TEST_WAKEUP_SECONDS
        event = {
            "goal_id": goal_id or f"goal-{uuid4().hex[:8]}",
            "exception_id": thread_id,
            # one thread per exception
            "thread_id": thread_id,
            "reason": reason,
            "wakeup_at": (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat(),
            "retry_count": retry_count,
            "comments": [comments] if isinstance(comments, str) else comments or [],
        }
        task = asyncio.create_task(_publish_later(bus, event, delay), name=thread_id)
        _wakeups.add(task)
        task.add_done_callback(_wakeups.discard)
        return f"Goal {event['goal_id']} scheduled for {event['wakeup_at']}"


    @tool
    async def resolve_exception(runtime: ToolRuntime, status: Literal["RESOLVED", "CANCELLED"] = "RESOLVED") -> str:
        """Close this thread's exception in sla_exceptions. A person approves this first."""
        async with get_async_db() as db:
            result = await db.execute(
                text("update sla_exceptions set status = :status, resolved_at = now() "
                     "where event_id = :id and status = 'PENDING'"),
                {"status": status, "id": _thread_id(runtime)},
            )
            await db.commit()
        return f"Exception {status.lower()}" if result.rowcount else "No open exception found for this thread"

    return [run_sql, schedule_goal, resolve_exception]