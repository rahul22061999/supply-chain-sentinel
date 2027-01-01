"""Central module for agent lifecycle management"""


# Agent subscribes to 3 events in total
# 2 events fresh from picking and shipping sla
# 1 event from scheduled wakeup
# Every event is scoped by a thread ID with checkpointing and cleared once the order is shipped off


# {
#     "picking.sla.exception" : agent.activate
# }
#
#      await handler(event)

from __future__ import annotations


import asyncio
import logging
from asyncio import Semaphore
from collections import defaultdict
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from deepagents import create_deep_agent, FilesystemPermission
from deepagents.backends import CompositeBackend, StateBackend, FilesystemBackend
from langchain.agents.middleware import ModelCallLimitMiddleware, ModelRetryMiddleware
from langchain_ollama import ChatOllama
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.types import Command
from sqlalchemy import text

from .db import get_async_db
from .event_types import HUMAN_DECISION, APPROVAL_REQUIRED
from .events import InMemoryEventBus
from ..config import settings, BACKEND_DIR
from ..resources.prompts import render, AGENT_SYSTEM_PROMPT, event_prompt
from ..resources.tools import make_tools

from dotenv import load_dotenv
ENV_FILE = BACKEND_DIR / ".env"
load_dotenv(ENV_FILE)

logger = logging.getLogger(__name__)
TIME_ZONE = "America/Los_Angeles"

def thread_id_for(event: dict[str, Any]) -> str:
    """One thread per exception; goal wake-ups and decisions name the thread they belong to."""
    return event.get("thread_id") or event["exception_id"]


def is_temporary(error: Exception) -> bool:
    return str(error).startswith(("[429]", "[5"))


def build_agent(checkpointer: BaseCheckpointSaver, bus: InMemoryEventBus):
    """A deep agent with checkpointer, tools, skills and prompt."""
    return create_deep_agent(
        checkpointer=checkpointer,
        model=ChatOllama(
            model=settings.llm.model,
            base_url=settings.llm.ollama_base_url,
            num_ctx=settings.llm.num_ctx,
            reasoning=settings.llm.reasoning,
            temperature=settings.llm.temperature,
            top_p=settings.llm.top_p,
        ),
        tools=make_tools(bus),
        middleware=[
            # stops a run that keeps looping; an investigation takes about 15 calls
            ModelCallLimitMiddleware(run_limit=30, exit_behavior="end"),
            # waits 2, 4, 8, 16, 32, 60 s (each +/-25% jitter), then fails the run
            ModelRetryMiddleware(
                max_retries=6, retry_on=is_temporary, on_failure="error",
                initial_delay=2.0, backoff_factor=2.0, max_delay=60.0, jitter=True,
            ),
        ],
        system_prompt=render(
            AGENT_SYSTEM_PROMPT, now="given at the top of each task",
            time_zone=TIME_ZONE, db_schema=settings.postgres.schema_name,
        ),
        skills=["/skills/"],
        backend=CompositeBackend(
            default=StateBackend(),
            routes={"/skills/": FilesystemBackend(root_dir=BACKEND_DIR / "resources" / "skills")},
        ),
        # the agent may read the skill files but never write, edit or delete them
        permissions=[FilesystemPermission(operations=["write"], paths=["/skills/**"], mode="deny")],
        interrupt_on={
            # pyright: ignore[reportArgumentType]
            "resolve_exception": {"allowed_decisions": ["approve", "edit", "reject"]},
        },
    )

class AgentService:
    def __init__(self, checkpointer: BaseCheckpointSaver, bus: InMemoryEventBus) -> None:
        self._bus = bus
        self._checkpointer = checkpointer
        self._agent = build_agent(checkpointer, self._bus)
        self._semaphore = Semaphore(2)     # one local model serves every run
        self._thread_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._tasks: set[asyncio.Task] = set()

    async def handle(self, event: dict[str, Any]) -> None:
        """bus handler, returns once, long running agents run in task"""
        task = asyncio.create_task(self._run(event))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def is_resolved(self, thread_id: str) -> bool:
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

    async def _run(self, event: dict[str, Any]) -> None:
        thread_id = thread_id_for(event)
        config = {
            "configurable": {"thread_id": thread_id},
            "run_name": event["type"],
            "tags": [event["type"]],
            "metadata": {"thread_id": thread_id, "ordnum": thread_id.split(":")[0]},
        }

        try:
            async with self._thread_locks[thread_id], self._semaphore:
                if event["type"] == HUMAN_DECISION:
                    if not (await self._agent.aget_state(config)).interrupts:
                        return
                    agent_input = Command(resume={"decisions": event["decisions"]})
                else:
                    # a goal can still fire after its exception was resolved
                    if await self.is_resolved(thread_id):
                        logger.info("[%s] already resolved, skipped %s", thread_id, event["type"])
                        return

                    now = datetime.now(ZoneInfo(TIME_ZONE)).strftime("%Y-%m-%d %H:%M:%S")
                    agent_input = {
                        "messages": [{
                            "role": "user",
                            "content": f"Current time: {now}\n\n{event_prompt(event)}"
                        }]
                    }
                logger.info("[%s] agent run started: %s", thread_id, event["type"])
                result = await self._agent.ainvoke(agent_input, config)

                if await self.is_resolved(thread_id):
                    await self._checkpointer.adelete_thread(thread_id)
                    logger.info("[%s] agent run completed thread deleted: %s", thread_id, result)
                    return

        except Exception:
            logger.exception("[%s] agent run failed: %s", thread_id, event["type"])
            return


        for interrupt in result.get("__interrupt__", []):
            await self._bus.publish(
                APPROVAL_REQUIRED, {
                    "thread_id": thread_id,
                    "action_requests": interrupt.value["action_requests"]
                }
            )


    async def stop(self):
        for task in self._tasks:
            task.cancel()

        await asyncio.gather(*self._tasks, return_exceptions=True)

