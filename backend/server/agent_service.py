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

from .event_types import HUMAN_DECISION, APPROVAL_REQUIRED, PICKING_SLA, SHIPPING_SLA
from .events import InMemoryEventBus
from .helper import is_exception_resolved, resolve_exception
from ..config import settings, BACKEND_DIR
from ..resources.prompts import render, AGENT_SYSTEM_PROMPT, event_prompt
from ..resources.tools import make_tools, cancel_scheduled_goal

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
            ModelCallLimitMiddleware(run_limit=30, exit_behavior="end"),
            # waits 2, 4, 8, 16, 32, 60s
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
        self._semaphore = Semaphore(2)
        self._thread_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._tasks: set[asyncio.Task] = set()

    async def handle(self, event: dict[str, Any]) -> None:
        """bus handler, returns once, long running agents run in task"""
        task = asyncio.create_task(self._run(event))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def handle_completed(self, event: dict[str, Any]) -> None:
        """bus handler, once the task is completed we remove it from our goal thread safe"""
        task = asyncio.create_task(self._complete(event))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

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

                if await is_exception_resolved(thread_id):
                    await self._cleanup_thread(thread_id)
                    return

                # read inside the lock: an earlier event may just have changed the thread
                state = await self._agent.aget_state(config)

                if event["type"] == HUMAN_DECISION:
                    # only accept a decision for the request that person actually saw
                    if not state.interrupts or state.interrupts[0].id != event["request_id"]:
                        logger.warning("[%s] outdated decision ignored", thread_id)
                        return
                    agent_input = Command(resume={"decisions": event["decisions"]})

                elif state.interrupts:
                    logger.info("[%s] waiting for approval, skipped %s", thread_id, event["type"])
                    return
                elif event["type"] in (PICKING_SLA, SHIPPING_SLA) and state.values:
                    logger.info("[%s] duplicate event, skipped", thread_id)
                    return
                else:
                    now = datetime.now(ZoneInfo(TIME_ZONE)).strftime("%Y-%m-%d %H:%M:%S")
                    agent_input = {
                        "messages": [{
                            "role": "user",
                            "content": f"Current time: {now}\n\n{event_prompt(event)}"
                        }]
                    }
                logger.info("[%s] agent run started: %s", thread_id, event["type"])

                # main agent call
                result = await self._agent.ainvoke(agent_input, config)

                if await is_exception_resolved(thread_id):
                    await self._cleanup_thread(thread_id)
                    logger.info("[%s] agent run completed thread deleted: %s", thread_id, result)
                    return

        except Exception:
            logger.exception("[%s] agent run failed: %s", thread_id, event["type"])
            return

        # Release execution locks before publishing events
        for interrupt in result.get("__interrupt__", []):

            await self._bus.publish(
                APPROVAL_REQUIRED, {
                    "thread_id": thread_id,
                    "request_id": interrupt.id,
                    "action_requests": interrupt.value["action_requests"]
                }
            )

    async def stop(self):
        for task in self._tasks:
            task.cancel()

        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _complete(self, event: dict[str, Any]) -> None:
        thread_id = thread_id_for(event)

        try:
            # before the lock, so a queued run for this thread skips itself
            if not await self._close_exception(thread_id):
                logger.warning("[%s] completed, but it has no row in sla_exceptions", thread_id)
                return

            async with self._thread_locks[thread_id]:
                await self._cleanup_thread(thread_id)

            logger.info("[%s] completed: resolved", thread_id)

        except Exception:
            logger.exception("[%s] could not close the exception", thread_id)

    async def _close_exception(self, thread_id: str) -> bool:
        """Mark it resolved. Flink writes the row about a second after the event, so try a few times."""
        for attempt in range(5):
            if attempt:
                await asyncio.sleep(1)
            if await resolve_exception(thread_id) or await is_exception_resolved(thread_id):
                return True
        return False

    async def _cleanup_thread(self, thread_id: str) -> None:
        """cleanup old threads from the database"""
        cancelled = cancel_scheduled_goal(thread_id)

        await self._checkpointer.adelete_thread(thread_id)

        logger.info(
            "[%s] Checkpoint deleted, %d goals cancelled",
            thread_id,
            cancelled,
        )
