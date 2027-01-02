import asyncio
import contextlib
import logging
from typing import AsyncIterator, Any

import uvicorn
from fastapi import FastAPI, Request
from pydantic import BaseModel

from backend.channels.kafka_consumer import KafkaConsumerRunner
from backend.config import settings
from backend.logging_config import setup_logging
from backend.server.agent_service import AgentService
from backend.server.checkpointer import checkpointer
from backend.server.event_types import (
    APPROVAL_REQUIRED, GOAL_WAKEUP, HUMAN_DECISION, PICKING_COMPLETED, PICKING_SLA,
    SHIPPING_COMPLETED, SHIPPING_SLA,
)
from backend.server.events import InMemoryEventBus
from backend.server.routes import app_router

logger = logging.getLogger(__name__)


class Decisions(BaseModel):
    request_id: str     # from the approval request, so an old click can't approve a newer one
    decisions: list[dict[str, Any]]


async def notify_approval(event: dict[str, Any]) -> None:
    # stand-in for the UI (SSE / websocket / notification)
    logger.info("Approval needed on thread %s, request_id %s: %s",
                event["thread_id"], event["request_id"], event["action_requests"])

def create_app() -> FastAPI:

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:

        bus = InMemoryEventBus()
        app.state.bus = bus


        async with checkpointer() as saver:
            agent = AgentService(saver, bus)

            await bus.subscribe(PICKING_SLA, agent.handle)
            await bus.subscribe(SHIPPING_SLA, agent.handle)
            await bus.subscribe(PICKING_COMPLETED, agent.handle_completed)
            await bus.subscribe(SHIPPING_COMPLETED, agent.handle_completed)
            await bus.subscribe(GOAL_WAKEUP, agent.handle)
            await bus.subscribe(HUMAN_DECISION, agent.handle)
            await bus.subscribe(APPROVAL_REQUIRED, notify_approval)

            bus_task = asyncio.create_task(bus.run())
            kafka = KafkaConsumerRunner(bus)

            try:
                await kafka.start()
                yield
            finally:
                # stop new events first, then the runs they started
                await kafka.stop()
                bus_task.cancel()
                await asyncio.gather(bus_task, return_exceptions=True)
                await agent.stop()


    app = FastAPI(lifespan=lifespan)
    app.include_router(app_router)


    @app.post("/api/v1/agent/thread/{thread_id}/decisions", status_code=202)
    async def decide(thread_id: str, body: Decisions, request: Request):
        await request.app.state.bus.publish(HUMAN_DECISION, {"thread_id": thread_id, **body.model_dump()})
        return {"accepted": True}


    return app


if __name__ == "__main__":
    setup_logging()
    uvicorn.run(
        create_app(),
        host=settings.app.host,
        port=settings.app.port,
        log_config=None,
    )
