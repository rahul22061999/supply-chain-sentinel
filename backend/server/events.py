import asyncio
import logging
from collections import defaultdict
from .broker import filled, UnprocessableEvent
from typing import Any, Callable, Awaitable

logger = logging.getLogger(__name__)


EventHandler = Callable[[dict[str, Any]], Awaitable[None]]


class InMemoryEventBus:
    """json event bus to connected services within the application and ui"""

    def __init__(self):
        self._subscribers: dict[str, list[asyncio.Queue]] = defaultdict(list)
        self._handlers: dict[str, list[EventHandler]] = defaultdict(list)
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self.published: list = []
        self.failed: list = []
        self.unprocessable: list = []

    async def publish(self, event_type: str, payload: dict[str, Any]) -> dict:
        event = filled(event_type, payload)
        await self._queue.put(event)
        return event

    async def subscribe(self, event_type: str, handler: EventHandler) -> None:
        self._handlers[event_type].append(handler)

    async def run(self) -> None:
        """Run until canceled."""
        while True:
            event = await self._queue.get()
            try:
                for handler in self._handlers[event["type"]]:
                    try:
                        await handler(event)
                    except UnprocessableEvent as error:
                        logger.warning("Unprocessable %s event: %s", event["type"], error)
                        self.unprocessable.append(error)
                    except Exception as error:
                        logger.exception("Handler failed for %s event", event["type"])
                        self.failed.append(error)
            finally:
                self._queue.task_done()


__all__ = ["InMemoryEventBus"]



