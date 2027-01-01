"""kafka consumer with handler, manual commits"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer # pyright: ignore[reportMissingStubs]
from aiokafka.structs import ConsumerRecord # pyright: ignore[reportMissingStubs]

from backend.config import settings
from backend.server.event_types import PICKING_COMPLETED, PICKING_SLA, SHIPPING_COMPLETED, SHIPPING_SLA
from backend.server.events import InMemoryEventBus

logger = logging.getLogger(__name__)

MessageHandler = Callable[[ConsumerRecord], Awaitable[None]]

# Flink's event types -> the backend's
EVENT_TYPES = {
    "PICKING_SLA_VIOLATION": PICKING_SLA,
    "SHIPPING_SLA_VIOLATION": SHIPPING_SLA,
    "PICKING_SLA_COMPLETED": PICKING_COMPLETED,
    "SHIPPING_SLA_COMPLETED": SHIPPING_COMPLETED,
}

class KafkaConsumerRunner:
    def __init__(self, event_bus: InMemoryEventBus) -> None:
        self._event_bus = event_bus
        self._consumer:  AIOKafkaConsumer | None = None
        self._task: asyncio.Task[Any] | None = None
        self._stopping: asyncio.Event = asyncio.Event()
        self._handlers: dict[str, MessageHandler] = {
            topic: self._handle_sla_event for topic in settings.kafka.consumer_topics
        }

    async def start(self) -> None:
        if not settings.kafka.enabled or not settings.kafka.consumer_topics:
            return
        self._consumer = AIOKafkaConsumer(
            *settings.kafka.consumer_topics,
            bootstrap_servers=settings.kafka.bootstrap_servers,
            security_protocol=settings.kafka.security_protocol,
            group_id=settings.kafka.group_id,
            auto_offset_reset=settings.kafka.auto_offset_reset,
            enable_auto_commit=False,
            client_id=settings.kafka.client_id,
        )

        await self._consumer.start()
        self._task = asyncio.create_task(self._run_loop())

    async def _run_loop(self) -> None:
        assert self._consumer is not None
        while not self._stopping.is_set():
            result = await self._consumer.getmany(timeout_ms=500, max_records=50)
            for _tp, messages in result.items():
                for msg in messages:
                    handler = self._handlers.get(msg.topic)
                    if not handler:
                        continue
                    try:
                        await handler(msg)
                    except Exception:
                        logger.exception(
                            "Skipped Kafka message %s[%s]@%s", msg.topic, msg.partition, msg.offset
                        )
            if result:
                try:
                    await self._consumer.commit()
                except Exception:
                    logger.exception("Kafka commit failed; will retry with the next batch")

            await asyncio.sleep(0)


    async def stop(self) -> None:
        self._stopping.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=10)
            except asyncio.TimeoutError:
                self._task.cancel()
            except Exception:
                pass

        if self._consumer:
            try:
                await self._consumer.stop()
            finally:
                self._consumer = None


    async def _handle_sla_event(
        self, msg: ConsumerRecord
    ) -> None:
        event = json.loads(msg.value)

        event["type"] = EVENT_TYPES.get(event["type"], event["type"])

        await self._event_bus.publish(event["type"], payload=event)


