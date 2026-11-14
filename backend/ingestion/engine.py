# run the debezium engine to read the change logs and emit it into the queue

from __future__ import annotations

import asyncio
import json
import logging
from asyncio import CancelledError
import jpype
from pydbzengine import BasePythonChangeHandler, DebeziumEngine
from pydbzengine.engine.jvm import ensure_jvm_started

from backend.config.settings import settings

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("debezium_cdc_engine")


class ChangeHandler(BasePythonChangeHandler):
    def __init__(self, queue, loop):
        super().__init__()
        self.queue = queue
        self.loop = loop

    def handleJsonBatch(self, records):
        for record in records:
            try:
                value = record.value()
                if value is None:
                    continue

                event = json.loads(str(value))

                # Thread must communicate with event loop
                future = asyncio.run_coroutine_threadsafe(
                    self.queue.put({"cdc": event}),
                    self.loop
                )

                future.result(timeout=10)

            except (TimeoutError, CancelledError):
                logger.exception("CDC event enqueue timed out or was cancelled")
                future.cancel()  # noqa
                raise

            except Exception as e:
                logger.exception(f"CDC event enqueue failed {str(e)}")


def create_engine(queue, loop):
    settings.log_dir.mkdir(parents=True, exist_ok=True)
    settings.state_dir.mkdir(parents=True, exist_ok=True)

    try:
        ensure_jvm_started(
            jvm_opts=[
                f"-Dlog4j2.configurationFile={settings.log4j_config.resolve(strict=True).as_uri()}",
                f"-Dimpact.log.dir={settings.log_dir.resolve()}",
            ]
        )
    except jpype.JVMNotRunning:
        raise f"JVM did not start in {settings.log_dir.resolve()}"
    finally:
        logger.info(f"JVM started at {settings.log_dir.resolve()}")

    return DebeziumEngine(
        properties=settings.debezium_properties,
        handler=ChangeHandler(queue, loop),
    )
