"""Main function to run backend server"""

from __future__ import annotations
import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Any

from fastapi import FastAPI

from backend.config.settings import settings
from backend.db import init_pool, close_pool
from backend.ingestion.consumer import consume
from backend.ingestion.engine import create_engine
from logging_config import setup_logging


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[Any, Any]:
    settings.assert_required_startup_variables()
    # setup global logging 
    setup_logging()
    logger = logging.getLogger("fastapi")
    # init database 
    init_pool(settings.db_path)
    # init debezium
    queue = asyncio.Queue(maxsize=10000)
    loop = asyncio.get_running_loop()

    engine = create_engine(queue, loop)
    engine_task = asyncio.create_task(asyncio.to_thread(engine.run))

    # publish to consumer
    consumer_task = asyncio.create_task(consume(queue))


    app.state.cdc_queue = queue

    asyncio.create_task(consume(app.state.cdc_queue))

    try:
        yield
    finally:
        logger.info("1. FastAPI shutting down")

        logger.info("2. Closing Debezium engine")
        await asyncio.to_thread(engine.close)
        logger.info("3. Debezium close returned")

        logger.info("4. Waiting for engine task")
        await engine_task
        logger.info("5. Engine task finished")

        consumer_task.cancel()

        logger.info("6. Closing database pool")
        close_pool()
        logger.info("7. Database pool closed")

app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "running"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "backend.api.main:app",
        host="127.0.0.1",
        port=8000,
        reload=True,
    )
