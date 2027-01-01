"""Postgres checkpointer for persistent agent threads and HITL."""

from contextlib import asynccontextmanager
from typing import AsyncIterator

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.conninfo import make_conninfo
from psycopg_pool import AsyncConnectionPool
from psycopg.rows import dict_row

from backend.config import settings


SCHEMA = "agent"


@asynccontextmanager
async def checkpointer() -> AsyncIterator[AsyncPostgresSaver]:

    pg = settings.postgres

    conninfo = make_conninfo(
        host=pg.host,
        port=pg.port,
        dbname=pg.database,
        user=pg.username.get_secret_value(),
        password=pg.password.get_secret_value(),
        options=f"-c search_path={SCHEMA}"
    )

    async with AsyncConnectionPool(
        conninfo,
        max_size=10,
        open=False,
        kwargs={
            "autocommit": True,
            "row_factory": dict_row,
        },
    ) as pool:

        async with pool.connection() as conn:
            await conn.execute(
                f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"
            )

        saver = AsyncPostgresSaver(pool)

        await saver.setup()

        yield saver