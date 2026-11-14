from contextlib import contextmanager
import logging
from pathlib import Path
import queue
import sqlite3

# create a pool with 4 connections
logger = logging.getLogger("db_pool")
_pool = None

def init_pool(path, size=4, read_only= False):
    global _pool
    mode = "ro" if read_only else "rw"
    uri = f"{Path(path).resolve().as_uri()}?mode={mode}"

    _pool = queue.Queue(maxsize=size)
    for i in range(size):
        conn = sqlite3.connect(
        uri, 
        uri=True, 
        timeout=60, 
        check_same_thread=False, 
        isolation_level=None
    )

        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=60000")
        if not read_only:
            conn.execute("PRAGMA foreign_keys=ON")
        _pool.put(conn)
        logger.info(f"Database connection pool initialized connection number {i}")


@contextmanager
def get_conn(timeout=30):

    conn = _pool.get(timeout=timeout) #type: ignore

    try:
        yield conn
    except ConnectionError as e:
        logger.exception(f"Database connection pool error {str(e)}")
    finally:
        if conn.in_transaction:
            conn.rollback()
        _pool.put(conn)


def close_pool():
    while not _pool.empty():
        conn = _pool.get_nowait()
        conn.close()

    logger.info("Database connection pool closed")