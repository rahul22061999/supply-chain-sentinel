from fastapi import Request
from pprint import pprint

async def consume(queue):


    while True:
        item = await queue.get()

        try:
            if item is None:
                break

            pprint(item["cdc"])
        finally:
            queue.task_done()

