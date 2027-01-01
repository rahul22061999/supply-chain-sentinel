"""Run the Impact Tracer backend API from the project root.

    .venv/bin/python main.py                 # with auto-reload, for development
    uvicorn main:app --host ... --port ...   # or any ASGI server

The app itself lives in backend/server/api.py; host and port come from
backend/config.py (AppSettings).
"""

import uvicorn

from backend.config import settings
from backend.logging_config import setup_logging
from backend.server.api import create_app

setup_logging()

app = create_app()


if __name__ == "__main__":
    # reload restarts the server when code changes; it can't be combined with workers
    uvicorn.run("backend.main:app", host=settings.app.host, port=settings.app.port, reload=True,
                log_config=None)   # keep our logging setup
