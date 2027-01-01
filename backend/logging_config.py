"""All backend logs go to backend/logs/app.log, and to the console."""

import logging
from logging.config import dictConfig
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parent / "logs"


def setup_logging() -> None:
    """Safe to call more than once: each call replaces the handlers."""
    LOG_DIR.mkdir(exist_ok=True)
    dictConfig({
        "version": 1,
        "disable_existing_loggers": False,   # keep the loggers modules already created
        "formatters": {
            "default": {"format": "%(asctime)s %(levelname)s %(name)s: %(message)s"},
        },
        "handlers": {
            "console": {"class": "logging.StreamHandler", "formatter": "default"},
            "file": {
                "class": "logging.handlers.RotatingFileHandler",
                "formatter": "default",
                "filename": LOG_DIR / "app.log",
                "maxBytes": 10 * 1024 * 1024,   # app.log plus 5 older files of 10 MB
                "backupCount": 5,
                "encoding": "utf-8",
            },
        },
        "root": {"level": "INFO", "handlers": ["console", "file"]},
        # uvicorn has its own handlers; send its logs through ours instead
        "loggers": {
            name: {"handlers": [], "level": "INFO", "propagate": True}
            for name in ("uvicorn", "uvicorn.error", "uvicorn.access")
        },
    })
    logging.captureWarnings(True)
