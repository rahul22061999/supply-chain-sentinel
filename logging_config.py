import logging
from logging.handlers import QueueHandler, QueueListener, RotatingFileHandler
from queue import Queue

from backend.config.settings import settings


def setup_logging():
    log_queue = Queue()

    file_handler = RotatingFileHandler(
        settings.log_dir / "app.log",
        backupCount=2
    )

    console_handler = logging.StreamHandler()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    queue_handler = QueueHandler(log_queue)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    root_logger.addHandler(queue_handler)

    # Background listener
    listener = QueueListener(
        log_queue,
        file_handler,
        console_handler,
        respect_handler_level=True
    )

    listener.start()

    return listener
