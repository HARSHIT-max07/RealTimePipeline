import logging
from logging.handlers import RotatingFileHandler
import os


def get_logger(name):
    """
    Creates and returns a logger.
    Each module (producer, consumer, spark) gets its own log file.
    Log files automatically rotate when they reach 1 MB.
    """

    # Create logs folder if it doesn't exist
    if not os.path.exists("logs"):
        os.makedirs("logs")

    logger = logging.getLogger(name)

    # Prevent duplicate log messages
    if logger.hasHandlers():
        return logger

    logger.setLevel(logging.INFO)

    # Rotating log file (1 MB max, keep last 5 backups)
    file_handler = RotatingFileHandler(
        f"logs/{name}.log",
        maxBytes=1024 * 1024,   # 1 MB
        backupCount=5,
        encoding="utf-8"
    )

    file_handler.setLevel(logging.INFO)

    # Console output
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)

    # Log format
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    file_handler.setFormatter(formatter)
    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger