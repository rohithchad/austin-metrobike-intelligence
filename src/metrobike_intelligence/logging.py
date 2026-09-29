"""Consistent structured logging for all application services."""

import logging
import os

from pythonjsonlogger.json import JsonFormatter


def configure_logging() -> None:
    """Configure the root logger once using JSON records suitable for containers."""
    handler = logging.StreamHandler()
    handler.setFormatter(
        JsonFormatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
