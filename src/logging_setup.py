"""Uniform logging configuration for all entry points."""

from __future__ import annotations

import logging
import time

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


class _UtcFormatter(logging.Formatter):
    """Formatter that renders timestamps in UTC (not local time)."""

    converter = time.gmtime


def configure_logging(level: str = "INFO") -> None:
    """Configure root logging once; safe to call repeatedly."""
    root = logging.getLogger()
    handler: logging.Handler
    if root.handlers:
        handler = root.handlers[0]
    else:
        handler = logging.StreamHandler()
        root.addHandler(handler)
    handler.setFormatter(_UtcFormatter(LOG_FORMAT))
    root.setLevel(level.upper())
