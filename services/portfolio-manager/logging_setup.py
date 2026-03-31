"""
logging_setup.py
=================
Configures structured JSON logging for production.

In development (LOG_FORMAT=text), uses human-readable format.
In production (LOG_FORMAT=json, the default), every log line is a JSON
object queryable by tools like Datadog, Loki, or CloudWatch.

JSON fields on every line
--------------------------
  timestamp   ISO 8601 UTC
  level       DEBUG / INFO / WARNING / ERROR / CRITICAL
  service     Set from LOG_SERVICE env var
  logger      Python logger name (e.g. "pm.app", "eg.exchange.order_router")
  message     The log message
  + any extra fields passed via extra={} in the log call

Usage
-----
  from logging_setup import configure_logging
  configure_logging()
  logger = logging.getLogger("pm.app")
  logger.info("Order sent", extra={"session_id": "sess_abc", "symbol": "BTCUSDT"})
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone


_SERVICE = os.getenv("LOG_SERVICE", "trading-system")
_LEVEL   = os.getenv("LOG_LEVEL",   "INFO").upper()
_FORMAT  = os.getenv("LOG_FORMAT",  "json").lower()


class _JsonFormatter(logging.Formatter):
    """Formats log records as single-line JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level":     record.levelname,
            "service":   _SERVICE,
            "logger":    record.name,
            "message":   record.getMessage(),
        }

        # Include any extra fields passed via extra={}
        skip = {
            "args", "created", "exc_info", "exc_text", "filename",
            "funcName", "levelname", "levelno", "lineno", "message",
            "module", "msecs", "msg", "name", "pathname", "process",
            "processName", "relativeCreated", "stack_info", "thread",
            "threadName",
        }
        for k, v in record.__dict__.items():
            if k not in skip:
                try:
                    json.dumps(v)   # only include JSON-serialisable values
                    payload[k] = v
                except (TypeError, ValueError):
                    payload[k] = str(v)

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, ensure_ascii=False)


class _TextFormatter(logging.Formatter):
    fmt = "%(asctime)s [%(name)s] %(levelname)s — %(message)s"
    datefmt = "%Y-%m-%dT%H:%M:%S"

    def __init__(self):
        super().__init__(fmt=self.fmt, datefmt=self.datefmt)


def configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    if _FORMAT == "json":
        handler.setFormatter(_JsonFormatter())
    else:
        handler.setFormatter(_TextFormatter())

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(getattr(logging, _LEVEL, logging.INFO))

    # Quieten noisy third-party loggers
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("websocket").setLevel(logging.WARNING)
    logging.getLogger("redis").setLevel(logging.WARNING)