"""
startup_checks.py
==================
Fail-fast validation of required environment variables and connectivity.
Import and call validate() as the very first thing in app.py __main__.

Both PM and EG have their own required vars list.
"""

from __future__ import annotations

import logging
import os
import sys

logger = logging.getLogger(__name__)


def validate(required_vars: list[str], service_name: str) -> None:
    """
    Check all required_vars are set and non-empty.
    Exits the process immediately with a clear error if any are missing.
    """
    missing = [v for v in required_vars if not os.getenv(v, "").strip()]
    if missing:
        logger.critical(
            "🚨 %s cannot start — missing required environment variables:\n  %s\n"
            "Set these in your .env file or docker-compose environment block.",
            service_name,
            "\n  ".join(missing)
        )
        sys.exit(1)
    logger.info("✅ Environment validation passed for %s", service_name)


# ── Required vars per service ─────────────────────────────────────────────────

PM_REQUIRED = [
    "REDIS_HOST",
    "INITIAL_CAPITAL",
]

EG_REQUIRED = [
    "REDIS_HOST",
    "BINANCE_API_KEY",
    "BINANCE_SECRET_KEY",
]