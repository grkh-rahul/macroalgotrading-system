"""
core/alerting.py
=================
Centralised alerting for critical events.

Publishes structured JSON to Redis channel: alerts
Downstream consumers (Telegram bot, PagerDuty bridge, monitoring dashboard)
subscribe to this channel.

Alert levels
-------------
  CRITICAL    Requires immediate human attention (no stop loss, liquidation)
  WARNING     Abnormal but not immediately dangerous (circuit breaker trip)
  INFO        Notable operational events (reconcile drift, large PnL)

Usage
-----
  alerter = Alerter(redis_client)
  alerter.critical("EMERGENCY_CLOSE_FAILED", "Live long with no SL on BTCUSDT",
                   session_id="sess_abc", symbol="BTCUSDT")
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Optional

import redis

logger = logging.getLogger(__name__)

_CHANNEL = "alerts"


class Alerter:

    def __init__(self, redis_client: redis.Redis, service: str = "unknown"):
        self._redis   = redis_client
        self._service = service

    def critical(self, alert_type: str, message: str, **kwargs) -> None:
        self._send("CRITICAL", alert_type, message, **kwargs)

    def warning(self, alert_type: str, message: str, **kwargs) -> None:
        self._send("WARNING", alert_type, message, **kwargs)

    def info(self, alert_type: str, message: str, **kwargs) -> None:
        self._send("INFO", alert_type, message, **kwargs)

    def _send(self, level: str, alert_type: str,
              message: str, **kwargs) -> None:
        payload = {
            "level":      level,
            "type":       alert_type,
            "message":    message,
            "service":    self._service,
            "timestamp":  datetime.now(timezone.utc).isoformat(),
            **kwargs,
        }
        try:
            self._redis.publish(_CHANNEL, json.dumps(payload))
            log_fn = logger.critical if level == "CRITICAL" else logger.warning
            log_fn("🚨 ALERT [%s] %s: %s", level, alert_type, message)
        except Exception as exc:
            logger.error("Failed to publish alert: %s", exc)