"""
engine/order_publisher.py
==========================
Publishes validated Signals to Redis for the portfolio-manager.

Output channels
---------------
  trading_signals:{SYMBOL}:{INTERVAL}
      Full Signal.to_dict() payload.
      Consumed by any service that wants the raw signal
      (portfolio-manager, monitoring, logging pipeline).

  strategy_orders:{STRATEGY_NAME}
      Same payload — gives the PM a per-strategy subscription
      so it can route signals to the correct strategy handler.

  strategy-engine:heartbeat
      Liveness key written every 5s with TTL=10s.
      PM watches this to detect strategy-engine outages.

Payload format
--------------
Both channels receive an identical JSON payload — the full
Signal.to_dict() output. No translation, no renaming.
The PM reads typed fields directly:

  {
    "strategy":               "EMA_CROSSOVER_V1",
    "symbol":                 "BTCUSDT",
    "interval":               "4h",
    "action":                 "BUY",           # "BUY" | "SELL" | "HOLD"
    "confidence":             1.0,
    "reason":                 "Golden Cross ...",
    "opposite_signal_closes": true,            # PM closes open SHORT first

    "sl_price":               69575.50,        # absolute SL price
    "sl_pct":                 2.1250,          # used to size position
    "tp_price":               72050.50,        # optional hard TP
    "tp_pct":                 2.1250,

    "trailing":               true,
    "trail_type":             "atr",
    "trail_atr_mult":         3.5,
    "trail_atr_period":       14,
    "trail_fixed_pct":        null,

    "partial_exit":           true,
    "partial_at_r":           1.0,
    "partial_close_pct":      0.5,

    "signal_id":              "a3f7c2e1...",   # dedup key
    "produced_at":            "2026-03-05T08:00:00.123+00:00",
    "candle_open_time":       "2026-03-05T04:00:00+00:00",
    "extras":                 { ... }          # debug info, PM ignores
  }
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone

import redis

from engine.base_strategy import Signal

logger = logging.getLogger(__name__)

_HEARTBEAT_KEY = "strategy-engine:heartbeat"
_HEARTBEAT_TTL = 10   # seconds


class OrderPublisher:
    """
    Thread-safe Redis publisher for validated signals.

    Both output channels receive the same Signal.to_dict() payload so the
    portfolio-manager always has the complete, typed signal regardless of
    which channel it subscribes to.

    Reconnects transparently on ConnectionError — same self-healing pattern
    as the data-ingestor.
    """

    def __init__(self, host: str, port: int):
        self._host = host
        self._port = port
        self._lock = threading.Lock()
        self._client = self._connect_blocking()

        # counters
        self._published = 0
        self._errors    = 0

    # ── public API ───────────────────────────────────────────────────────────

    def publish_signal(self, signal: Signal) -> bool:
        """
        Publish a validated Signal to both Redis channels.

        Channels
        --------
        trading_signals:{SYMBOL}:{INTERVAL}   — all consumers
        strategy_orders:{STRATEGY}            — portfolio-manager per-strategy

        Returns True on success, False on failure.
        """
        try:
            payload     = json.dumps(signal.to_dict())
            sig_channel = f"trading_signals:{signal.symbol}:{signal.interval}"
            ord_channel = f"strategy_orders:{signal.strategy}"

            self._publish(sig_channel, payload)
            self._publish(ord_channel, payload)

            with self._lock:
                self._published += 1

            logger.info(
                "📤 Published | %s → [%s] [%s] | %s conf=%.2f sl_pct=%s osc=%s",
                signal.action,
                sig_channel, ord_channel,
                signal.strategy,
                signal.confidence,
                signal.sl_pct,
                signal.opposite_signal_closes,
            )
            return True

        except Exception as exc:
            with self._lock:
                self._errors += 1
            logger.error("❌ Publish failed: %s", exc, exc_info=True)
            return False

    def heartbeat(self) -> None:
        """Write heartbeat key. Called every 5s by background thread in app.py."""
        try:
            self._set_ex(
                _HEARTBEAT_KEY,
                datetime.now(timezone.utc).isoformat(),
                _HEARTBEAT_TTL,
            )
        except Exception as exc:
            logger.warning("Heartbeat write failed: %s", exc)

    def stats(self) -> dict:
        with self._lock:
            return {
                "published": self._published,
                "errors":    self._errors,
            }

    # ── private helpers ───────────────────────────────────────────────────────

    def _publish(self, channel: str, payload: str) -> None:
        """Publish with up to 3 reconnect attempts on ConnectionError."""
        for attempt in range(1, 4):
            try:
                with self._lock:
                    self._client.publish(channel, payload)
                return
            except redis.ConnectionError:
                logger.warning(
                    "Redis disconnected (attempt %d/3) — reconnecting…", attempt
                )
                with self._lock:
                    self._client = self._connect_blocking()
        raise redis.ConnectionError(
            "Redis publish failed after 3 reconnect attempts"
        )

    def _set_ex(self, key: str, value: str, ex: int) -> None:
        """SET with expiry, reconnecting once on failure."""
        try:
            with self._lock:
                self._client.set(key, value, ex=ex)
        except redis.ConnectionError:
            with self._lock:
                self._client = self._connect_blocking()
            with self._lock:
                self._client.set(key, value, ex=ex)

    def _connect_blocking(self) -> redis.Redis:
        """Block until Redis is reachable. Retries every 3s."""
        while True:
            try:
                r = redis.Redis(
                    host                   = self._host,
                    port                   = self._port,
                    db                     = 0,
                    decode_responses       = True,
                    socket_timeout         = 5,
                    socket_connect_timeout = 5,
                )
                r.ping()
                logger.info("✅ Redis connected at %s:%d", self._host, self._port)
                return r
            except Exception as exc:
                logger.warning("Redis not ready (%s) — retrying in 3s…", exc)
                time.sleep(3)