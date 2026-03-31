"""
app.py — Exchange Gateway entry point
=======================================
Wires all components and runs the EG.

Startup sequence
-----------------
  1. Connect to Redis
  2. Initialise BinanceFutures client
  3. Refresh precision cache
  4. Ensure account is in one-way mode (not hedge mode)
  5. Load order map from Redis (crash recovery)
  6. Start UserDataStream (WebSocket)
  7. Start OrderRequestsListener (blocking — runs in main thread)

The UserDataStream runs in background threads.
The OrderRequestsListener blocks the main thread.
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
import time

import redis

import config
from exchange.binance_futures import BinanceFutures
from exchange.order_router import OrderRouter
from exchange.precision_cache import PrecisionCache
from listeners.order_requests_listener import OrderRequestsListener
from listeners.user_data_stream import UserDataStream

from logging_setup import configure_logging
configure_logging()
logger = logging.getLogger("eg.app")


class ExchangeGateway:

    def __init__(self):
        logger.info("=" * 60)
        logger.info("🚀 EXCHANGE GATEWAY — starting up")
        logger.info("=" * 60)

        # ── Redis ─────────────────────────────────────────────────────────────
        self._redis = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT,
            db=0, decode_responses=True, retry_on_timeout=True,
            socket_keepalive=True,
        )
        self._redis.ping()
        logger.info("✅ Redis connected: %s:%d", config.REDIS_HOST, config.REDIS_PORT)

        # ── Binance ───────────────────────────────────────────────────────────
        self._exchange = BinanceFutures(
            api_key    = config.BINANCE_API_KEY,
            secret_key = config.BINANCE_SECRET_KEY,
            base_url   = config.BINANCE_REST_BASE,
        )
        logger.info(
            "✅ Binance Futures client initialised (%s)",
            "TESTNET" if config.BINANCE_TESTNET else "MAINNET"
        )

        # ── Precision cache ───────────────────────────────────────────────────
        self._precision = PrecisionCache(self._exchange)
        self._precision.refresh()

        # ── One-way mode ──────────────────────────────────────────────────────
        try:
            self._exchange.set_hedge_mode(False)
            logger.info("✅ Account set to one-way mode")
        except Exception as exc:
            # Code -4059 = already in one-way mode
            logger.debug("set_hedge_mode: %s (may already be set)", exc)

        # ── Order router ──────────────────────────────────────────────────────
        self._router = OrderRouter(
            exchange       = self._exchange,
            redis_client   = self._redis,
            precision_cache= self._precision,
        )

        # ── User data stream ──────────────────────────────────────────────────
        self._uds = UserDataStream(
            exchange     = self._exchange,
            order_router = self._router,
            redis_client = self._redis,
        )

        # ── Order requests listener ───────────────────────────────────────────
        self._listener = OrderRequestsListener(
            redis_client = self._redis,
            order_router = self._router,
        )

        self._running = False

    def run(self) -> None:
        self._running = True

        # Graceful shutdown hooks
        signal.signal(signal.SIGTERM, lambda s, f: self.stop())
        signal.signal(signal.SIGINT,  lambda s, f: self.stop())

        # Start user data stream in background
        self._uds.start()

        # Start heartbeat
        threading.Thread(
            target=self._heartbeat_loop, daemon=True, name="heartbeat"
        ).start()

        logger.info("✅ Exchange Gateway running")

        # Main thread: blocks on order requests
        self._listener.run()

    def stop(self) -> None:
        if not self._running:
            return
        logger.info("🛑 Shutting down Exchange Gateway...")
        self._running = False
        self._uds.stop()
        logger.info("✅ Exchange Gateway stopped")
        sys.exit(0)

    def _heartbeat_loop(self) -> None:
        while self._running:
            try:
                self._redis.set(
                    "eg:heartbeat", "1",
                    ex=config.HEARTBEAT_TTL_S
                )
            except Exception as exc:
                logger.warning("EG heartbeat write failed: %s", exc)
            time.sleep(config.HEARTBEAT_INTERVAL_S)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from startup_checks import validate, EG_REQUIRED
    validate(EG_REQUIRED, "exchange-gateway")
    gw = ExchangeGateway()
    gw.run()