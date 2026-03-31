"""
Strategy Engine — Macro Algo Trading System
============================================
Plugin-based strategy execution engine.

Architecture
------------
                Redis candle_data:*
                        │
                        ▼
              ┌─────────────────────┐
              │   Candle Router     │  ← Redis pub/sub listener thread
              └────────┬────────────┘
                       │  append to buffer
                       ▼
              ┌─────────────────────┐
              │   CandleBuffer      │  ← one per (symbol, interval)
              │   (rolling window)  │
              └────────┬────────────┘
                       │  build DataFrame
                       ▼
              ┌─────────────────────┐
              │   FeatureEngine     │  ← union of all strategy INDICATORS
              │   (cached)          │  ← computed once per candle per pair
              └────────┬────────────┘
                       │  inject indicators
                       ▼
              ┌─────────────────────────────────────┐
              │         ThreadPoolExecutor           │
              │                                     │
              │  EMAStrategy.on_candle()   ──────┐  │
              │  MLStrategy.on_candle()    ──────┤  │  parallel per strategy
              │  RSIStrategy.on_candle()   ──────┘  │
              └────────┬────────────────────────────┘
                       │  Signal | None
                       ▼
              ┌─────────────────────┐
              │   SignalValidator   │  ← dedup, cooldown, confidence
              └────────┬────────────┘
                       │  valid Signal
                       ▼
              ┌─────────────────────┐
              │   OrderPublisher    │  → trading_signals:{SYM}:{TF}
              │                     │  → strategy_orders:{STRATEGY}
              └─────────────────────┘

Parallelism model
-----------------
One candle arriving on BTCUSDT:1m that has N strategies subscribed will
dispatch N on_candle() calls simultaneously via the executor.  Feature
computation happens ONCE for all of them (cache hit after first strategy).

Strategies on DIFFERENT pairs are also parallel — two candles arriving
at the same time (e.g. BTCUSDT:1m and ETHUSDT:1m at the minute boundary)
are processed in separate executor futures concurrently.
"""

from __future__ import annotations

import json
import logging
import os
import signal as _signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, Future
from datetime import datetime, timezone
from typing import Optional

import redis

from config import (
    REDIS_HOST, REDIS_PORT,
    STRATEGIES_DIR,
    HOT_RELOAD_INTERVAL_S,
    EXECUTOR_WORKERS,
    BUFFER_MAX_SIZE,
)
from engine.candle_buffer   import BufferRegistry
from engine.feature_engine  import FeatureEngine
from engine.strategy_registry import StrategyRegistry
from engine.signal_validator  import SignalValidator
from engine.order_publisher   import OrderPublisher
from engine.base_strategy     import Signal


# ── Logging ─────────────────────────────────────────────────────────────────

class _JsonFormatter(logging.Formatter):
    SERVICE = "strategy-engine"

    def format(self, record: logging.LogRecord) -> str:
        doc = {
            "ts":      datetime.utcnow().isoformat(timespec="milliseconds") + "Z",
            "level":   record.levelname,
            "service": self.SERVICE,
            "msg":     record.getMessage(),
        }
        if record.exc_info:
            doc["exc"] = self.formatException(record.exc_info)
        if hasattr(record, "pair"):
            doc["pair"] = record.pair
        if hasattr(record, "strategy"):
            doc["strategy"] = record.strategy
        return json.dumps(doc, ensure_ascii=False)


def _setup_logging():
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(_JsonFormatter())
    root.handlers = [h]


_setup_logging()
logger = logging.getLogger(__name__)


# ── Candle processor ─────────────────────────────────────────────────────────

class CandleProcessor:
    """
    Orchestrates the full pipeline for one incoming candle.

    Called from the Redis listener thread but dispatches strategy
    execution to the shared ThreadPoolExecutor — the listener thread
    never blocks on strategy computation.
    """

    def __init__(
        self,
        buffers   : BufferRegistry,
        features  : FeatureEngine,
        registry  : StrategyRegistry,
        validator : SignalValidator,
        publisher : OrderPublisher,
        executor  : ThreadPoolExecutor,
    ):
        self._buffers   = buffers
        self._features  = features
        self._registry  = registry
        self._validator = validator
        self._publisher = publisher
        self._executor  = executor

        # health counters
        self._lock             = threading.Lock()
        self._candles_received = 0
        self._signals_produced = 0
        self._errors           = 0

    def on_candle(self, symbol: str, interval: str, candle: dict) -> None:
        """
        Entry point — called by Redis listener for every closed candle.
        Returns immediately after submitting work to executor.
        """
        pair_key = f"{symbol}_{interval}"

        # 1. Buffer the candle
        buf = self._buffers.get_or_create(symbol, interval, BUFFER_MAX_SIZE)
        buf.append(candle)

        with self._lock:
            self._candles_received += 1

        # 2. Get strategies for this pair
        strategies = self._registry.get_strategies_for_pair(symbol, interval)
        if not strategies:
            return

        # 3. Check if any strategy has enough data yet
        max_lookback = self._registry.max_lookback_for_pair(symbol, interval)
        if not buf.ready(max_lookback):
            logger.debug(
                "Buffer warming [%s %s]: %d/%d",
                symbol, interval, buf.size, max_lookback,
            )
            return

        # 4. Build DataFrame once — shared across all strategies this candle
        df_raw = buf.to_dataframe()

        # 5. Compute union of all indicator requirements in one pass
        required_indicators = self._registry.required_indicators_for_pair(symbol, interval)
        try:
            df_features = self._features.calculate(df_raw, required_indicators)
            latest_all  = self._features.latest_values(df_features, required_indicators)
        except Exception as exc:
            logger.error(
                "Feature computation failed [%s %s]: %s",
                symbol, interval, exc, exc_info=True,
            )
            with self._lock:
                self._errors += 1
            return

        # 6. Dispatch each strategy to executor in parallel
        futures: list[Future] = []
        for strategy in strategies:
            # Slice only the indicators this strategy declared
            strategy_indicators = {
                k: latest_all[k]
                for k in strategy.INDICATORS
                if k in latest_all
            }
            future = self._executor.submit(
                self._run_strategy,
                strategy, symbol, interval, candle,
                strategy_indicators, df_features,
            )
            futures.append(future)

        # 7. Attach result callback to each future
        for future in futures:
            future.add_done_callback(self._on_future_done)

    def _run_strategy(
        self,
        strategy   ,
        symbol     : str,
        interval   : str,
        candle     : dict,
        indicators : dict,
        df_features,
    ) -> Optional[Signal]:
        """Runs inside the executor thread pool."""
        try:
            raw_signal = strategy.on_candle(
                symbol     = symbol,
                interval   = interval,
                candle     = candle,
                indicators = indicators,
                candle_df  = df_features,
            )

            if raw_signal is None:
                return None

            # Fill in symbol/interval if strategy forgot to
            if not raw_signal.symbol:
                raw_signal.symbol   = symbol
            if not raw_signal.interval:
                raw_signal.interval = interval

            # Validate
            validated = self._validator.validate(
                raw_signal,
                min_confidence = strategy.MIN_CONFIDENCE,
                cooldown_s     = strategy.COOLDOWN_S,
            )

            if validated is None:
                return None

            # Publish
            self._publisher.publish_signal(validated)
            return validated

        except Exception as exc:
            logger.error(
                "Strategy execution error [%s %s %s]: %s",
                strategy.NAME, symbol, interval, exc, exc_info=True,
            )
            with self._lock:
                self._errors += 1
            return None

    def _on_future_done(self, future: Future) -> None:
        try:
            result = future.result()
            if result is not None:
                with self._lock:
                    self._signals_produced += 1
        except Exception as exc:
            logger.error("Future result error: %s", exc)
            with self._lock:
                self._errors += 1

    def stats(self) -> dict:
        with self._lock:
            return {
                "candles_received": self._candles_received,
                "signals_produced": self._signals_produced,
                "errors":           self._errors,
            }


# ── Redis listener ───────────────────────────────────────────────────────────

class RedisListener:
    """
    Subscribes to ``candle_data:*`` pattern and routes messages to
    ``CandleProcessor.on_candle()``.

    Reconnects automatically on connection loss.
    """

    def __init__(
        self,
        host      : str,
        port      : int,
        processor : CandleProcessor,
        stop_event: threading.Event,
    ):
        self._host       = host
        self._port       = port
        self._processor  = processor
        self._stop_event = stop_event

    def run(self) -> None:
        """Main listen loop — runs in a dedicated thread."""
        while not self._stop_event.is_set():
            try:
                r      = self._connect_blocking()
                pubsub = r.pubsub()
                pubsub.psubscribe("candle_data:*")
                logger.info("📡 Subscribed to candle_data:*")

                for message in pubsub.listen():
                    if self._stop_event.is_set():
                        break

                    if message["type"] not in ("message", "pmessage"):
                        continue

                    try:
                        self._route(message)
                    except Exception as exc:
                        logger.error("Message routing error: %s", exc)

            except redis.ConnectionError as exc:
                if self._stop_event.is_set():
                    break
                logger.warning("Redis connection lost (%s) — reconnecting in 3s…", exc)
                time.sleep(3)
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.error("Redis listener error: %s", exc, exc_info=True)
                time.sleep(3)

        logger.info("Redis listener stopped.")

    def _route(self, message: dict) -> None:
        data = json.loads(message["data"])

        symbol   = data.get("symbol")
        interval = data.get("timeframe") or data.get("interval")

        if not symbol or not interval:
            logger.warning("Candle missing symbol/interval: %s", list(data.keys()))
            return

        self._processor.on_candle(symbol, interval, data)

    def _connect_blocking(self) -> redis.Redis:
        while not self._stop_event.is_set():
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


# ── Background threads ───────────────────────────────────────────────────────

def run_heartbeat(publisher: OrderPublisher, stop_event: threading.Event):
    logger.info("💓 Heartbeat thread started.")
    while not stop_event.is_set():
        publisher.heartbeat()
        stop_event.wait(timeout=5.0)
    logger.info("💓 Heartbeat thread stopped.")


def run_hot_reload(
    registry   : StrategyRegistry,
    stop_event : threading.Event,
    interval_s : int,
):
    logger.info("🔄 Hot-reload watcher started (poll=%ds).", interval_s)
    while not stop_event.is_set():
        stop_event.wait(timeout=interval_s)
        if stop_event.is_set():
            break
        try:
            changed = registry.reload_if_changed()
            if changed:
                logger.info(
                    "🔄 Strategies reloaded: %d active",
                    len(registry.all_strategies()),
                )
        except Exception as exc:
            logger.error("Hot-reload error: %s", exc)
    logger.info("🔄 Hot-reload watcher stopped.")


def run_health_monitor(
    processor  : CandleProcessor,
    registry   : StrategyRegistry,
    validator  : SignalValidator,
    publisher  : OrderPublisher,
    buffers    : BufferRegistry,
    stop_event : threading.Event,
    interval_s : int = 60,
):
    logger.info("📈 Health monitor started.")
    while not stop_event.is_set():
        stop_event.wait(timeout=interval_s)
        if stop_event.is_set():
            break
        try:
            proc_s  = processor.stats()
            val_s   = validator.stats()
            pub_s   = publisher.stats()
            buf_s   = buffers.stats()
            reg_s   = registry.stats()

            logger.info(
                "Health | strategies=%d candles=%d signals=%d "
                "validated=%d errors=%d pub_errors=%d",
                reg_s["total_strategies"],
                proc_s["candles_received"],
                proc_s["signals_produced"],
                val_s["accepted"],
                proc_s["errors"],
                pub_s["errors"],
            )

            # Per-strategy signal summary
            for s in reg_s["strategies"]:
                logger.info(
                    "  Strategy: %s | pairs=%s | lookback=%d | indicators=%d",
                    s["name"], s["pairs"], s["lookback"], s["indicators"],
                )

            # Per-buffer status
            for pair_key, bstat in buf_s.items():
                logger.info(
                    "  Buffer [%s]: size=%d received=%d last=%s",
                    pair_key, bstat["size"], bstat["total_received"],
                    bstat["last_candle_at"] or "never",
                )

        except Exception as exc:
            logger.error("Health monitor error: %s", exc)

    logger.info("📈 Health monitor stopped.")


# ── Graceful shutdown ────────────────────────────────────────────────────────

class GracefulShutdown:

    def __init__(
        self,
        executor   : ThreadPoolExecutor,
        stop_event : threading.Event,
    ):
        self._executor   = executor
        self._stop_event = stop_event
        self._triggered  = False

    def register_signals(self):
        _signal.signal(_signal.SIGINT,  self._handler)
        _signal.signal(_signal.SIGTERM, self._handler)

    def _handler(self, signum, frame):
        if self._triggered:
            return
        self._triggered = True
        sig_name = _signal.Signals(signum).name
        logger.info("%s received — initiating graceful shutdown…", sig_name)
        threading.Thread(target=self._shutdown, daemon=True).start()

    def _shutdown(self):
        # 1. Stop all loops
        self._stop_event.set()

        # 2. Drain in-flight strategy executions
        logger.info("⏳ Draining executor…")
        self._executor.shutdown(wait=True, cancel_futures=False)

        logger.info("✅ Strategy engine stopped cleanly.")
        os._exit(0)


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    logger.info("🚀 Strategy Engine starting…")
    logger.info("=" * 55)

    # ── Components ────────────────────────────────────────────────────────
    stop_event = threading.Event()
    executor   = ThreadPoolExecutor(
        max_workers      = EXECUTOR_WORKERS,
        thread_name_prefix = "StrategyWorker",
    )

    buffers   = BufferRegistry()
    features  = FeatureEngine()
    registry  = StrategyRegistry(STRATEGIES_DIR)
    validator = SignalValidator()
    publisher = OrderPublisher(REDIS_HOST, REDIS_PORT)

    # ── Load strategies ────────────────────────────────────────────────────
    n = registry.load_all()
    if n == 0:
        logger.warning("⚠️  No strategies loaded — engine will receive candles but produce no signals.")
    else:
        logger.info("✅ %d strategy/ies loaded:", n)
        for s in registry.all_strategies():
            logger.info("   %s", s)

    # ── Processor ─────────────────────────────────────────────────────────
    processor = CandleProcessor(
        buffers   = buffers,
        features  = features,
        registry  = registry,
        validator = validator,
        publisher = publisher,
        executor  = executor,
    )

    # ── Graceful shutdown ──────────────────────────────────────────────────
    shutdown = GracefulShutdown(executor, stop_event)
    shutdown.register_signals()

    # ── Redis listener thread ──────────────────────────────────────────────
    listener = RedisListener(REDIS_HOST, REDIS_PORT, processor, stop_event)
    listener_thread = threading.Thread(
        target = listener.run,
        name   = "RedisListener",
        daemon = True,
    )
    listener_thread.start()

    # ── Daemon threads ─────────────────────────────────────────────────────
    daemon_threads = [
        threading.Thread(
            target = run_heartbeat,
            args   = (publisher, stop_event),
            name   = "Heartbeat",
            daemon = True,
        ),
        threading.Thread(
            target = run_hot_reload,
            args   = (registry, stop_event, HOT_RELOAD_INTERVAL_S),
            name   = "HotReload",
            daemon = True,
        ),
        threading.Thread(
            target = run_health_monitor,
            args   = (processor, registry, validator, publisher, buffers, stop_event),
            name   = "HealthMonitor",
            daemon = True,
        ),
    ]
    for t in daemon_threads:
        t.start()

    logger.info("✅ Strategy Engine fully operational.")
    logger.info("=" * 55)

    # ── Main thread keep-alive ─────────────────────────────────────────────
    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=1.0)
    except KeyboardInterrupt:
        shutdown._handler(_signal.SIGINT, None)


if __name__ == "__main__":
    main()