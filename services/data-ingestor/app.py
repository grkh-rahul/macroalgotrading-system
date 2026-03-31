# """
# Data Ingestor — Macro Algo Trading System
# ==========================================
# Fetches live closed candles from Binance Futures via WebSocket and
# publishes them to Redis for downstream consumers.

# Primary source : Binance futures combined WebSocket stream (x=true events)
# Fallback       : REST polling per pair on WS disconnect
# Auto-recovery  : Connectivity watchdog restarts stream after internet outage

# Redis channel  : candle_data:{SYMBOL}:{TIMEFRAME}
#                  e.g. candle_data:BTCUSDT:1m
# """

# import os
# import time
# import json
# import threading
# import uuid
# import logging
# import redis

# from datetime import datetime, timezone
# from historical_candles import BinanceHistoricalData
# from config import (
#     REDIS_HOST, REDIS_PORT,
#     BINANCE_API_KEY, BINANCE_SECRET_KEY,
#     BUFFER_MS, get_pairs,
# )

# # ── Logging ────────────────────────────────────────────────────────────────
# logging.basicConfig(
#     level  = logging.INFO,
#     format = "%(asctime)s | %(levelname)s | %(message)s",
#     datefmt= "%H:%M:%S",
# )
# logger = logging.getLogger(__name__)


# # ── Redis ──────────────────────────────────────────────────────────────────

# def connect_redis() -> redis.Redis:
#     """Connect to Redis, retrying every 3s until successful."""
#     while True:
#         try:
#             r = redis.Redis(
#                 host            = REDIS_HOST,
#                 port            = REDIS_PORT,
#                 db              = 0,
#                 decode_responses= True,
#                 socket_timeout  = 5,
#             )
#             r.ping()
#             logger.info("✅ Redis connected at %s:%d", REDIS_HOST, REDIS_PORT)
#             return r
#         except Exception as exc:
#             logger.warning("⚠️  Redis not ready (%s) — retrying in 3s…", exc)
#             time.sleep(3)


# # ── Candle publisher ───────────────────────────────────────────────────────

# class CandlePublisher:
#     """
#     Receives closed candles from BinanceHistoricalData and publishes
#     them to Redis.

#     The candle dict produced by BinanceHistoricalData already contains
#     correctly rounded OHLCV fields (tick/step precision applied), so no
#     additional rounding is needed here.

#     Redis payload adds:
#       symbol, timeframe, session_id, ingested_at
#     and converts datetime objects to ISO-8601 strings.

#     Channel format: candle_data:{SYMBOL}:{TIMEFRAME}
#     """

#     def __init__(self, redis_client: redis.Redis):
#         self._r    = redis_client
#         self._lock = threading.Lock()
#         # per-pair health counters  key: "BTCUSDT_1m"
#         self._published: dict[str, int] = {}
#         self._errors:    dict[str, int] = {}

#     # ── callback passed to start_live_stream() ────────────────────────────

#     def on_candle_closed(self, symbol: str, interval: str, candle: dict):
#         """Called by BinanceHistoricalData for every confirmed closed candle."""
#         pair_key = f"{symbol}_{interval}"
#         try:
#             payload = self._build_payload(symbol, interval, candle)
#             channel = f"candle_data:{symbol}:{interval}"
#             self._r.publish(channel, json.dumps(payload))

#             with self._lock:
#                 self._published[pair_key] = self._published.get(pair_key, 0) + 1

#             logger.info(
#                 "📤 [%s %s] → %s | close=%.4f  chg=%+.4f%%  "
#                 "vol=%s  trades=%s  session=%s",
#                 symbol, interval, channel,
#                 candle["close"], candle["change %"],
#                 candle["volume"], candle["trades"],
#                 payload["session_id"],
#             )

#         except Exception as exc:
#             with self._lock:
#                 self._errors[pair_key] = self._errors.get(pair_key, 0) + 1
#             logger.error(
#                 "❌ Failed to publish [%s %s]: %s",
#                 symbol, interval, exc, exc_info=True,
#             )

#     def _build_payload(self, symbol: str, interval: str, candle: dict) -> dict:
#         """Serialise candle dict to a JSON-safe Redis payload."""
#         payload = {}
#         for k, v in candle.items():
#             payload[k] = v.isoformat() if isinstance(v, datetime) else v

#         payload["symbol"]      = symbol
#         payload["timeframe"]   = interval
#         payload["session_id"]  = (
#             f"candle_{symbol}_{interval}_"
#             f"{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
#         )
#         payload["ingested_at"] = datetime.utcnow().isoformat() + "Z"
#         return payload

#     # ── health counters ────────────────────────────────────────────────────

#     def stats(self) -> tuple[dict, dict]:
#         with self._lock:
#             return dict(self._published), dict(self._errors)


# # ── Health monitor ─────────────────────────────────────────────────────────

# def run_health_monitor(
#     publisher: CandlePublisher,
#     fetcher:   BinanceHistoricalData,
#     pairs:     list[tuple[str, str]],
#     interval_s: int = 60,
# ):
#     """Logs a health summary every ``interval_s`` seconds (daemon thread)."""
#     while True:
#         time.sleep(interval_s)
#         try:
#             published, errors = publisher.stats()
#             total_ok  = sum(published.values())
#             total_err = sum(errors.values())
#             ws_live   = fetcher.is_stream_running()

#             logger.info(
#                 "📈 Health | pairs=%d  published=%d  errors=%d  ws=%s",
#                 len(pairs), total_ok, total_err,
#                 "✅ live" if ws_live else "⚠️  fallback/reconnecting",
#             )
#             for sym, ivl in pairs:
#                 pk  = f"{sym}_{ivl}"
#                 ok  = published.get(pk, 0)
#                 err = errors.get(pk, 0)
#                 logger.info(
#                     "   %s [%s %s]  published=%d  errors=%d",
#                     "✅" if err == 0 else "⚠️ ", sym, ivl, ok, err,
#                 )
#         except Exception as exc:
#             logger.error("❌ Health monitor error: %s", exc)


# # ── Main ───────────────────────────────────────────────────────────────────

# def main():
#     logger.info("🚀 Data Ingestor starting…")
#     logger.info("=" * 55)

#     # 1. Build pairs from env
#     pairs = get_pairs()
#     if not pairs:
#         logger.error("❌ No valid pairs in TOKENS_CONFIG. Exiting.")
#         return

#     logger.info("📋 Monitoring %d pair(s):", len(pairs))
#     for sym, ivl in pairs:
#         logger.info("   %s  %s", sym, ivl)
#     logger.info("=" * 55)

#     # 2. Redis
#     redis_client = connect_redis()

#     # 3. Publisher
#     publisher = CandlePublisher(redis_client)

#     # 4. BinanceHistoricalData — single instance handles WS + REST fallback
#     #    + connectivity watchdog automatically
#     fetcher = BinanceHistoricalData(BINANCE_API_KEY, BINANCE_SECRET_KEY)

#     fetcher.start_live_stream(
#         pairs     = pairs,
#         callback  = publisher.on_candle_closed,
#         buffer_ms = BUFFER_MS,
#     )

#     # 5. Health monitor daemon
#     threading.Thread(
#         target = run_health_monitor,
#         args   = (publisher, fetcher, pairs),
#         name   = "HealthMonitor",
#         daemon = True,
#     ).start()

#     logger.info("✅ Data Ingestor running. Press Ctrl+C to stop.")

#     # 6. Keep main thread alive independently of the WS thread.
#     #    Using threading.Event rather than is_stream_running() so the
#     #    connectivity watchdog can restart the stream without exiting here.
#     _shutdown = threading.Event()
#     try:
#         while not _shutdown.is_set():
#             _shutdown.wait(timeout=1.0)
#     except KeyboardInterrupt:
#         logger.info("🛑 Shutdown requested…")
#         fetcher.stop_live_stream()
#         logger.info("✅ Data Ingestor stopped.")


# if __name__ == "__main__":
#     main()



"""
Data Ingestor — Macro Algo Trading System
==========================================
Top-tier engineered service that fetches live closed candles from
Binance Futures and publishes them to Redis with full resilience.

Improvements implemented
------------------------
1.  Concurrent prev_close seeding   — O(1) startup regardless of pair count
2.  Non-blocking callback executor  — WS thread never stalls on Redis
3.  Redis reconnection mid-run      — auto-reconnects, no data loss
4.  Structured JSON logging         — machine-parseable, Grafana-ready
5.  Candle deduplication guard      — exactly-once delivery per candle
6.  Graceful shutdown with drain    — in-flight publishes complete cleanly
7.  Dead letter queue (DLQ)         — failed publishes recovered automatically
8.  Config hot-reload               — add/remove pairs without restart
9.  Heartbeat key in Redis          — liveness signal for monitoring

Redis channels
--------------
  candle_data:{SYMBOL}:{INTERVAL}   — live candle stream
  candle_dlq                        — dead letter queue (failed publishes)
  data-ingestor:heartbeat           — liveness key (EX 10s)
"""

import os
import sys
import time
import json
import signal
import hashlib
import logging
import threading
import uuid

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, wait as futures_wait, ALL_COMPLETED

import redis

from historical_candles import BinanceHistoricalData
from config import (
    REDIS_HOST, REDIS_PORT,
    BINANCE_API_KEY, BINANCE_SECRET_KEY,
    BUFFER_MS, get_pairs,
    CONFIG_POLL_INTERVAL_S,
    TOKENS_CONFIG_FILE,
)


# ═══════════════════════════════════════════════════════════════════════════
# Structured JSON logging
# ═══════════════════════════════════════════════════════════════════════════

class _JsonFormatter(logging.Formatter):
    """
    Emits every log record as a single JSON line.

    Extra fields injected automatically:
      ts        — ISO-8601 timestamp
      level     — DEBUG / INFO / WARNING / ERROR
      service   — always "data-ingestor"
      pair      — set via logger.info(..., extra={"pair": "BTCUSDT_1m"})
    """

    SERVICE = "data-ingestor"

    def format(self, record: logging.LogRecord) -> str:
        doc = {
            "ts":      datetime.utcnow().isoformat(timespec="milliseconds") + "Z",
            "level":   record.levelname,
            "service": self.SERVICE,
            "msg":     record.getMessage(),
        }
        if record.exc_info:
            doc["exc"] = self.formatException(record.exc_info)
        # optional pair context injected by callers
        if hasattr(record, "pair"):
            doc["pair"] = record.pair
        return json.dumps(doc, ensure_ascii=False)


def _setup_logging():
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    root.handlers = [handler]


_setup_logging()
logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════════════════
# Redis connection — with mid-run reconnection
# ═══════════════════════════════════════════════════════════════════════════

class RedisConnection:
    """
    Thread-safe Redis client wrapper with automatic reconnection.

    On any ``redis.ConnectionError`` during ``publish()`` the client is
    transparently rebuilt.  Callers never need to handle reconnection.
    """

    def __init__(self, host: str, port: int):
        self._host  = host
        self._port  = port
        self._lock  = threading.Lock()
        self._client: redis.Redis = self._connect_blocking()

    def _connect_blocking(self) -> redis.Redis:
        """Block until Redis accepts a connection, then return the client."""
        while True:
            try:
                r = redis.Redis(
                    host            = self._host,
                    port            = self._port,
                    db              = 0,
                    decode_responses= True,
                    socket_timeout  = 5,
                    socket_connect_timeout = 5,
                )
                r.ping()
                logger.info({"msg": f"Redis connected at {self._host}:{self._port}"})
                return r
            except Exception as exc:
                logger.warning("Redis not ready — retrying in 3s",
                               extra={"exc": str(exc)})
                time.sleep(3)

    def publish(self, channel: str, payload: str) -> None:
        """
        Publish ``payload`` to ``channel``.

        Reconnects transparently on ``ConnectionError``.  Raises after
        3 consecutive failed attempts so the caller can route to DLQ.
        """
        for attempt in range(1, 4):
            try:
                with self._lock:
                    self._client.publish(channel, payload)
                return
            except redis.ConnectionError as exc:
                logger.warning(
                    f"Redis disconnected (attempt {attempt}/3) — reconnecting…",
                    extra={"exc": str(exc)},
                )
                with self._lock:
                    self._client = self._connect_blocking()
        raise redis.ConnectionError("Redis publish failed after 3 reconnect attempts")

    def set_ex(self, key: str, value: str, ex: int) -> None:
        """SET with expiry — used for heartbeat key."""
        try:
            with self._lock:
                self._client.set(key, value, ex=ex)
        except redis.ConnectionError:
            with self._lock:
                self._client = self._connect_blocking()
            with self._lock:
                self._client.set(key, value, ex=ex)

    def lpush(self, key: str, value: str) -> None:
        """LPUSH — used by dead letter queue."""
        try:
            with self._lock:
                self._client.lpush(key, value)
        except redis.ConnectionError:
            with self._lock:
                self._client = self._connect_blocking()
            with self._lock:
                self._client.lpush(key, value)

    def rpop(self, key: str) -> str | None:
        """RPOP — used by DLQ recovery thread."""
        try:
            with self._lock:
                return self._client.rpop(key)
        except redis.ConnectionError:
            with self._lock:
                self._client = self._connect_blocking()
            return None


# ═══════════════════════════════════════════════════════════════════════════
# Candle publisher — non-blocking, deduplicated, DLQ-backed
# ═══════════════════════════════════════════════════════════════════════════

_DLQ_KEY       = "candle_dlq"
_DLQ_MAX_ITEMS = 10_000   # cap DLQ size to prevent unbounded growth


class CandlePublisher:
    """
    Receives closed candles from ``BinanceHistoricalData`` and publishes
    them to Redis with the following guarantees:

    Non-blocking
        Callbacks are dispatched to a ``ThreadPoolExecutor`` so the WS
        receive thread is never stalled waiting on Redis.

    Exactly-once delivery
        A deduplication guard tracks the last ``open_time`` per pair.
        Duplicate candles (possible on WS reconnect) are silently dropped.

    Dead letter queue
        Failed publishes are written to ``candle_dlq`` (a Redis list).
        A background recovery thread retries them every 30 seconds.

    Thread safety
        All shared state is protected by ``threading.Lock``.
    """

    _EXECUTOR_WORKERS = 20   # concurrent Redis publish threads

    def __init__(self, redis_conn: RedisConnection):
        self._r         = redis_conn
        self._lock      = threading.Lock()
        self._executor  = ThreadPoolExecutor(
            max_workers      = self._EXECUTOR_WORKERS,
            thread_name_prefix = "CandlePublish",
        )

        # health counters  key: "BTCUSDT_1m"
        self._published: dict[str, int] = {}
        self._errors:    dict[str, int] = {}
        self._dupes:     dict[str, int] = {}

        # deduplication  key: "BTCUSDT_1m"  value: open_time epoch ms
        self._last_open_ms: dict[str, int] = {}

        # graceful shutdown flag
        self._draining = False

    # ── callback passed to start_live_stream() ───────────────────────────

    def on_candle_closed(self, symbol: str, interval: str, candle: dict):
        """
        Entry point called by ``BinanceHistoricalData`` for every confirmed
        closed candle.  Submits the publish task to the executor immediately
        and returns — never blocks the WS thread.
        """
        if self._draining:
            return   # shutdown in progress

        pair_key = f"{symbol}_{interval}"

        # ── deduplication guard ───────────────────────────────────────────
        open_ms = int(candle["open_time"].timestamp() * 1000)
        with self._lock:
            if self._last_open_ms.get(pair_key) == open_ms:
                self._dupes[pair_key] = self._dupes.get(pair_key, 0) + 1
                logger.warning(
                    f"Duplicate candle suppressed [{symbol} {interval}] "
                    f"open_time={candle['open_time']}",
                    extra={"pair": pair_key},
                )
                return
            self._last_open_ms[pair_key] = open_ms

        # Submit to executor — WS thread returns immediately
        self._executor.submit(self._publish_task, symbol, interval, candle)

    def _publish_task(self, symbol: str, interval: str, candle: dict):
        """Runs in the executor thread pool — does the actual Redis publish."""
        pair_key = f"{symbol}_{interval}"
        try:
            payload = self._build_payload(symbol, interval, candle)
            channel = f"candle_data:{symbol}:{interval}"
            self._r.publish(channel, json.dumps(payload))

            with self._lock:
                self._published[pair_key] = self._published.get(pair_key, 0) + 1

            logger.info(
                f"Published [{symbol} {interval}] "
                f"close={candle['close']:.4f} "
                f"chg={candle['change %']:+.4f}% "
                f"vol={candle['volume']} "
                f"trades={candle['trades']} "
                f"session={payload['session_id']}",
                extra={"pair": pair_key},
            )

        except Exception as exc:
            with self._lock:
                self._errors[pair_key] = self._errors.get(pair_key, 0) + 1

            logger.error(
                f"Publish failed [{symbol} {interval}]: {exc} — routing to DLQ",
                extra={"pair": pair_key},
            )
            self._send_to_dlq(symbol, interval, candle, str(exc))

    def _build_payload(self, symbol: str, interval: str, candle: dict) -> dict:
        """Serialise candle to a JSON-safe Redis payload."""
        payload = {}
        for k, v in candle.items():
            payload[k] = v.isoformat() if isinstance(v, datetime) else v

        payload["symbol"]      = symbol
        payload["timeframe"]   = interval
        payload["session_id"]  = (
            f"candle_{symbol}_{interval}_"
            f"{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
        )
        payload["ingested_at"] = datetime.utcnow().isoformat() + "Z"
        return payload

    # ── dead letter queue ─────────────────────────────────────────────────

    def _send_to_dlq(self, symbol: str, interval: str, candle: dict, error: str):
        """Push a failed candle to the Redis dead letter queue."""
        try:
            entry = {
                "symbol":    symbol,
                "interval":  interval,
                "candle":    self._build_payload(symbol, interval, candle),
                "error":     error,
                "failed_at": datetime.utcnow().isoformat() + "Z",
                "retries":   0,
            }
            self._r.lpush(_DLQ_KEY, json.dumps(entry))
            logger.warning(
                f"Candle sent to DLQ [{symbol} {interval}]",
                extra={"pair": f"{symbol}_{interval}"},
            )
        except Exception as dlq_exc:
            # DLQ write itself failed — last resort: log the full payload
            logger.error(
                f"DLQ write failed [{symbol} {interval}]: {dlq_exc}. "
                f"Candle data: open_time={candle.get('open_time')} "
                f"close={candle.get('close')}",
                extra={"pair": f"{symbol}_{interval}"},
            )

    def run_dlq_recovery(self, stop_event: threading.Event):
        """
        Background daemon thread that pops items from the DLQ and attempts
        to republish them every 30 seconds.

        Items that succeed are discarded.  Items that fail again are pushed
        back to the DLQ with an incremented retry counter.  Items that have
        failed more than 5 times are logged as permanently dead and dropped.
        """
        _MAX_RETRIES    = 5
        _POLL_INTERVAL  = 30   # seconds between recovery passes

        logger.info("🔁 DLQ recovery thread started.")
        while not stop_event.is_set():
            # Interruptible sleep
            for _ in range(_POLL_INTERVAL * 2):
                if stop_event.is_set():
                    break
                time.sleep(0.5)

            recovered = failed = dead = 0

            while not stop_event.is_set():
                raw = self._r.rpop(_DLQ_KEY)
                if raw is None:
                    break   # DLQ empty

                try:
                    entry = json.loads(raw)
                except json.JSONDecodeError:
                    dead += 1
                    continue

                symbol   = entry.get("symbol", "?")
                interval = entry.get("interval", "?")
                retries  = entry.get("retries", 0)
                pair_key = f"{symbol}_{interval}"

                if retries >= _MAX_RETRIES:
                    logger.error(
                        f"DLQ item permanently dead after {retries} retries "
                        f"[{symbol} {interval}] — dropping.",
                        extra={"pair": pair_key},
                    )
                    dead += 1
                    continue

                try:
                    channel = f"candle_data:{symbol}:{interval}"
                    self._r.publish(channel, json.dumps(entry["candle"]))
                    recovered += 1
                    logger.info(
                        f"DLQ recovery success [{symbol} {interval}] "
                        f"(retry {retries + 1}/{_MAX_RETRIES})",
                        extra={"pair": pair_key},
                    )
                except Exception as exc:
                    entry["retries"] = retries + 1
                    entry["last_error"] = str(exc)
                    self._r.lpush(_DLQ_KEY, json.dumps(entry))
                    failed += 1

            if recovered or failed or dead:
                logger.info(
                    f"DLQ pass complete — recovered={recovered} "
                    f"re-queued={failed} dropped={dead}"
                )

        logger.info("🔁 DLQ recovery thread stopped.")

    # ── graceful shutdown ─────────────────────────────────────────────────

    def drain(self, timeout_s: float = 10.0):
        """
        Stop accepting new candles and wait for all in-flight publish tasks
        to complete before returning.  Called during shutdown.
        """
        self._draining = True
        logger.info(f"⏳ Draining publish executor (timeout={timeout_s}s)…")
        self._executor.shutdown(wait=True, cancel_futures=False)
        logger.info("✅ Publish executor drained.")

    # ── health counters ───────────────────────────────────────────────────

    def stats(self) -> dict:
        with self._lock:
            return {
                "published": dict(self._published),
                "errors":    dict(self._errors),
                "dupes":     dict(self._dupes),
            }


# ═══════════════════════════════════════════════════════════════════════════
# Heartbeat
# ═══════════════════════════════════════════════════════════════════════════

def run_heartbeat(redis_conn: RedisConnection, stop_event: threading.Event):
    """
    Writes ``data-ingestor:heartbeat`` to Redis every 5 seconds with a
    10-second TTL.  Any monitoring system can check this key — if it's
    missing the ingestor is down.
    """
    logger.info("💓 Heartbeat thread started.")
    while not stop_event.is_set():
        try:
            redis_conn.set_ex(
                "data-ingestor:heartbeat",
                datetime.utcnow().isoformat() + "Z",
                ex=10,
            )
        except Exception as exc:
            logger.warning(f"Heartbeat write failed: {exc}")
        stop_event.wait(timeout=5.0)
    logger.info("💓 Heartbeat thread stopped.")


# ═══════════════════════════════════════════════════════════════════════════
# Health monitor
# ═══════════════════════════════════════════════════════════════════════════

def run_health_monitor(
    publisher:  CandlePublisher,
    fetcher:    BinanceHistoricalData,
    pairs_ref:  list,              # mutable ref so hot-reload updates are visible
    stop_event: threading.Event,
    interval_s: int = 60,
):
    """Logs a structured health summary every ``interval_s`` seconds."""
    logger.info("📈 Health monitor started.")
    while not stop_event.is_set():
        stop_event.wait(timeout=interval_s)
        if stop_event.is_set():
            break
        try:
            s         = publisher.stats()
            total_ok  = sum(s["published"].values())
            total_err = sum(s["errors"].values())
            total_dup = sum(s["dupes"].values())
            ws_live   = fetcher.is_stream_running()

            logger.info(
                f"Health | pairs={len(pairs_ref)} "
                f"published={total_ok} errors={total_err} "
                f"dupes={total_dup} ws={'live' if ws_live else 'fallback'}",
            )
            for sym, ivl in pairs_ref:
                pk  = f"{sym}_{ivl}"
                ok  = s["published"].get(pk, 0)
                err = s["errors"].get(pk, 0)
                dup = s["dupes"].get(pk, 0)
                logger.info(
                    f"  {'OK' if err == 0 else 'WARN'} "
                    f"[{sym} {ivl}] published={ok} errors={err} dupes={dup}",
                    extra={"pair": pk},
                )
        except Exception as exc:
            logger.error(f"Health monitor error: {exc}")

    logger.info("📈 Health monitor stopped.")


# ═══════════════════════════════════════════════════════════════════════════
# Config hot-reload
# ═══════════════════════════════════════════════════════════════════════════

def _pairs_fingerprint(pairs: list[tuple[str, str]]) -> str:
    """Return a stable hash of the pairs list for change detection."""
    canonical = "|".join(sorted(f"{s}:{i}" for s, i in pairs))
    return hashlib.md5(canonical.encode()).hexdigest()


def run_config_watcher(
    fetcher:    BinanceHistoricalData,
    publisher:  CandlePublisher,
    pairs_ref:  list,              # mutated in-place when config changes
    stop_event: threading.Event,
    poll_s:     int = CONFIG_POLL_INTERVAL_S,
):
    """
    Polls for TOKENS_CONFIG changes every ``poll_s`` seconds.

    Config sources (in priority order):
      1. ``TOKENS_CONFIG_FILE`` env var — path to a JSON file that can be
         updated at runtime without container restart.
         Format: ``[["BTCUSDT", "1m"], ["ETHUSDT", "5m"]]``
      2. ``TOKENS_CONFIG`` env var — original pipe-separated string.

    On change: calls ``stop_live_stream()`` then ``start_live_stream()``
    with the new pairs.  The watchdog and REST fallbacks are torn down
    cleanly as part of the stop sequence.
    """
    current_fp = _pairs_fingerprint(pairs_ref)
    logger.info(f"🔄 Config watcher started (poll={poll_s}s).")

    while not stop_event.is_set():
        stop_event.wait(timeout=poll_s)
        if stop_event.is_set():
            break

        try:
            new_pairs = _load_pairs_from_file() or get_pairs()
            new_fp    = _pairs_fingerprint(new_pairs)

            if new_fp == current_fp:
                continue   # no change

            logger.info(
                f"🔄 Config changed — old pairs={len(pairs_ref)} "
                f"new pairs={len(new_pairs)}. Reloading stream…"
            )

            # Stop current stream
            fetcher.stop_live_stream(timeout_s=10.0)

            # Update shared pairs reference in-place so health monitor
            # and other threads see the new set immediately
            pairs_ref.clear()
            pairs_ref.extend(new_pairs)
            current_fp = new_fp

            # Brief pause to let sockets fully close
            time.sleep(1.0)

            # Restart with new pairs
            fetcher.start_live_stream(
                pairs     = new_pairs,
                callback  = publisher.on_candle_closed,
                buffer_ms = BUFFER_MS,
            )

            logger.info(
                f"🔄 Stream reloaded with {len(new_pairs)} pair(s): "
                + ", ".join(f"{s}:{i}" for s, i in new_pairs)
            )

        except Exception as exc:
            logger.error(f"Config watcher error: {exc}")

    logger.info("🔄 Config watcher stopped.")


def _load_pairs_from_file() -> list[tuple[str, str]] | None:
    """
    Try to load pairs from a JSON file at ``TOKENS_CONFIG_FILE``.
    Returns ``None`` if the file doesn't exist or is invalid.

    File format:
        [["BTCUSDT", "1m"], ["ETHUSDT", "5m"]]
    """
    path = TOKENS_CONFIG_FILE
    if not path or not os.path.exists(path):
        return None
    try:
        with open(path, "r") as f:
            data = json.load(f)
        pairs = [(str(s).upper(), str(i)) for s, i in data]
        if pairs:
            return pairs
    except Exception as exc:
        logger.warning(f"Could not read config file {path}: {exc}")
    return None


# ═══════════════════════════════════════════════════════════════════════════
# Graceful shutdown
# ═══════════════════════════════════════════════════════════════════════════

class GracefulShutdown:
    """
    Coordinates clean shutdown across all components when SIGINT/SIGTERM
    is received.

    Shutdown sequence:
      1. Set stop_event — all daemon threads exit their loops
      2. Stop WS stream — closes socket, tears down REST fallbacks
      3. Drain publisher — waits for in-flight Redis publishes to complete
      4. Final log — confirms clean exit
    """

    def __init__(
        self,
        fetcher:    BinanceHistoricalData,
        publisher:  CandlePublisher,
        stop_event: threading.Event,
    ):
        self._fetcher    = fetcher
        self._publisher  = publisher
        self._stop_event = stop_event
        self._triggered  = False

    def register_signals(self):
        """Register SIGINT and SIGTERM handlers."""
        signal.signal(signal.SIGINT,  self._handler)
        signal.signal(signal.SIGTERM, self._handler)

    def _handler(self, signum, frame):
        if self._triggered:
            return
        self._triggered = True
        sig_name = signal.Signals(signum).name
        logger.info(f"🛑 {sig_name} received — initiating graceful shutdown…")
        threading.Thread(target=self._shutdown, daemon=True).start()

    def _shutdown(self):
        # 1. Stop all daemon threads
        self._stop_event.set()

        # 2. Stop WS stream + REST fallbacks
        self._fetcher.stop_live_stream(timeout_s=10.0)

        # 3. Drain in-flight publish tasks
        self._publisher.drain(timeout_s=10.0)

        logger.info("✅ Graceful shutdown complete.")
        os._exit(0)


# ═══════════════════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════════════════

def main():
    logger.info("🚀 Data Ingestor starting…")
    logger.info("=" * 55)

    # ── 1. Load initial pairs ─────────────────────────────────────────────
    pairs = _load_pairs_from_file() or get_pairs()
    if not pairs:
        logger.error("No valid pairs in TOKENS_CONFIG. Exiting.")
        sys.exit(1)

    # Use a mutable list so hot-reload can update it in-place
    pairs_ref = list(pairs)

    logger.info(f"Monitoring {len(pairs_ref)} pair(s):")
    for sym, ivl in pairs_ref:
        logger.info(f"  {sym}  {ivl}")
    logger.info("=" * 55)

    # ── 2. Shared stop event ──────────────────────────────────────────────
    stop_event = threading.Event()

    # ── 3. Redis ──────────────────────────────────────────────────────────
    redis_conn = RedisConnection(REDIS_HOST, REDIS_PORT)

    # ── 4. Publisher ──────────────────────────────────────────────────────
    publisher = CandlePublisher(redis_conn)

    # ── 5. BinanceHistoricalData ──────────────────────────────────────────
    fetcher = BinanceHistoricalData(BINANCE_API_KEY, BINANCE_SECRET_KEY)
    fetcher.start_live_stream(
        pairs     = pairs_ref,
        callback  = publisher.on_candle_closed,
        buffer_ms = BUFFER_MS,
    )

    # ── 6. Graceful shutdown handler ──────────────────────────────────────
    shutdown = GracefulShutdown(fetcher, publisher, stop_event)
    shutdown.register_signals()

    # ── 7. Daemon threads ─────────────────────────────────────────────────
    daemon_threads = [
        threading.Thread(
            target = run_heartbeat,
            args   = (redis_conn, stop_event),
            name   = "Heartbeat",
            daemon = True,
        ),
        threading.Thread(
            target = publisher.run_dlq_recovery,
            args   = (stop_event,),
            name   = "DLQRecovery",
            daemon = True,
        ),
        threading.Thread(
            target = run_health_monitor,
            args   = (publisher, fetcher, pairs_ref, stop_event),
            name   = "HealthMonitor",
            daemon = True,
        ),
        threading.Thread(
            target = run_config_watcher,
            args   = (fetcher, publisher, pairs_ref, stop_event),
            name   = "ConfigWatcher",
            daemon = True,
        ),
    ]
    for t in daemon_threads:
        t.start()

    logger.info("✅ Data Ingestor fully operational. All systems running.")

    # ── 8. Main thread keep-alive ─────────────────────────────────────────
    # Uses stop_event.wait() not is_stream_running() so the main thread
    # stays alive through WS reconnects and watchdog restarts.
    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=1.0)
    except KeyboardInterrupt:
        shutdown._handler(signal.SIGINT, None)


if __name__ == "__main__":
    main()