# """
# config.py — Data Ingestor configuration
# ========================================
# All values come from environment variables so the same Docker image
# works in any environment without rebuilding.

# TOKENS_CONFIG format (env var):
#     BTCUSDT:1m|ETHUSDT:5m|BTCUSDT:15m

# Precision rounding for OHLCV fields is handled inside
# BinanceHistoricalData (historical_candles.py) using the Binance
# exchange-info API, so we no longer need to fetch or store it here.
# """

# import os
# import logging

# logger = logging.getLogger(__name__)

# # ── Redis ──────────────────────────────────────────────────────────────────
# REDIS_HOST = os.getenv("REDIS_HOST", "redis-broker")
# REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# # ── Binance ────────────────────────────────────────────────────────────────
# BINANCE_API_KEY    = os.getenv("BINANCE_API_KEY",    "")
# BINANCE_SECRET_KEY = os.getenv("BINANCE_SECRET_KEY", "")

# # ── Stream settings ────────────────────────────────────────────────────────
# # BUFFER_MS: milliseconds to wait after candle boundary before REST fallback
# # fetches. Has no effect on the primary WebSocket path.
# # Increase if REST fallback candles show stale H/L/C values.
# BUFFER_MS = int(os.getenv("BUFFER_MS", "800"))


# # ── Pairs ──────────────────────────────────────────────────────────────────

# def get_pairs() -> list[tuple[str, str]]:
#     """
#     Parse TOKENS_CONFIG env variable into a list of (symbol, interval)
#     tuples ready for ``BinanceHistoricalData.start_live_stream()``.

#     Duplicates are silently removed.  Invalid entries are skipped with
#     a warning.

#     Returns
#     -------
#     list of (symbol, interval) e.g. [("BTCUSDT", "1m"), ("ETHUSDT", "5m")]
#     """
#     config_str = os.getenv("TOKENS_CONFIG", "BTCUSDT:15m")
#     pairs: list[tuple[str, str]] = []
#     seen:  set[tuple[str, str]]  = set()

#     for entry in config_str.split("|"):
#         entry = entry.strip()
#         if not entry:
#             continue
#         parts = entry.split(":")
#         if len(parts) < 2:
#             logger.warning("⚠️  Skipping invalid TOKENS_CONFIG entry: '%s'", entry)
#             continue
#         symbol   = parts[0].strip().upper()
#         interval = parts[1].strip()
#         key      = (symbol, interval)
#         if key not in seen:
#             pairs.append(key)
#             seen.add(key)

#     if not pairs:
#         logger.warning(
#             "⚠️  No valid pairs parsed from TOKENS_CONFIG='%s'. "
#             "Falling back to BTCUSDT:15m.",
#             config_str,
#         )
#         pairs = [("BTCUSDT", "15m")]

#     return pairs



"""
config.py — Data Ingestor configuration
========================================
All values sourced from environment variables.  Defaults are chosen to
be safe for production use with up to 100 pairs.

Hot-reload config file
----------------------
Set TOKENS_CONFIG_FILE to an absolute path of a JSON file:
    [["BTCUSDT", "1m"], ["ETHUSDT", "5m"]]

The config watcher polls this file every CONFIG_POLL_INTERVAL_S seconds.
Update the file and pairs are added/removed live without restarting.

If TOKENS_CONFIG_FILE is not set, falls back to the TOKENS_CONFIG
pipe-separated env var.
"""

import os
import logging

logger = logging.getLogger(__name__)

# Redis
REDIS_HOST = os.getenv("REDIS_HOST", "redis-broker")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# Binance
BINANCE_API_KEY    = os.getenv("BINANCE_API_KEY",    "")
BINANCE_SECRET_KEY = os.getenv("BINANCE_SECRET_KEY", "")

# Stream — REST fallback boundary wait, no effect on primary WS path
BUFFER_MS = int(os.getenv("BUFFER_MS", "800"))

# Hot-reload — path to JSON config file (optional)
TOKENS_CONFIG_FILE = os.getenv("TOKENS_CONFIG_FILE", "")

# How often config watcher polls for changes (seconds)
CONFIG_POLL_INTERVAL_S = int(os.getenv("CONFIG_POLL_INTERVAL_S", "30"))


def get_pairs() -> list:
    """
    Parse TOKENS_CONFIG env var into (symbol, interval) tuples.
    Format: BTCUSDT:1m|ETHUSDT:5m|BTCUSDT:15m
    """
    config_str = os.getenv("TOKENS_CONFIG", "BTCUSDT:15m")
    pairs = []
    seen  = set()

    for entry in config_str.split("|"):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split(":")
        if len(parts) < 2:
            logger.warning(f"Skipping invalid TOKENS_CONFIG entry: '{entry}'")
            continue
        symbol   = parts[0].strip().upper()
        interval = parts[1].strip()
        key      = (symbol, interval)
        if key not in seen:
            pairs.append(key)
            seen.add(key)

    if not pairs:
        logger.warning(
            f"No valid pairs parsed from TOKENS_CONFIG='{config_str}'. "
            "Falling back to BTCUSDT:15m."
        )
        pairs = [("BTCUSDT", "15m")]

    return pairs