"""
config.py — Strategy Engine configuration
==========================================
All values from environment variables.

Executor sizing
---------------
EXECUTOR_WORKERS controls how many strategy on_candle() calls run in
parallel.  Rule of thumb: (max strategies per pair) × (number of pairs)
with a minimum of 10.  For 5 strategies × 10 pairs → 50 workers.
For 100 pairs × 3 strategies → 300 workers. Default 32 is safe for most
setups; increase if you see executor queue build-up in logs.
"""

import os

# ── Redis ──────────────────────────────────────────────────────────────────
REDIS_HOST = os.getenv("REDIS_HOST", "redis-broker")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# ── Strategy discovery ─────────────────────────────────────────────────────
STRATEGIES_DIR = os.getenv("STRATEGIES_DIR", "/app/strategies")

# Hot-reload: how often to check for changed/new strategy files (seconds)
HOT_RELOAD_INTERVAL_S = int(os.getenv("HOT_RELOAD_INTERVAL_S", "30"))

# ── Execution ─────────────────────────────────────────────────────────────
# Worker threads for parallel strategy execution
EXECUTOR_WORKERS = int(os.getenv("EXECUTOR_WORKERS", "32"))

# ── Candle buffer ──────────────────────────────────────────────────────────
# Maximum candles stored per (symbol, interval) pair
# Set to >= max LOOKBACK across all strategies + some headroom
BUFFER_MAX_SIZE = int(os.getenv("BUFFER_MAX_SIZE", "500"))

# ── Model directory ────────────────────────────────────────────────────────
MODEL_DIR = os.getenv("MODEL_DIR", "/trained_models")