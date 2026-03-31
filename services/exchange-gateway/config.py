"""
config.py — Exchange Gateway configuration
===========================================
The EG owns all Binance credentials and API configuration.
The PM never sees API keys.
"""

import os

# ── Redis ─────────────────────────────────────────────────────────────────────
REDIS_HOST = os.getenv("REDIS_HOST", "redis-broker")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

# ── Binance ───────────────────────────────────────────────────────────────────
BINANCE_API_KEY    = os.getenv("BINANCE_API_KEY",    "")
BINANCE_SECRET_KEY = os.getenv("BINANCE_SECRET_KEY", "")
BINANCE_TESTNET    = os.getenv("BINANCE_TESTNET", "true").lower() == "true"

# REST base URLs
BINANCE_FUTURES_MAINNET_URL = "https://fapi.binance.com"
BINANCE_FUTURES_TESTNET_URL = "https://testnet.binancefuture.com"

BINANCE_REST_BASE = (
    BINANCE_FUTURES_TESTNET_URL if BINANCE_TESTNET
    else BINANCE_FUTURES_MAINNET_URL
)

# WebSocket stream URLs
BINANCE_WS_MAINNET = "wss://fstream.binance.com"
BINANCE_WS_TESTNET = "wss://stream.binancefuture.com"

BINANCE_WS_BASE = (
    BINANCE_WS_TESTNET if BINANCE_TESTNET else BINANCE_WS_MAINNET
)

# ── Operational ───────────────────────────────────────────────────────────────

# How many times to retry a Binance REST call before giving up
MAX_API_RETRIES = int(os.getenv("MAX_API_RETRIES", 3))

# Seconds between retry attempts
RETRY_DELAY_S = float(os.getenv("RETRY_DELAY_S", 1.0))

# Seconds to wait for a market order fill before declaring it stuck
ORDER_FILL_TIMEOUT_S = int(os.getenv("ORDER_FILL_TIMEOUT_S", 30))

# Seconds between user data stream keep-alive pings (Binance requires < 60min)
LISTEN_KEY_REFRESH_S = int(os.getenv("LISTEN_KEY_REFRESH_S", 1800))

# Heartbeat
HEARTBEAT_INTERVAL_S = int(os.getenv("HEARTBEAT_INTERVAL_S", 5))
HEARTBEAT_TTL_S      = int(os.getenv("HEARTBEAT_TTL_S",      10))

# ── Reconciliation ────────────────────────────────────────────────────────────
# How many seconds EG keeps a session_id → exchange_order_id mapping
# after the position is closed (for late-arriving reconcile requests).
ORDER_MAP_TTL_S = int(os.getenv("ORDER_MAP_TTL_S", 3600))