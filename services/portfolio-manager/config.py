"""
config.py — Portfolio Manager configuration
=============================================

Two separate config vars as required:

  SYMBOL_CONFIG           Exchange / trading parameters per symbol.
                          Leverage, min notional, price precision.
                          Has nothing to do with strategies.

  STRATEGY_SYMBOL_CONFIG  Per-strategy, per-(symbol, interval) behaviour.
                          Controls trading mode, risk, enabled flag.
                          References symbols that must exist in SYMBOL_CONFIG.
"""

import os

# ── Redis ─────────────────────────────────────────────────────────────────────

REDIS_HOST = os.getenv("REDIS_HOST", "redis-broker")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

# ── Capital ───────────────────────────────────────────────────────────────────

# Total starting capital in USDT. On startup the PM fetches the real
# balance from the EG and overwrites this if the exchange balance differs.
INITIAL_CAPITAL = float(os.getenv("INITIAL_CAPITAL", 10000.0))

# Fraction of total capital allocated per strategy.
# Must sum to ≤ 1.0. Remainder is kept as reserve.
STRATEGY_CAPITAL_ALLOCATION: dict[str, float] = {
    "EMA_CROSSOVER_V1": float(os.getenv("ALLOC_EMA_CROSSOVER_V1", 0.40)),
    # "ML_MODEL_V1":    float(os.getenv("ALLOC_ML_MODEL_V1",    0.30)),
    "_reserve":         float(os.getenv("ALLOC_RESERVE",          0.10)),
}

# ── Symbol config ─────────────────────────────────────────────────────────────
# Exchange / market-microstructure parameters per symbol.
# These are NOT strategy-specific — they apply to any strategy trading that
# symbol and describe how the exchange handles that market.
#
# leverage          Futures leverage to set before opening a position.
# min_notional_usdt Minimum order value in USDT (Binance rejects below this).
# price_precision   Decimal places for prices.
# qty_precision     Decimal places for quantities.
# tick_size         Minimum price movement.
# step_size         Minimum quantity increment.
# ─────────────────────────────────────────────────────────────────────────────
SYMBOL_CONFIG: dict[str, dict] = {
    "BTCUSDT": {
        "leverage":           int(os.getenv("LEV_BTCUSDT",    10)),
        "min_notional_usdt":  float(os.getenv("MIN_NOT_BTCUSDT", 100.0)),
        "price_precision":    int(os.getenv("PP_BTCUSDT",     1)),
        "qty_precision":      int(os.getenv("QP_BTCUSDT",     3)),
        "tick_size":          float(os.getenv("TICK_BTCUSDT",  0.1)),
        "step_size":          float(os.getenv("STEP_BTCUSDT",  0.001)),
    },
    "ETHUSDT": {
        "leverage":           int(os.getenv("LEV_ETHUSDT",    10)),
        "min_notional_usdt":  float(os.getenv("MIN_NOT_ETHUSDT", 20.0)),
        "price_precision":    int(os.getenv("PP_ETHUSDT",     2)),
        "qty_precision":      int(os.getenv("QP_ETHUSDT",     3)),
        "tick_size":          float(os.getenv("TICK_ETHUSDT",  0.01)),
        "step_size":          float(os.getenv("STEP_ETHUSDT",  0.001)),
    },
}

# ── Strategy-symbol config ────────────────────────────────────────────────────
# Per-strategy, per-(symbol, interval) trading behaviour.
# Completely separate from SYMBOL_CONFIG.
#
# mode          BOTH        — open longs and shorts, flip on opposite signal
#               LONG_ONLY   — only open longs, close on opposite signal
#               SHORT_ONLY  — only open shorts, close on opposite signal
#
# risk_pct      Percentage of this strategy's capital bucket to risk per
#               trade (used for position sizing via sl_pct from signal).
#               e.g. 1.0 = risk 1% of strategy capital per trade.
#
# max_positions Max simultaneous open positions for this strategy+symbol+interval.
#               Almost always 1 for trend-following.
#
# enabled       Quick on/off without removing the entry.
# ─────────────────────────────────────────────────────────────────────────────
STRATEGY_SYMBOL_CONFIG: dict[str, dict[tuple, dict]] = {
    "EMA_CROSSOVER_V1": {
        ("BTCUSDT", "4h"): {
            "mode":          os.getenv("MODE_EMA_BTC_4H",  "BOTH"),
            "risk_pct":      float(os.getenv("RISK_EMA_BTC_4H",  1.0)),
            "max_positions": int(os.getenv("MAXPOS_EMA_BTC_4H",  1)),
            "enabled":       os.getenv("EN_EMA_BTC_4H", "true").lower() == "true",
        },
        ("ETHUSDT", "4h"): {
            "mode":          os.getenv("MODE_EMA_ETH_4H",  "LONG_ONLY"),
            "risk_pct":      float(os.getenv("RISK_EMA_ETH_4H",  1.0)),
            "max_positions": int(os.getenv("MAXPOS_EMA_ETH_4H",  1)),
            "enabled":       os.getenv("EN_EMA_ETH_4H", "true").lower() == "true",
        },
    },
    # "ML_MODEL_V1": {
    #     ("BTCUSDT", "1h"): {
    #         "mode":          "BOTH",
    #         "risk_pct":      0.5,
    #         "max_positions": 1,
    #         "enabled":       True,
    #     },
    # },
}

# ── Circuit breakers ──────────────────────────────────────────────────────────

MAX_CONSECUTIVE_LOSSES  = int(os.getenv("MAX_CONSECUTIVE_LOSSES",   3))
COOLDOWN_PERIOD_MINUTES = int(os.getenv("COOLDOWN_PERIOD_MINUTES",  60))
MAX_DAILY_DRAWDOWN_PCT  = float(os.getenv("MAX_DAILY_DRAWDOWN_PCT",  5.0))
MAX_OVERALL_DRAWDOWN_PCT= float(os.getenv("MAX_OVERALL_DRAWDOWN_PCT",20.0))
EMERGENCY_STOP          = os.getenv("EMERGENCY_STOP", "false").lower() == "true"

# ── Operational timeouts ──────────────────────────────────────────────────────

# Seconds PM waits for EG to confirm an order before cancelling.
ORDER_CONFIRM_TIMEOUT_S = int(os.getenv("ORDER_CONFIRM_TIMEOUT_S", 15))

# Seconds between full reconciliation cycles with EG.
RECONCILE_INTERVAL_S    = int(os.getenv("RECONCILE_INTERVAL_S",    60))

# Seconds between PM heartbeat writes.
HEARTBEAT_INTERVAL_S    = int(os.getenv("HEARTBEAT_INTERVAL_S",     5))
HEARTBEAT_TTL_S         = int(os.getenv("HEARTBEAT_TTL_S",         10))

# Binance Futures commission rate (maker/taker, in percent).
COMMISSION_PCT          = float(os.getenv("COMMISSION_PCT",         0.04))

# ── Testnet ───────────────────────────────────────────────────────────────────

TESTNET = os.getenv("BINANCE_TESTNET", "true").lower() == "true"