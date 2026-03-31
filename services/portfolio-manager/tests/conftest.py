"""
tests/conftest.py
==================
Shared fixtures used across all PM test modules.

fakeredis provides a fully functional in-memory Redis so we can test
persistence logic (load_from_redis / _persist) without a real server.
"""

import sys
import os

# Make PM source importable when running from portfolio-manager/
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
import fakeredis

from core.position import Position, PositionSide, PositionStatus


# ── Redis ─────────────────────────────────────────────────────────────────────

@pytest.fixture
def redis_client():
    """Fresh in-memory Redis for each test."""
    return fakeredis.FakeRedis(decode_responses=True)


# ── Positions ─────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_position():
    """A freshly created LONG position in CAPITAL_BLOCKED state."""
    return Position(
        strategy          = "EMA_CROSSOVER_V1",
        symbol            = "BTCUSDT",
        interval          = "4h",
        side              = PositionSide.LONG,
        requested_qty     = 0.01,
        initial_sl_price  = 29000.0,
        current_sl_price  = 29000.0,
        sl_pct            = 2.0,
        capital_blocked_usdt = 300.0,
        trailing          = True,
        trail_type        = "atr",
        trail_atr_mult    = 3.0,
        trail_atr_period  = 14,
        partial_exit      = True,
        partial_at_r      = 1.0,
        partial_close_pct = 0.5,
    )


@pytest.fixture
def short_position():
    """A freshly created SHORT position."""
    return Position(
        strategy          = "EMA_CROSSOVER_V1",
        symbol            = "BTCUSDT",
        interval          = "4h",
        side              = PositionSide.SHORT,
        requested_qty     = 0.01,
        initial_sl_price  = 31000.0,
        current_sl_price  = 31000.0,
        sl_pct            = 2.0,
        capital_blocked_usdt = 300.0,
        trailing          = True,
        trail_type        = "atr",
        trail_atr_mult    = 3.0,
        trail_atr_period  = 14,
    )


@pytest.fixture
def filled_position(sample_position):
    """LONG position that has been fully filled."""
    sample_position.mark_order_sent("req_001")
    sample_position.mark_accepted("exchange_001")
    sample_position.mark_filled(0.01, 30000.0)
    return sample_position


@pytest.fixture
def filled_short(short_position):
    """SHORT position that has been fully filled."""
    short_position.mark_order_sent("req_002")
    short_position.mark_accepted("exchange_002")
    short_position.mark_filled(0.01, 30000.0)
    return short_position


# ── Signal data ───────────────────────────────────────────────────────────────

@pytest.fixture
def buy_signal():
    """Standard BUY signal from strategy-engine."""
    from datetime import datetime, timezone
    return {
        "signal_id":               "sig_001",
        "strategy":                "EMA_CROSSOVER_V1",
        "symbol":                  "BTCUSDT",
        "interval":                "4h",
        "action":                  "BUY",
        "sl_pct":                  2.0,
        "trailing":                True,
        "trail_type":              "atr",
        "trail_atr_mult":          3.0,
        "trail_atr_period":        14,
        "partial_exit":            True,
        "partial_at_r":            1.0,
        "partial_close_pct":       0.5,
        "opposite_signal_closes":  True,
        "produced_at":             datetime.now(timezone.utc).isoformat(),
    }


@pytest.fixture
def sell_signal():
    """Standard SELL signal."""
    from datetime import datetime, timezone
    return {
        "signal_id":               "sig_002",
        "strategy":                "EMA_CROSSOVER_V1",
        "symbol":                  "BTCUSDT",
        "interval":                "4h",
        "action":                  "SELL",
        "sl_pct":                  2.0,
        "trailing":                True,
        "trail_type":              "atr",
        "trail_atr_mult":          3.0,
        "trail_atr_period":        14,
        "opposite_signal_closes":  True,
        "produced_at":             datetime.now(timezone.utc).isoformat(),
    }


# ── Config mocks ──────────────────────────────────────────────────────────────

MOCK_SYMBOL_CONFIG = {
    "BTCUSDT": {
        "leverage":           10,
        "min_notional_usdt":  100.0,
        "price_precision":    1,
        "qty_precision":      3,
        "tick_size":          0.1,
        "step_size":          0.001,
    },
    "ETHUSDT": {
        "leverage":           10,
        "min_notional_usdt":  20.0,
        "price_precision":    2,
        "qty_precision":      3,
        "tick_size":          0.01,
        "step_size":          0.001,
    },
}

MOCK_STRATEGY_SYMBOL_CONFIG = {
    "EMA_CROSSOVER_V1": {
        ("BTCUSDT", "4h"): {
            "mode":          "BOTH",
            "risk_pct":      1.0,
            "max_positions": 1,
            "enabled":       True,
        },
        ("ETHUSDT", "4h"): {
            "mode":          "LONG_ONLY",
            "risk_pct":      1.0,
            "max_positions": 1,
            "enabled":       True,
        },
    },
}
