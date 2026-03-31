"""
tests/conftest.py
==================
Shared fixtures for all EG test modules.
"""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest
import fakeredis
from unittest.mock import MagicMock, patch
from exchange.binance_futures import BinanceFutures, BinanceAPIError
from exchange.precision_cache import PrecisionCache


# ── Redis ─────────────────────────────────────────────────────────────────────

@pytest.fixture
def redis_client():
    return fakeredis.FakeRedis(decode_responses=True)


# ── Binance exchange mock ─────────────────────────────────────────────────────

@pytest.fixture
def mock_exchange():
    """
    Fully mocked BinanceFutures. Tests configure return values as needed.
    Default: place_market_order returns a filled order,
             place_stop_market_order returns a stop order.
    """
    ex = MagicMock(spec=BinanceFutures)
    ex.set_leverage.return_value = {"leverage": 10, "symbol": "BTCUSDT"}
    ex.place_market_order.return_value = {
        "orderId":   1001,
        "status":    "FILLED",
        "avgPrice":  "30000.0",
        "executedQty": "0.01",
    }
    ex.place_stop_market_order.return_value = {
        "orderId":   2001,
        "status":    "NEW",
        "stopPrice": "29000.0",
    }
    ex.cancel_order.return_value = {"orderId": 2001, "status": "CANCELED"}
    ex.get_order.return_value = {
        "orderId":     1001,
        "status":      "FILLED",
        "avgPrice":    "30000.0",
        "executedQty": "0.01",
        "stopPrice":   "29000.0",
    }
    ex.get_all_positions.return_value = []
    ex.get_listen_key.return_value    = "test_listen_key_abc"
    ex.refresh_listen_key.return_value = None
    return ex


# ── Precision cache mock ──────────────────────────────────────────────────────

@pytest.fixture
def mock_precision():
    pc = MagicMock(spec=PrecisionCache)
    pc.get.return_value = {
        "tick_size":       0.1,
        "step_size":       0.001,
        "price_precision": 1,
        "qty_precision":   3,
        "min_notional":    100.0,
    }
    return pc


# ── OrderRouter ───────────────────────────────────────────────────────────────

@pytest.fixture
def router(mock_exchange, mock_precision, redis_client):
    from exchange.order_router import OrderRouter
    return OrderRouter(
        exchange        = mock_exchange,
        redis_client    = redis_client,
        precision_cache = mock_precision,
    )
