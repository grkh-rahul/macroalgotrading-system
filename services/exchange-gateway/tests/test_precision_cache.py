"""
tests/test_precision_cache.py
================================
Tests for PrecisionCache — refresh, get with fallback, and stale detection.
"""

import time
import pytest
from unittest.mock import MagicMock, patch
from exchange.precision_cache import PrecisionCache


def make_symbol_data(symbol, tick=0.1, step=0.001,
                     price_prec=1, qty_prec=3, min_notional=100.0):
    return {
        "symbol": symbol,
        "pricePrecision":    price_prec,
        "quantityPrecision": qty_prec,
        "filters": [
            {"filterType": "PRICE_FILTER",  "tickSize":  str(tick)},
            {"filterType": "LOT_SIZE",      "stepSize":  str(step)},
            {"filterType": "MIN_NOTIONAL",  "notional":  str(min_notional)},
        ],
    }


@pytest.fixture
def mock_exchange():
    ex = MagicMock()
    ex._get.return_value = {
        "symbols": [
            make_symbol_data("BTCUSDT", tick=0.1,  step=0.001),
            make_symbol_data("ETHUSDT", tick=0.01, step=0.001),
        ]
    }
    return ex


@pytest.fixture
def cache(mock_exchange):
    return PrecisionCache(mock_exchange)


class TestRefresh:

    def test_refresh_populates_cache(self, cache, mock_exchange):
        cache.refresh()
        assert mock_exchange._get.called
        info = cache.get("BTCUSDT")
        assert info["tick_size"]  == pytest.approx(0.1)
        assert info["step_size"]  == pytest.approx(0.001)

    def test_refresh_populates_multiple_symbols(self, cache):
        cache.refresh()
        btc = cache.get("BTCUSDT")
        eth = cache.get("ETHUSDT")
        assert btc["tick_size"] == pytest.approx(0.1)
        assert eth["tick_size"] == pytest.approx(0.01)

    def test_refresh_failure_leaves_cache_intact(self, cache, mock_exchange):
        cache.refresh()  # first refresh succeeds
        mock_exchange._get.side_effect = Exception("API down")
        cache.refresh()  # second fails — old cache preserved
        assert cache.get("BTCUSDT")["tick_size"] == pytest.approx(0.1)

    def test_refresh_updates_last_refresh_time(self, cache):
        before = cache._last_refresh
        cache.refresh()
        assert cache._last_refresh > before


class TestGet:

    def test_get_triggers_refresh_when_stale(self, cache, mock_exchange):
        cache._last_refresh = 0  # force stale
        cache.get("BTCUSDT")
        mock_exchange._get.assert_called()

    def test_get_no_refresh_when_fresh(self, cache, mock_exchange):
        cache.refresh()
        mock_exchange._get.reset_mock()
        cache._last_refresh = time.time()  # mark as just refreshed
        cache.get("BTCUSDT")
        mock_exchange._get.assert_not_called()

    def test_get_unknown_symbol_returns_defaults(self, cache):
        cache.refresh()
        info = cache.get("XRPUSDT")
        assert info["tick_size"]       == pytest.approx(0.01)
        assert info["step_size"]       == pytest.approx(0.001)
        assert info["price_precision"] == 2
        assert info["qty_precision"]   == 3
        assert info["min_notional"]    == pytest.approx(5.0)

    def test_get_returns_price_precision(self, cache):
        cache.refresh()
        assert cache.get("BTCUSDT")["price_precision"] == 1

    def test_get_returns_qty_precision(self, cache):
        cache.refresh()
        assert cache.get("BTCUSDT")["qty_precision"] == 3

    def test_get_returns_min_notional(self, cache):
        cache.refresh()
        assert cache.get("BTCUSDT")["min_notional"] == pytest.approx(100.0)


class TestParseSymbolInfo:

    def test_parse_basic_filters(self):
        data = make_symbol_data("BTCUSDT", tick=0.5, step=0.01,
                                price_prec=2, qty_prec=2, min_notional=50.0)
        info = PrecisionCache._parse_symbol_info(data)
        assert info["tick_size"]       == pytest.approx(0.5)
        assert info["step_size"]       == pytest.approx(0.01)
        assert info["price_precision"] == 2
        assert info["qty_precision"]   == 2
        assert info["min_notional"]    == pytest.approx(50.0)

    def test_parse_missing_filters_uses_defaults(self):
        data = {"symbol": "XRPUSDT", "pricePrecision": 4,
                "quantityPrecision": 0, "filters": []}
        info = PrecisionCache._parse_symbol_info(data)
        assert info["tick_size"]  == pytest.approx(0.01)
        assert info["step_size"]  == pytest.approx(0.001)
        assert info["min_notional"] == pytest.approx(5.0)
