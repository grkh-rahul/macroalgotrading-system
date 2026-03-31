"""
tests/test_candle_store.py
===========================
Tests for CandleStore and CandleWindow — rolling buffer and ATR calculation.
"""

import pytest
from core.candle_store import CandleStore, CandleWindow


def make_candle(open_, high, low, close):
    return {"open": open_, "high": high, "low": low, "close": close}


def make_rising_candles(n, start=100.0, step=1.0):
    """Generate n candles with predictable OHLC values."""
    candles = []
    price = start
    for _ in range(n):
        candles.append(make_candle(price, price + 1, price - 1, price))
        price += step
    return candles


class TestCandleWindow:

    def test_latest_close_none_when_empty(self):
        w = CandleWindow("BTCUSDT", "4h")
        assert w.latest_close is None

    def test_latest_close_after_append(self):
        w = CandleWindow("BTCUSDT", "4h")
        w.append(make_candle(100, 105, 95, 102))
        assert w.latest_close == 102.0

    def test_latest_close_is_most_recent(self):
        w = CandleWindow("BTCUSDT", "4h")
        w.append(make_candle(100, 105, 95, 101))
        w.append(make_candle(101, 106, 96, 103))
        assert w.latest_close == 103.0

    def test_atr_none_when_insufficient_data(self):
        w = CandleWindow("BTCUSDT", "4h")
        for c in make_rising_candles(10):
            w.append(c)
        assert w.atr(period=14) is None

    def test_atr_returns_float_with_enough_data(self):
        w = CandleWindow("BTCUSDT", "4h")
        for c in make_rising_candles(30):
            w.append(c)
        atr = w.atr(period=14)
        assert atr is not None
        assert atr > 0

    def test_atr_constant_range(self):
        # All candles have range of 2 (high-low), no gap between candles
        w = CandleWindow("BTCUSDT", "4h")
        for i in range(30):
            close = 100.0 + i
            w.append(make_candle(close, close + 1, close - 1, close))
        atr = w.atr(period=14)
        # True range includes gap from prev close. With step=1, gap = 1,
        # range = 2, prev_close = close-1, so TR ≈ max(2, 0, 2) = 2
        assert atr == pytest.approx(2.0, abs=0.1)

    def test_ready_false_with_fewer_candles(self):
        w = CandleWindow("BTCUSDT", "4h")
        for c in make_rising_candles(10):
            w.append(c)
        assert w.ready(min_candles=15) is False

    def test_ready_true_with_enough_candles(self):
        w = CandleWindow("BTCUSDT", "4h")
        for c in make_rising_candles(20):
            w.append(c)
        assert w.ready(min_candles=15) is True

    def test_len(self):
        w = CandleWindow("BTCUSDT", "4h")
        for c in make_rising_candles(5):
            w.append(c)
        assert len(w) == 5

    def test_maxsize_enforced(self):
        w = CandleWindow("BTCUSDT", "4h", maxsize=10)
        for c in make_rising_candles(20):
            w.append(c)
        assert len(w) == 10


class TestCandleStore:

    def test_on_candle_creates_window(self):
        cs = CandleStore()
        cs.on_candle("BTCUSDT", "4h", make_candle(100, 105, 95, 102))
        w = cs.get_window("BTCUSDT", "4h")
        assert w is not None

    def test_latest_close_via_store(self):
        cs = CandleStore()
        cs.on_candle("BTCUSDT", "4h", make_candle(100, 105, 95, 102))
        assert cs.latest_close("BTCUSDT", "4h") == 102.0

    def test_latest_close_none_unknown_pair(self):
        cs = CandleStore()
        assert cs.latest_close("XRPUSDT", "1h") is None

    def test_atr_via_store(self):
        cs = CandleStore()
        for c in make_rising_candles(30):
            cs.on_candle("BTCUSDT", "4h", c)
        assert cs.atr("BTCUSDT", "4h", period=14) is not None

    def test_atr_none_unknown_pair(self):
        cs = CandleStore()
        assert cs.atr("XRPUSDT", "1h", period=14) is None

    def test_multiple_pairs_are_independent(self):
        cs = CandleStore()
        cs.on_candle("BTCUSDT", "4h", make_candle(100, 105, 95, 102))
        cs.on_candle("ETHUSDT", "4h", make_candle(200, 210, 190, 205))
        assert cs.latest_close("BTCUSDT", "4h") == 102.0
        assert cs.latest_close("ETHUSDT", "4h") == 205.0

    def test_all_pairs(self):
        cs = CandleStore()
        cs.on_candle("BTCUSDT", "4h", make_candle(100, 105, 95, 102))
        cs.on_candle("ETHUSDT", "1h", make_candle(200, 210, 190, 205))
        pairs = cs.all_pairs()
        assert ("BTCUSDT", "4h") in pairs
        assert ("ETHUSDT", "1h") in pairs
