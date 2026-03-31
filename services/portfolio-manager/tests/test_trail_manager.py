"""
tests/test_trail_manager.py
============================
Tests for TrailManager — ATR/fixed-pct trail computation, ratchet logic.
"""

import pytest
from unittest.mock import MagicMock, call
from core.trail_manager import TrailManager
from core.candle_store import CandleStore
from core.position import PositionSide, PositionStatus
from core.position_manager import PositionManager


def make_rising_candles(n, start=29000.0, step=100.0):
    candles = []
    price = start
    for _ in range(n):
        candles.append({"open": price, "high": price+50, "low": price-50, "close": price})
        price += step
    return candles


@pytest.fixture
def candles():
    cs = CandleStore()
    for c in make_rising_candles(30, start=29000.0):
        cs.on_candle("BTCUSDT", "4h", c)
    return cs


@pytest.fixture
def positions(redis_client):
    return PositionManager(redis_client)


@pytest.fixture
def modify_mock():
    return MagicMock(return_value="req_modify_001")


@pytest.fixture
def trail(positions, candles, modify_mock):
    return TrailManager(
        position_manager = positions,
        candle_store     = candles,
        send_modify_stop = modify_mock,
    )


class TestOnCandleFiltering:

    def test_skips_non_trailing_positions(self, trail, positions, filled_position, modify_mock):
        filled_position.trailing = False
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_not_called()

    def test_skips_wrong_symbol(self, trail, positions, filled_position, modify_mock):
        filled_position.trailing = True
        filled_position.trail_type = "atr"
        positions.add(filled_position)
        trail.on_candle("ETHUSDT", "4h")  # different symbol
        modify_mock.assert_not_called()

    def test_skips_wrong_interval(self, trail, positions, filled_position, modify_mock):
        filled_position.trailing = True
        filled_position.trail_type = "atr"
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "1h")  # different interval
        modify_mock.assert_not_called()

    def test_skips_non_active_status(self, trail, positions, sample_position, modify_mock):
        # CAPITAL_BLOCKED is not trailed
        sample_position.trailing = True
        sample_position.trail_type = "atr"
        positions.add(sample_position)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_not_called()

    def test_skips_when_no_candle_data(self, positions, redis_client, modify_mock, filled_position):
        empty_candles = CandleStore()
        tm = TrailManager(positions, empty_candles, modify_mock)
        filled_position.trailing = True
        filled_position.trail_type = "atr"
        positions.add(filled_position)
        tm.on_candle("BTCUSDT", "4h")
        modify_mock.assert_not_called()


class TestAtrTrail:

    def test_atr_trail_long_ratchets_stop_up(self, trail, positions, filled_position, modify_mock):
        filled_position.trailing      = True
        filled_position.trail_type    = "atr"
        filled_position.trail_atr_mult= 1.0
        filled_position.trail_atr_period = 14
        filled_position.current_sl_price = 26000.0  # very low so ratchet fires
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "4h")
        # Stop should have been sent
        modify_mock.assert_called_once()
        new_stop = modify_mock.call_args[0][1]
        assert new_stop > 26000.0

    def test_atr_trail_long_no_move_if_already_higher(self, trail, positions, filled_position, modify_mock, candles):
        atr_val = candles.atr("BTCUSDT", "4h", period=14)
        close   = candles.latest_close("BTCUSDT", "4h")
        # Set current stop very high so ratchet won't fire
        filled_position.trailing         = True
        filled_position.trail_type       = "atr"
        filled_position.trail_atr_mult   = 1.0
        filled_position.trail_atr_period = 14
        filled_position.current_sl_price = close + 1000.0  # impossible high
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_not_called()

    def test_atr_trail_short_computes_stop_above_close(self, trail, positions, filled_short, modify_mock):
        filled_short.trailing         = True
        filled_short.trail_type       = "atr"
        filled_short.trail_atr_mult   = 1.0
        filled_short.trail_atr_period = 14
        filled_short.current_sl_price = 99999.0  # very high so ratchet fires
        positions.add(filled_short)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_called_once()
        new_stop = modify_mock.call_args[0][1]
        close = trail._candles.latest_close("BTCUSDT", "4h")
        assert new_stop > close

    def test_atr_none_skips_trail(self, positions, redis_client, modify_mock, filled_position):
        # Only 5 candles — ATR not ready
        few_candles = CandleStore()
        for i in range(5):
            few_candles.on_candle("BTCUSDT", "4h",
                {"open": 100, "high": 101, "low": 99, "close": 100})
        tm = TrailManager(positions, few_candles, modify_mock)
        filled_position.trailing         = True
        filled_position.trail_type       = "atr"
        filled_position.trail_atr_period = 14
        filled_position.current_sl_price = 0.0
        positions.add(filled_position)
        tm.on_candle("BTCUSDT", "4h")
        modify_mock.assert_not_called()


class TestFixedPctTrail:

    def test_fixed_pct_trail_long(self, trail, positions, filled_position, modify_mock, candles):
        close = candles.latest_close("BTCUSDT", "4h")
        filled_position.trailing          = True
        filled_position.trail_type        = "fixed_pct"
        filled_position.trail_fixed_pct   = 1.0   # 1% below close
        filled_position.current_sl_price  = close * 0.95  # 5% below
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_called_once()
        new_stop = modify_mock.call_args[0][1]
        expected = round(close * 0.99, 8)
        assert new_stop == pytest.approx(expected, abs=1.0)

    def test_fixed_pct_trail_short(self, trail, positions, filled_short, modify_mock, candles):
        close = candles.latest_close("BTCUSDT", "4h")
        filled_short.trailing         = True
        filled_short.trail_type       = "fixed_pct"
        filled_short.trail_fixed_pct  = 1.0
        filled_short.current_sl_price = close * 1.05  # above close
        positions.add(filled_short)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_called_once()
        new_stop = modify_mock.call_args[0][1]
        expected = round(close * 1.01, 8)
        assert new_stop == pytest.approx(expected, abs=1.0)

    def test_unknown_trail_type_skips(self, trail, positions, filled_position, modify_mock):
        filled_position.trailing   = True
        filled_position.trail_type = "unknown_type"
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "4h")
        modify_mock.assert_not_called()


class TestRequestIdUpdate:

    def test_request_id_updated_after_modify(self, trail, positions, filled_position, modify_mock):
        filled_position.trailing         = True
        filled_position.trail_type       = "fixed_pct"
        filled_position.trail_fixed_pct  = 1.0
        filled_position.current_sl_price = 1.0
        positions.add(filled_position)
        trail.on_candle("BTCUSDT", "4h")
        updated = positions.get(filled_position.session_id)
        assert updated.last_request_id == "req_modify_001"
