"""
tests/test_partial_manager.py
==============================
Tests for PartialManager — R-multiple trigger, partial close, BE stop move.
"""

import pytest
from unittest.mock import MagicMock
from core.partial_manager import PartialManager
from core.candle_store import CandleStore
from core.position import PositionStatus
from core.position_manager import PositionManager


CLOSE_PRICE   = 31000.0  # current candle close
ENTRY_PRICE   = 30000.0
SL_PRICE      = 29000.0  # distance = 1000
# initial_risk = (30000-29000) * 0.01 = 10.0
# pnl at 31000 = (31000-30000) * 0.01 = 10.0  → R = 1.0


@pytest.fixture
def candles():
    cs = CandleStore()
    cs.on_candle("BTCUSDT", "4h",
        {"open": CLOSE_PRICE, "high": CLOSE_PRICE+50,
         "low": CLOSE_PRICE-50, "close": CLOSE_PRICE})
    return cs


@pytest.fixture
def positions(redis_client):
    return PositionManager(redis_client)


@pytest.fixture
def partial_close_mock():
    return MagicMock(return_value="req_partial_001")


@pytest.fixture
def modify_stop_mock():
    return MagicMock(return_value="req_be_001")


@pytest.fixture
def partial(positions, candles, partial_close_mock, modify_stop_mock):
    return PartialManager(
        position_manager   = positions,
        candle_store       = candles,
        send_partial_close = partial_close_mock,
        send_modify_stop   = modify_stop_mock,
    )


@pytest.fixture
def active_partial_pos(filled_position, positions):
    """ACTIVE position with partial exit enabled at 1R."""
    filled_position.partial_exit      = True
    filled_position.partial_at_r      = 1.0
    filled_position.partial_close_pct = 0.5
    filled_position.partial_done      = False
    positions.add(filled_position)
    return filled_position


class TestOnCandleFiltering:

    def test_skips_when_no_candle_data(self, partial, positions, active_partial_pos):
        empty_cs = CandleStore()
        pm_empty = PartialManager(positions, empty_cs,
                                  MagicMock(), MagicMock())
        pm_empty.on_candle("BTCUSDT", "4h")
        # No exception and no close sent

    def test_skips_partial_exit_disabled(self, partial, positions, filled_position, partial_close_mock):
        filled_position.partial_exit = False
        positions.add(filled_position)
        partial.on_candle("BTCUSDT", "4h")
        partial_close_mock.assert_not_called()

    def test_skips_partial_already_done(self, partial, positions, active_partial_pos, partial_close_mock):
        active_partial_pos.partial_done = True
        positions.update(active_partial_pos)
        partial.on_candle("BTCUSDT", "4h")
        partial_close_mock.assert_not_called()

    def test_skips_non_active_status(self, partial, positions, filled_position, partial_close_mock):
        filled_position.partial_exit = True
        filled_position.partial_at_r = 1.0
        filled_position.status       = PositionStatus.CLOSING
        positions.add(filled_position)
        partial.on_candle("BTCUSDT", "4h")
        partial_close_mock.assert_not_called()

    def test_skips_wrong_symbol(self, partial, positions, active_partial_pos, partial_close_mock):
        partial.on_candle("ETHUSDT", "4h")
        partial_close_mock.assert_not_called()


class TestRMultipleTrigger:

    def test_not_triggered_below_r_target(self, partial, positions, partial_close_mock, filled_position):
        filled_position.partial_exit = True
        filled_position.partial_at_r = 2.0   # requires 2R, current is 1R
        filled_position.partial_done = False
        positions.add(filled_position)
        partial.on_candle("BTCUSDT", "4h")
        partial_close_mock.assert_not_called()

    def test_triggered_at_r_target(self, partial, positions, active_partial_pos, partial_close_mock):
        partial.on_candle("BTCUSDT", "4h")
        partial_close_mock.assert_called_once()

    def test_partial_qty_is_half_of_filled(self, partial, positions, active_partial_pos, partial_close_mock):
        partial.on_candle("BTCUSDT", "4h")
        called_pos, called_qty = partial_close_mock.call_args[0]
        assert called_qty == pytest.approx(active_partial_pos.filled_qty * 0.5)

    def test_marks_partial_done_after_trigger(self, partial, positions, active_partial_pos):
        partial.on_candle("BTCUSDT", "4h")
        updated = positions.get(active_partial_pos.session_id)
        assert updated.partial_done is True
        assert updated.status == PositionStatus.PARTIAL_CLOSED

    def test_does_not_retrigger_on_next_candle(self, partial, positions, active_partial_pos, partial_close_mock):
        partial.on_candle("BTCUSDT", "4h")
        partial.on_candle("BTCUSDT", "4h")
        assert partial_close_mock.call_count == 1


class TestPartialCloseConfirmed:

    def test_moves_stop_to_breakeven(self, partial, positions, active_partial_pos, modify_stop_mock):
        partial.on_partial_close_confirmed(active_partial_pos, CLOSE_PRICE)
        modify_stop_mock.assert_called_once()
        _, stop_price = modify_stop_mock.call_args[0]
        assert stop_price == ENTRY_PRICE  # breakeven = entry

    def test_be_stop_flag_set(self, partial, positions, active_partial_pos, modify_stop_mock):
        partial.on_partial_close_confirmed(active_partial_pos, CLOSE_PRICE)
        updated = positions.get(active_partial_pos.session_id)
        assert updated.be_stop_set is True

    def test_skips_if_be_already_set(self, partial, active_partial_pos, modify_stop_mock):
        active_partial_pos.be_stop_set = True
        partial.on_partial_close_confirmed(active_partial_pos, CLOSE_PRICE)
        modify_stop_mock.assert_not_called()
