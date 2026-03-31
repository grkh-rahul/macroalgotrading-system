"""
tests/test_position.py
=======================
Tests for the Position dataclass and its state machine.
"""

import pytest
from core.position import Position, PositionSide, PositionStatus


class TestPositionInitialState:

    def test_default_status_is_capital_blocked(self, sample_position):
        assert sample_position.status == PositionStatus.CAPITAL_BLOCKED

    def test_is_live_initially(self, sample_position):
        assert sample_position.is_live is True

    def test_is_not_exchange_active_initially(self, sample_position):
        assert sample_position.is_exchange_active is False

    def test_session_id_generated(self, sample_position):
        assert sample_position.session_id.startswith("pos_")

    def test_two_positions_have_different_session_ids(self, sample_position, short_position):
        assert sample_position.session_id != short_position.session_id


class TestStateTransitions:

    def test_mark_order_sent(self, sample_position):
        sample_position.mark_order_sent("req_123")
        assert sample_position.status == PositionStatus.ORDER_SENT
        assert sample_position.last_request_id == "req_123"
        assert sample_position.sent_at is not None

    def test_mark_accepted(self, sample_position):
        sample_position.mark_order_sent("req_123")
        sample_position.mark_accepted("ex_order_456")
        assert sample_position.status == PositionStatus.PENDING_FILL
        assert sample_position.exchange_order_id == "ex_order_456"

    def test_mark_filled_updates_all_fields(self, sample_position):
        sample_position.mark_order_sent("req_123")
        sample_position.mark_accepted("ex_456")
        sample_position.mark_filled(0.01, 30000.0)
        assert sample_position.status == PositionStatus.ACTIVE
        assert sample_position.filled_qty == 0.01
        assert sample_position.entry_price == 30000.0
        assert sample_position.filled_at is not None

    def test_mark_filled_recalculates_initial_risk(self, sample_position):
        # sl_price=29000, entry=30000, qty=0.01 → risk = (30000-29000) * 0.01 = 10.0
        sample_position.mark_order_sent("req_123")
        sample_position.mark_accepted("ex_456")
        sample_position.mark_filled(0.01, 30000.0)
        assert sample_position.initial_risk_usdt == pytest.approx(10.0)

    def test_mark_filled_sets_capital_committed(self, sample_position):
        sample_position.mark_filled(0.01, 30000.0)
        assert sample_position.capital_committed_usdt == pytest.approx(300.0)  # 0.01 * 30000

    def test_mark_partial_filled(self, sample_position):
        sample_position.mark_partial_filled(0.005, 30000.0)
        assert sample_position.status == PositionStatus.PARTIAL_FILLED
        assert sample_position.filled_qty == 0.005

    def test_mark_partial_closed(self, filled_position):
        filled_position.mark_partial_closed(31000.0)
        assert filled_position.status == PositionStatus.PARTIAL_CLOSED
        assert filled_position.partial_done is True
        assert filled_position.partial_close_price == 31000.0

    def test_mark_stop_moved_to_be(self, filled_position):
        filled_position.mark_stop_moved_to_be()
        assert filled_position.current_sl_price == filled_position.entry_price
        assert filled_position.be_stop_set is True

    def test_mark_closing(self, filled_position):
        filled_position.mark_closing("req_close_001")
        assert filled_position.status == PositionStatus.CLOSING
        assert filled_position.last_request_id == "req_close_001"

    def test_mark_closed(self, filled_position):
        filled_position.mark_closed(31000.0, 10.0, "SL_HIT")
        assert filled_position.status == PositionStatus.CLOSED
        assert filled_position.close_price == 31000.0
        assert filled_position.realised_pnl == 10.0
        assert filled_position.close_reason == "SL_HIT"
        assert filled_position.closed_at is not None

    def test_mark_cancelled(self, sample_position):
        sample_position.mark_cancelled()
        assert sample_position.status == PositionStatus.CANCELLED
        assert sample_position.is_live is False

    def test_mark_error(self, sample_position):
        sample_position.mark_error("CLOSE_TIMEOUT")
        assert sample_position.status == PositionStatus.ERROR
        assert sample_position.close_reason == "CLOSE_TIMEOUT"


class TestRatchetStop:

    def test_ratchet_long_moves_stop_up(self, filled_position):
        moved = filled_position.ratchet_stop(29500.0)
        assert moved is True
        assert filled_position.current_sl_price == 29500.0

    def test_ratchet_long_does_not_move_stop_down(self, filled_position):
        filled_position.current_sl_price = 29500.0
        moved = filled_position.ratchet_stop(29000.0)
        assert moved is False
        assert filled_position.current_sl_price == 29500.0

    def test_ratchet_long_no_move_on_equal(self, filled_position):
        moved = filled_position.ratchet_stop(29000.0)  # same as initial
        assert moved is False

    def test_ratchet_short_moves_stop_down(self, filled_short):
        moved = filled_short.ratchet_stop(30500.0)
        assert moved is True
        assert filled_short.current_sl_price == 30500.0

    def test_ratchet_short_does_not_move_stop_up(self, filled_short):
        filled_short.current_sl_price = 30500.0
        moved = filled_short.ratchet_stop(31000.0)
        assert moved is False
        assert filled_short.current_sl_price == 30500.0


class TestPnL:

    def test_pnl_at_price_long_profit(self, filled_position):
        # entry=30000, current=31000, qty=0.01 → pnl = 10.0
        pnl = filled_position.pnl_at_price(31000.0)
        assert pnl == pytest.approx(10.0)

    def test_pnl_at_price_long_loss(self, filled_position):
        pnl = filled_position.pnl_at_price(29000.0)
        assert pnl == pytest.approx(-10.0)

    def test_pnl_at_price_short_profit(self, filled_short):
        # entry=30000, current=29000, qty=0.01 → pnl = 10.0
        pnl = filled_short.pnl_at_price(29000.0)
        assert pnl == pytest.approx(10.0)

    def test_pnl_at_price_short_loss(self, filled_short):
        pnl = filled_short.pnl_at_price(31000.0)
        assert pnl == pytest.approx(-10.0)

    def test_pnl_zero_if_no_fill(self, sample_position):
        assert sample_position.pnl_at_price(31000.0) == 0.0

    def test_r_multiple_at_price(self, filled_position):
        # risk=10.0, pnl at 31000 = 10.0 → R = 1.0
        r = filled_position.r_multiple_at_price(31000.0)
        assert r == pytest.approx(1.0)

    def test_r_multiple_zero_risk(self, sample_position):
        assert sample_position.r_multiple_at_price(31000.0) == 0.0


class TestLiveStates:

    @pytest.mark.parametrize("status,expected_live", [
        (PositionStatus.CAPITAL_BLOCKED, True),
        (PositionStatus.ORDER_SENT,      True),
        (PositionStatus.PENDING_FILL,    True),
        (PositionStatus.ACTIVE,          True),
        (PositionStatus.PARTIAL_CLOSED,  True),
        (PositionStatus.CLOSING,         True),
        (PositionStatus.CLOSED,          False),
        (PositionStatus.CANCELLED,       False),
        (PositionStatus.ERROR,           False),
    ])
    def test_is_live(self, sample_position, status, expected_live):
        sample_position.status = status
        assert sample_position.is_live is expected_live

    @pytest.mark.parametrize("status,expected", [
        (PositionStatus.PENDING_FILL,   True),
        (PositionStatus.ACTIVE,         True),
        (PositionStatus.PARTIAL_CLOSED, True),
        (PositionStatus.CLOSING,        True),
        (PositionStatus.CAPITAL_BLOCKED,False),
        (PositionStatus.ORDER_SENT,     False),
        (PositionStatus.CLOSED,         False),
    ])
    def test_is_exchange_active(self, sample_position, status, expected):
        sample_position.status = status
        assert sample_position.is_exchange_active is expected


class TestSerialization:

    def test_roundtrip_via_dict(self, filled_position):
        d = filled_position.to_dict()
        restored = Position.from_dict(d)
        assert restored.session_id    == filled_position.session_id
        assert restored.strategy      == filled_position.strategy
        assert restored.symbol        == filled_position.symbol
        assert restored.entry_price   == filled_position.entry_price
        assert restored.filled_qty    == filled_position.filled_qty
        assert restored.status        == filled_position.status

    def test_roundtrip_via_json(self, filled_position):
        json_str = filled_position.to_json()
        restored = Position.from_json(json_str)
        assert restored.session_id  == filled_position.session_id
        assert restored.entry_price == filled_position.entry_price

    def test_from_dict_ignores_unknown_fields(self):
        d = {"session_id": "pos_abc", "strategy": "X",
             "symbol": "BTCUSDT", "interval": "4h",
             "side": "LONG", "unknown_field": "ignored"}
        pos = Position.from_dict(d)
        assert pos.session_id == "pos_abc"
