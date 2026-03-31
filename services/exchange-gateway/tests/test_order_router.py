"""
tests/test_order_router.py
===========================
Tests for OrderRouter — open/close/modify, emergency close path,
session map persistence, and reconcile helpers.
"""

import json
import pytest
from unittest.mock import MagicMock, call, patch
from exchange.binance_futures import BinanceAPIError


# ── Open long ─────────────────────────────────────────────────────────────────

class TestOpenLong:

    def test_sets_leverage_before_order(self, router, mock_exchange):
        router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        mock_exchange.set_leverage.assert_called_once_with("BTCUSDT", 10)

    def test_places_market_buy(self, router, mock_exchange):
        router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        mock_exchange.place_market_order.assert_called_once_with("BTCUSDT", "BUY", 0.01)

    def test_places_sell_stop_after_buy(self, router, mock_exchange):
        router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        mock_exchange.place_stop_market_order.assert_called_once_with(
            "BTCUSDT", "SELL", 29000.0
        )

    def test_returns_entry_and_stop_ids(self, router, mock_exchange):
        result = router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        assert result["entry_order_id"] == 1001
        assert result["stop_order_id"]  == 2001

    def test_saves_session_to_map(self, router):
        router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        assert "sess_1" in router._map
        assert router._map["sess_1"]["side"] == "LONG"

    def test_persists_session_to_redis(self, router, redis_client):
        router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        blob = redis_client.get("eg:order_map")
        assert blob is not None
        data = json.loads(blob)
        assert "sess_1" in data

    def test_emergency_close_if_stop_fails(self, router, mock_exchange):
        mock_exchange.place_stop_market_order.side_effect = Exception("API error")
        with pytest.raises(Exception, match="API error"):
            router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        # Emergency close: SELL market order placed
        calls = mock_exchange.place_market_order.call_args_list
        assert any(c == call("BTCUSDT", "SELL", 0.01) for c in calls)

    def test_emergency_close_publishes_alert_if_also_fails(
            self, router, mock_exchange, redis_client):
        mock_exchange.place_stop_market_order.side_effect = Exception("stop fail")
        mock_exchange.place_market_order.side_effect = [
            {"orderId": 1001, "avgPrice": "30000"},  # entry succeeds
            Exception("close fail"),                   # emergency close fails
        ]
        # Subscribe to alerts channel first
        pubsub = redis_client.pubsub()
        pubsub.subscribe("alerts")
        pubsub.get_message()  # consume subscribe confirmation

        with pytest.raises(Exception):
            router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)

        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        payload = json.loads(msg["data"])
        assert payload["level"] == "CRITICAL"
        assert payload["type"]  == "EMERGENCY_CLOSE_FAILED"

    def test_session_not_saved_if_stop_fails(self, router, mock_exchange):
        mock_exchange.place_stop_market_order.side_effect = Exception("fail")
        with pytest.raises(Exception):
            router.open_long("sess_1", "BTCUSDT", 0.01, 29000.0, 10)
        assert "sess_1" not in router._map


# ── Open short ────────────────────────────────────────────────────────────────

class TestOpenShort:

    def test_places_market_sell(self, router, mock_exchange):
        router.open_short("sess_1", "BTCUSDT", 0.01, 31000.0, 10)
        mock_exchange.place_market_order.assert_called_once_with("BTCUSDT", "SELL", 0.01)

    def test_places_buy_stop_after_sell(self, router, mock_exchange):
        router.open_short("sess_1", "BTCUSDT", 0.01, 31000.0, 10)
        mock_exchange.place_stop_market_order.assert_called_once_with(
            "BTCUSDT", "BUY", 31000.0
        )

    def test_saves_session_as_short(self, router):
        router.open_short("sess_1", "BTCUSDT", 0.01, 31000.0, 10)
        assert router._map["sess_1"]["side"] == "SHORT"

    def test_emergency_close_buy_if_stop_fails(self, router, mock_exchange):
        mock_exchange.place_stop_market_order.side_effect = Exception("fail")
        with pytest.raises(Exception):
            router.open_short("sess_1", "BTCUSDT", 0.01, 31000.0, 10)
        calls = mock_exchange.place_market_order.call_args_list
        assert any(c == call("BTCUSDT", "BUY", 0.01) for c in calls)


# ── Close long ────────────────────────────────────────────────────────────────

class TestCloseLong:

    def test_places_market_sell(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        router.close_long("sess_1", "BTCUSDT", 0.01)
        mock_exchange.place_market_order.assert_called_once_with("BTCUSDT", "SELL", 0.01)

    def test_cancels_stop_order(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        router.close_long("sess_1", "BTCUSDT", 0.01)
        mock_exchange.cancel_order.assert_called_once_with("BTCUSDT", 2001)

    def test_removes_session_from_map(self, router):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        router.close_long("sess_1", "BTCUSDT", 0.01)
        assert "sess_1" not in router._map

    def test_returns_avg_price(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.place_market_order.return_value = {
            "orderId": 1002, "avgPrice": "31000.0"
        }
        result = router.close_long("sess_1", "BTCUSDT", 0.01)
        assert result["avg_price"] == pytest.approx(31000.0)

    def test_stop_already_triggered_is_silent(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.cancel_order.side_effect = BinanceAPIError(-2011, "Unknown order")
        # Should not raise
        router.close_long("sess_1", "BTCUSDT", 0.01)


# ── Close short ───────────────────────────────────────────────────────────────

class TestCloseShort:

    def test_places_market_buy(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "SHORT", 1001, 2001)
        router.close_short("sess_1", "BTCUSDT", 0.01)
        mock_exchange.place_market_order.assert_called_once_with("BTCUSDT", "BUY", 0.01)

    def test_removes_session(self, router):
        router._save_session("sess_1", "BTCUSDT", "SHORT", 1001, 2001)
        router.close_short("sess_1", "BTCUSDT", 0.01)
        assert "sess_1" not in router._map


# ── Modify stop ───────────────────────────────────────────────────────────────

class TestModifyStop:

    def test_places_new_stop_first(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.place_stop_market_order.return_value = {
            "orderId": 3001, "stopPrice": "29500.0"
        }
        router.modify_stop("sess_1", "BTCUSDT", 29500.0, "LONG")
        mock_exchange.place_stop_market_order.assert_called_once_with(
            "BTCUSDT", "SELL", 29500.0
        )

    def test_cancels_old_stop_after_new_placed(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.place_stop_market_order.return_value = {"orderId": 3001}
        router.modify_stop("sess_1", "BTCUSDT", 29500.0, "LONG")
        mock_exchange.cancel_order.assert_called_once_with("BTCUSDT", 2001)

    def test_updates_session_map_with_new_stop_id(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.place_stop_market_order.return_value = {"orderId": 3001}
        router.modify_stop("sess_1", "BTCUSDT", 29500.0, "LONG")
        assert router._map["sess_1"]["stop_id"] == 3001

    def test_short_side_uses_buy_stop(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "SHORT", 1001, 2001)
        mock_exchange.place_stop_market_order.return_value = {"orderId": 3001}
        router.modify_stop("sess_1", "BTCUSDT", 31000.0, "SHORT")
        mock_exchange.place_stop_market_order.assert_called_once_with(
            "BTCUSDT", "BUY", 31000.0
        )

    def test_old_stop_triggered_during_modify_raises(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.place_stop_market_order.return_value = {"orderId": 3001}
        mock_exchange.cancel_order.side_effect = BinanceAPIError(
            -2011, "Unknown order"
        )
        with pytest.raises(BinanceAPIError) as exc_info:
            router.modify_stop("sess_1", "BTCUSDT", 29500.0, "LONG")
        assert exc_info.value.code == -2011

    def test_new_stop_placement_failure_preserves_old_stop(
            self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.place_stop_market_order.side_effect = BinanceAPIError(
            -1111, "Bad precision"
        )
        with pytest.raises(BinanceAPIError):
            router.modify_stop("sess_1", "BTCUSDT", 29500.0, "LONG")
        # Old stop_id unchanged
        assert router._map["sess_1"]["stop_id"] == 2001


# ── Cancel ────────────────────────────────────────────────────────────────────

class TestCancel:

    def test_cancels_entry_order(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        router.cancel("sess_1", "BTCUSDT")
        mock_exchange.cancel_order.assert_any_call("BTCUSDT", 1001)

    def test_cancels_stop_order(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        router.cancel("sess_1", "BTCUSDT")
        mock_exchange.cancel_order.assert_any_call("BTCUSDT", 2001)

    def test_removes_session(self, router):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        router.cancel("sess_1", "BTCUSDT")
        assert "sess_1" not in router._map

    def test_already_filled_entry_is_silent(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        mock_exchange.cancel_order.side_effect = BinanceAPIError(-2011, "Unknown order")
        router.cancel("sess_1", "BTCUSDT")  # should not raise


# ── Session map helpers ───────────────────────────────────────────────────────

class TestSessionMapHelpers:

    def test_find_session_by_entry_order_id(self, router):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        assert router.find_session_by_order_id(1001) == "sess_1"

    def test_find_session_by_stop_order_id(self, router):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        assert router.find_session_by_order_id(2001) == "sess_1"

    def test_find_session_unknown_order_returns_none(self, router):
        assert router.find_session_by_order_id(9999) is None

    def test_get_session_side_long(self, router):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        assert router.get_session_side("sess_1") == "LONG"

    def test_get_session_side_short(self, router):
        router._save_session("sess_1", "BTCUSDT", "SHORT", 1001, 2001)
        assert router.get_session_side("sess_1") == "SHORT"

    def test_get_session_side_unknown_defaults_long(self, router):
        assert router.get_session_side("unknown_sess") == "LONG"

    def test_get_all_session_states_returns_existing(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        states = router.get_all_session_states(["sess_1"])
        assert len(states) == 1
        assert states[0]["session_id"] == "sess_1"

    def test_get_all_session_states_skips_unknown(self, router):
        states = router.get_all_session_states(["ghost_session"])
        assert states == []

    def test_get_all_session_states_mixed(self, router, mock_exchange):
        router._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        states = router.get_all_session_states(["sess_1", "ghost"])
        assert len(states) == 1


# ── Redis persistence ─────────────────────────────────────────────────────────

class TestPersistence:

    def test_load_from_redis_restores_map(
            self, mock_exchange, mock_precision, redis_client):
        from exchange.order_router import OrderRouter
        # Router 1 saves a session
        r1 = OrderRouter(mock_exchange, redis_client, mock_precision)
        r1._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)

        # Router 2 loads it
        r2 = OrderRouter(mock_exchange, redis_client, mock_precision)
        assert "sess_1" in r2._map
        assert r2._map["sess_1"]["symbol"] == "BTCUSDT"

    def test_remove_session_updates_redis(
            self, mock_exchange, mock_precision, redis_client):
        from exchange.order_router import OrderRouter
        r = OrderRouter(mock_exchange, redis_client, mock_precision)
        r._save_session("sess_1", "BTCUSDT", "LONG", 1001, 2001)
        r._remove_session("sess_1")
        blob = redis_client.get("eg:order_map")
        data = json.loads(blob)
        assert "sess_1" not in data


# ── Precision rounding ────────────────────────────────────────────────────────

class TestRounding:

    def test_round_qty_snaps_to_step_size(self, router):
        info = {"step_size": 0.001, "qty_precision": 3}
        result = router._round_qty(0.0666, info)
        # 0.0666 / 0.001 = 66.6 → floor = 66 → 0.066
        assert result == pytest.approx(0.066)

    def test_round_price_to_precision(self, router):
        info = {"price_precision": 1}
        result = router._round_price(29000.55, info)
        assert result == pytest.approx(29000.6, abs=0.1)

    def test_round_qty_already_on_step(self, router):
        info = {"step_size": 0.01, "qty_precision": 2}
        assert router._round_qty(0.05, info) == pytest.approx(0.05)
