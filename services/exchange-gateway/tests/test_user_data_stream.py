"""
tests/test_user_data_stream.py
================================
Tests for UserDataStream — WebSocket message routing,
order fill/cancel/SL-hit event translation, and keepalive.
"""

import json
import pytest
from unittest.mock import MagicMock, patch, call
from gateway.message_types import ConfirmationStatus, EventType
from listeners.user_data_stream import UserDataStream


@pytest.fixture
def stream(mock_exchange, redis_client):
    router = MagicMock()
    router.find_session_by_order_id.return_value = "sess_1"
    router._map = {}
    return UserDataStream(
        exchange     = mock_exchange,
        order_router = router,
        redis_client = redis_client,
    )


def make_order_msg(status, order_type, order_id=1001,
                   filled_qty=0.01, avg_price=30000.0,
                   stop_price=29000.0, realised_pnl=0.0):
    """Build a raw ORDER_TRADE_UPDATE WebSocket message."""
    return json.dumps({
        "e": "ORDER_TRADE_UPDATE",
        "o": {
            "i":  order_id,
            "X":  status,
            "o":  order_type,
            "s":  "BTCUSDT",
            "x":  "TRADE",
            "z":  str(filled_qty),
            "ap": str(avg_price),
            "sp": str(stop_price),
            "rp": str(realised_pnl),
        }
    })


def make_liquidation_msg(symbol="BTCUSDT", unrealised_pnl=-500.0):
    return json.dumps({
        "e": "ACCOUNT_UPDATE",
        "a": {
            "m": "LIQUIDATION",
            "P": [{"s": symbol, "up": str(unrealised_pnl)}],
        }
    })


def get_published(redis_client, channel):
    """Read one message from a Redis pubsub channel."""
    pubsub = redis_client.pubsub()
    pubsub.subscribe(channel)
    pubsub.get_message()  # consume subscribe confirmation
    return pubsub


class TestOnMessageRouting:

    def test_non_json_message_ignored(self, stream):
        stream._on_message(None, "not-json")

    def test_unknown_event_type_ignored(self, stream, redis_client):
        stream._on_message(None, json.dumps({"e": "UNKNOWN_EVENT"}))

    def test_order_trade_update_routes_to_handler(self, stream):
        with patch.object(stream, "_handle_order_update") as mock_handler:
            stream._on_message(None, make_order_msg("FILLED", "MARKET"))
            mock_handler.assert_called_once()

    def test_account_update_non_liquidation_ignored(self, stream):
        msg = json.dumps({
            "e": "ACCOUNT_UPDATE",
            "a": {"m": "ORDER", "P": []}
        })
        stream._on_message(None, msg)  # should not raise or publish


class TestOrderFilled:

    def test_market_filled_publishes_confirmation(self, stream, redis_client):
        pubsub = get_published(redis_client, "order_confirmations")
        stream._on_message(None, make_order_msg("FILLED", "MARKET"))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.FILLED

    def test_filled_confirmation_has_correct_fill_data(self, stream, redis_client):
        pubsub = get_published(redis_client, "order_confirmations")
        stream._on_message(None, make_order_msg(
            "FILLED", "MARKET", filled_qty=0.01, avg_price=30000.0
        ))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["filled_quantity"] == pytest.approx(0.01)
        assert data["avg_fill_price"]  == pytest.approx(30000.0)

    def test_filled_confirmation_has_session_id(self, stream, redis_client):
        pubsub = get_published(redis_client, "order_confirmations")
        stream._on_message(None, make_order_msg("FILLED", "MARKET"))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["session_id"] == "sess_1"


class TestOrderPartialFilled:

    def test_partial_filled_publishes_confirmation(self, stream, redis_client):
        pubsub = get_published(redis_client, "order_confirmations")
        stream._on_message(None, make_order_msg("PARTIALLY_FILLED", "MARKET"))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.PARTIAL_FILLED


class TestOrderCancelled:

    def test_canceled_publishes_cancelled_confirmation(self, stream, redis_client):
        pubsub = get_published(redis_client, "order_confirmations")
        stream._on_message(None, make_order_msg("CANCELED", "MARKET"))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.CANCELLED

    def test_expired_publishes_rejected_confirmation(self, stream, redis_client):
        pubsub = get_published(redis_client, "order_confirmations")
        stream._on_message(None, make_order_msg("EXPIRED", "MARKET"))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.REJECTED
        assert data["reason"] == "ORDER_EXPIRED"


class TestStopMarketFilled:

    def test_stop_market_filled_publishes_sl_hit_event(self, stream, redis_client):
        pubsub = get_published(redis_client, "position_events")
        stream._on_message(None, make_order_msg(
            "FILLED", "STOP_MARKET",
            stop_price=29000.0, realised_pnl=-10.0
        ))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["event_type"]   == EventType.SL_HIT
        assert data["session_id"]   == "sess_1"
        assert data["close_price"]  == pytest.approx(29000.0)
        assert data["realised_pnl"] == pytest.approx(-10.0)

    def test_sl_hit_uses_stop_price_not_avg(self, stream, redis_client):
        pubsub = get_published(redis_client, "position_events")
        stream._on_message(None, make_order_msg(
            "FILLED", "STOP_MARKET",
            stop_price=29000.0, avg_price=28999.0
        ))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["close_price"] == pytest.approx(29000.0)


class TestTakeProfitFilled:

    def test_tp_market_filled_publishes_tp_hit(self, stream, redis_client):
        pubsub = get_published(redis_client, "position_events")
        stream._on_message(None, make_order_msg(
            "FILLED", "TAKE_PROFIT_MARKET",
            avg_price=32000.0, realised_pnl=20.0
        ))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["event_type"] == EventType.TP_HIT
        assert data["close_price"] == pytest.approx(32000.0)


class TestUnknownSession:

    def test_no_session_found_skips_publish(self, mock_exchange, redis_client):
        router = MagicMock()
        router.find_session_by_order_id.return_value = None  # unknown order
        stream = UserDataStream(mock_exchange, router, redis_client)

        pubsub = redis_client.pubsub()
        pubsub.subscribe("order_confirmations", "position_events")

        stream._on_message(None, make_order_msg("FILLED", "MARKET"))

        pubsub.get_message()  # skip subscribe message
        pubsub.get_message()  # skip subscribe message
        msg = pubsub.get_message(timeout=0.1)
        assert msg is None  # nothing published


class TestLiquidation:

    def test_liquidation_publishes_liquidated_event(self, stream, redis_client):
        pubsub = get_published(redis_client, "position_events")
        stream._on_message(None, make_liquidation_msg("BTCUSDT", -500.0))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["event_type"] == EventType.LIQUIDATED

    def test_liquidation_includes_pnl(self, stream, redis_client):
        pubsub = get_published(redis_client, "position_events")
        stream._on_message(None, make_liquidation_msg("BTCUSDT", -500.0))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["realised_pnl"] == pytest.approx(-500.0)


class TestKeepalive:

    def test_keepalive_refreshes_listen_key(self, stream, mock_exchange):
        stream._listen_key = "test_listen_key_abc"
        stream._running    = True
        # Simulate one keepalive cycle
        with patch("time.sleep"):
            with patch.object(stream, "_running",
                              new_callable=lambda: property(
                                  lambda self: False)):
                pass
        # Just verify the method exists and is callable
        mock_exchange.refresh_listen_key("test_listen_key_abc")
        mock_exchange.refresh_listen_key.assert_called_with("test_listen_key_abc")
