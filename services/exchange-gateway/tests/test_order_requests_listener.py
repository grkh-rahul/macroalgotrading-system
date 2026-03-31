"""
tests/test_order_requests_listener.py
=======================================
Tests for OrderRequestsListener — request routing, confirmation
publishing, rejection handling, and reconcile responses.
"""

import json
import pytest
from unittest.mock import MagicMock, patch
from exchange.binance_futures import BinanceAPIError
from gateway.message_types import (
    ConfirmationStatus, RequestType,
    OrderRequest, ReconcileResponse,
)
from listeners.order_requests_listener import OrderRequestsListener


@pytest.fixture
def mock_router():
    r = MagicMock()
    r.open_long.return_value   = {"entry_order_id": 1001, "stop_order_id": 2001, "avg_price": 30000.0}
    r.open_short.return_value  = {"entry_order_id": 1002, "stop_order_id": 2002, "avg_price": 30000.0}
    r.close_long.return_value  = {"avg_price": 31000.0, "order_id": 1003}
    r.close_short.return_value = {"avg_price": 29000.0, "order_id": 1004}
    r.modify_stop.return_value = {"stop_order_id": 3001, "stop_price": 29500.0}
    r.cancel.return_value      = {"cancelled": True}
    r.get_session_side.return_value = "LONG"
    r.get_all_session_states.return_value = []
    return r


@pytest.fixture
def listener(redis_client, mock_router):
    return OrderRequestsListener(
        redis_client = redis_client,
        order_router = mock_router,
    )


def get_pubsub(redis_client, channel):
    pubsub = redis_client.pubsub()
    pubsub.subscribe(channel)
    pubsub.get_message()  # consume subscribe confirmation
    return pubsub


def make_request(req_type, session_id="sess_1", symbol="BTCUSDT",
                 quantity=0.01, stop_price=29000.0, leverage=10):
    return OrderRequest(
        type       = req_type,
        session_id = session_id,
        symbol     = symbol,
        strategy   = "EMA_CROSSOVER_V1",
        quantity   = quantity,
        stop_price = stop_price,
        leverage   = leverage,
    ).to_json()


class TestOpenLong:

    def test_routes_to_router_open_long(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_LONG)))
        mock_router.open_long.assert_called_once()

    def test_publishes_accepted_confirmation(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_LONG)))
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.ACCEPTED

    def test_accepted_confirmation_has_exchange_order_id(
            self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_LONG)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["exchange_order_id"] == "1001"

    def test_binance_error_publishes_rejected(self, listener, mock_router, redis_client):
        mock_router.open_long.side_effect = BinanceAPIError(-1111, "Bad qty")
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_LONG)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.REJECTED
        assert "BINANCE_-1111" in data["reason"]

    def test_unexpected_error_publishes_error_status(
            self, listener, mock_router, redis_client):
        mock_router.open_long.side_effect = RuntimeError("unexpected")
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_LONG)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.ERROR


class TestOpenShort:

    def test_routes_to_router_open_short(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_SHORT)))
        mock_router.open_short.assert_called_once()

    def test_publishes_accepted(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.OPEN_SHORT)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.ACCEPTED


class TestCloseLong:

    def test_routes_to_router_close_long(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.CLOSE_LONG)))
        mock_router.close_long.assert_called_once()

    def test_publishes_filled_with_avg_price(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.CLOSE_LONG)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"]         == ConfirmationStatus.FILLED
        assert data["avg_fill_price"] == pytest.approx(31000.0)


class TestCloseShort:

    def test_routes_to_router_close_short(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.CLOSE_SHORT)))
        mock_router.close_short.assert_called_once()

    def test_publishes_filled(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.CLOSE_SHORT)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.FILLED


class TestModifyStop:

    def test_routes_to_router_modify_stop(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.MODIFY_STOP)))
        mock_router.modify_stop.assert_called_once()

    def test_looks_up_session_side_before_modify(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.MODIFY_STOP)))
        mock_router.get_session_side.assert_called_once_with("sess_1")

    def test_publishes_stop_modified(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.MODIFY_STOP)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.STOP_MODIFIED


class TestCancel:

    def test_routes_to_router_cancel(self, listener, mock_router):
        listener._handle_order_request(json.loads(make_request(RequestType.CANCEL)))
        mock_router.cancel.assert_called_once()

    def test_publishes_cancelled(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        listener._handle_order_request(json.loads(make_request(RequestType.CANCEL)))
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["status"] == ConfirmationStatus.CANCELLED


class TestUnknownRequestType:

    def test_unknown_type_does_not_raise(self, listener):
        payload = {
            "type": "UNKNOWN_TYPE", "session_id": "sess_1",
            "symbol": "BTCUSDT", "strategy": "X",
            "request_id": "req_001", "sent_at": "2024-01-01T00:00:00+00:00",
        }
        listener._handle_order_request(payload)  # should not raise


class TestReconcile:

    def test_reconcile_calls_get_all_session_states(
            self, listener, mock_router):
        mock_router.get_all_session_states.return_value = []
        listener._handle_reconcile({
            "request_id": "rec_001",
            "session_ids": ["sess_1", "sess_2"],
        })
        mock_router.get_all_session_states.assert_called_once_with(
            ["sess_1", "sess_2"]
        )

    def test_reconcile_publishes_response(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "reconcile_responses")
        listener._handle_reconcile({
            "request_id": "rec_001",
            "session_ids": ["sess_1"],
        })
        msg = pubsub.get_message(timeout=0.1)
        assert msg is not None
        data = json.loads(msg["data"])
        assert data["request_id"] == "rec_001"

    def test_reconcile_response_includes_positions(
            self, listener, mock_router, redis_client):
        mock_router.get_all_session_states.return_value = [
            {"session_id": "sess_1", "symbol": "BTCUSDT",
             "side": "LONG", "status": "FILLED"}
        ]
        pubsub = get_pubsub(redis_client, "reconcile_responses")
        listener._handle_reconcile({
            "request_id": "rec_001",
            "session_ids": ["sess_1"],
        })
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert len(data["positions"]) == 1
        assert data["positions"][0]["session_id"] == "sess_1"

    def test_reconcile_empty_session_ids(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "reconcile_responses")
        listener._handle_reconcile({
            "request_id": "rec_002",
            "session_ids": [],
        })
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["positions"] == []


class TestConfirmationEchosRequestId:

    def test_request_id_echoed_in_confirmation(self, listener, redis_client):
        pubsub = get_pubsub(redis_client, "order_confirmations")
        req = json.loads(make_request(RequestType.OPEN_LONG))
        req["request_id"] = "req_echo_test_001"
        listener._handle_order_request(req)
        msg = pubsub.get_message(timeout=0.1)
        data = json.loads(msg["data"])
        assert data["request_id"] == "req_echo_test_001"
