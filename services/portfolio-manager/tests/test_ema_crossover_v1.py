"""
tests/test_ema_crossover_v1.py
"""

import json
import pytest
from unittest.mock import MagicMock, patch
from core.position import PositionSide, PositionStatus
from core.position_manager import PositionManager
from core.candle_store import CandleStore
from handlers.base_handler import HandlerContext
from core.risk_engine import RiskCheckResult, TradeSpec


MOCK_SYMBOL_CONFIG = {
    "BTCUSDT": {
        "leverage": 10, "min_notional_usdt": 100.0,
        "price_precision": 1, "qty_precision": 3,
        "tick_size": 0.1, "step_size": 0.001,
    },
    "ETHUSDT": {
        "leverage": 10, "min_notional_usdt": 20.0,
        "price_precision": 2, "qty_precision": 3,
        "tick_size": 0.01, "step_size": 0.001,
    },
}

MOCK_STRATEGY_SYMBOL_CONFIG = {
    "EMA_CROSSOVER_V1": {
        ("BTCUSDT", "4h"): {
            "mode": "BOTH", "risk_pct": 1.0,
            "max_positions": 1, "enabled": True,
        },
        ("ETHUSDT", "4h"): {
            "mode": "LONG_ONLY", "risk_pct": 1.0,
            "max_positions": 1, "enabled": True,
        },
    },
}


@pytest.fixture(autouse=True)
def patch_configs():
    with patch("handlers.ema_crossover_v1.SYMBOL_CONFIG",          MOCK_SYMBOL_CONFIG), \
         patch("handlers.ema_crossover_v1.STRATEGY_SYMBOL_CONFIG",  MOCK_STRATEGY_SYMBOL_CONFIG):
        yield


@pytest.fixture
def handler(redis_client):
    from handlers.ema_crossover_v1 import EmaCrossoverV1Handler
    h = EmaCrossoverV1Handler()
    h._redis = redis_client
    return h


def make_ctx(redis_client, positions=None):
    candles = CandleStore()
    candles.on_candle("BTCUSDT", "4h",
        {"open": 30000, "high": 30500, "low": 29500, "close": 30000})
    candles.on_candle("ETHUSDT", "4h",
        {"open": 2000, "high": 2050, "low": 1950, "close": 2000})

    # Use a real TradeSpec dataclass — NOT a MagicMock — so it can be used as spec
    sized_spec = TradeSpec(
        strategy="EMA_CROSSOVER_V1", symbol="BTCUSDT", interval="4h",
        side="LONG", entry_price=30000.0, sl_pct=2.0, risk_pct=1.0,
        leverage=10, max_positions=1, min_notional=100.0,
        qty_precision=3, step_size=0.001,
        quantity=0.01, notional_usdt=300.0, capital_to_block=30.0,
    )

    risk_mock = MagicMock()
    # Use the real RiskCheckResult dataclass — avoids InvalidSpecError
    risk_mock.can_open.return_value = RiskCheckResult(allowed=True, spec=sized_spec)

    capital_mock = MagicMock()
    capital_mock.block.return_value = True
    capital_mock._buckets = {
        "EMA_CROSSOVER_V1": MagicMock(
            total_allocated=4000.0, committed=0.0, blocked=0.0
        )
    }

    gateway_mock = MagicMock()
    gateway_mock.send_open_long.return_value   = "req_open_long"
    gateway_mock.send_open_short.return_value  = "req_open_short"
    gateway_mock.send_close_long.return_value  = "req_close_long"
    gateway_mock.send_close_short.return_value = "req_close_short"

    if positions is None:
        positions = PositionManager(redis_client)

    return HandlerContext(
        positions = positions,
        capital   = capital_mock,
        risk      = risk_mock,
        gateway   = gateway_mock,
        candles   = candles,
        metrics   = MagicMock(),
        circuit   = MagicMock(),
    )


class TestHoldSignal:

    def test_hold_signal_does_nothing(self, handler, redis_client, buy_signal):
        ctx = make_ctx(redis_client)
        hold_signal = dict(buy_signal)
        hold_signal["action"] = "HOLD"
        handler.on_signal(hold_signal, ctx)
        ctx.gateway.send_open_long.assert_not_called()
        ctx.gateway.send_open_short.assert_not_called()


class TestBuySignal:

    def test_buy_no_existing_opens_long(self, handler, redis_client, buy_signal):
        ctx = make_ctx(redis_client)
        handler.on_signal(buy_signal, ctx)
        ctx.gateway.send_open_long.assert_called_once()

    def test_buy_with_existing_short_closes_first(
            self, handler, redis_client, buy_signal, filled_short):
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(buy_signal, ctx)
        ctx.gateway.send_close_short.assert_called_once()
        ctx.gateway.send_open_long.assert_not_called()

    def test_buy_with_existing_short_queues_flip(
            self, handler, redis_client, buy_signal, filled_short):
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(buy_signal, ctx)
        assert handler.has_pending_flip("BTCUSDT", "4h") is True

    def test_buy_unknown_symbol_does_nothing(self, handler, redis_client, buy_signal):
        ctx = make_ctx(redis_client)
        unknown_signal = dict(buy_signal)
        unknown_signal["symbol"] = "XRPUSDT"
        handler.on_signal(unknown_signal, ctx)
        ctx.gateway.send_open_long.assert_not_called()


class TestSellSignal:

    def test_sell_both_mode_no_long_opens_short(
            self, handler, redis_client, sell_signal):
        ctx = make_ctx(redis_client)
        handler.on_signal(sell_signal, ctx)
        ctx.gateway.send_open_short.assert_called_once()

    def test_sell_both_mode_with_long_closes_and_queues_short(
            self, handler, redis_client, sell_signal, filled_position):
        positions = PositionManager(redis_client)
        positions.add(filled_position)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(sell_signal, ctx)
        ctx.gateway.send_close_long.assert_called_once()
        ctx.gateway.send_open_short.assert_not_called()
        assert handler.has_pending_flip("BTCUSDT", "4h") is True

    def test_sell_long_only_with_long_closes_no_short(
            self, handler, redis_client, filled_position):
        eth_long = filled_position
        eth_long.symbol = "ETHUSDT"
        positions = PositionManager(redis_client)
        positions.add(eth_long)
        ctx = make_ctx(redis_client, positions=positions)
        eth_sell = {
            "signal_id": "sig_eth_sell", "strategy": "EMA_CROSSOVER_V1",
            "symbol": "ETHUSDT", "interval": "4h", "action": "SELL",
            "sl_pct": 2.0, "opposite_signal_closes": True,
            "produced_at": "2024-01-01T00:00:00+00:00",
        }
        handler.on_signal(eth_sell, ctx)
        ctx.gateway.send_close_long.assert_called_once()
        ctx.gateway.send_open_short.assert_not_called()
        assert handler.has_pending_flip("ETHUSDT", "4h") is False

    def test_sell_long_only_no_existing_long_is_ignored(
            self, handler, redis_client):
        ctx = make_ctx(redis_client)
        eth_sell = {
            "signal_id": "sig_eth_sell2", "strategy": "EMA_CROSSOVER_V1",
            "symbol": "ETHUSDT", "interval": "4h", "action": "SELL",
            "sl_pct": 2.0, "opposite_signal_closes": True,
            "produced_at": "2024-01-01T00:00:00+00:00",
        }
        handler.on_signal(eth_sell, ctx)
        ctx.gateway.send_open_short.assert_not_called()
        ctx.gateway.send_close_long.assert_not_called()


class TestFlipLifecycle:

    def test_flip_completion_opens_opposite_side(
            self, handler, redis_client, buy_signal, filled_short):
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(buy_signal, ctx)
        handler.on_close_confirmed_for_flip("BTCUSDT", "4h", ctx)
        ctx.gateway.send_open_long.assert_called_once()

    def test_flip_removed_after_completion(
            self, handler, redis_client, buy_signal, filled_short):
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(buy_signal, ctx)
        handler.on_close_confirmed_for_flip("BTCUSDT", "4h", ctx)
        assert handler.has_pending_flip("BTCUSDT", "4h") is False

    def test_close_confirmed_no_flip_is_noop(self, handler, redis_client):
        ctx = make_ctx(redis_client)
        handler.on_close_confirmed_for_flip("BTCUSDT", "4h", ctx)
        ctx.gateway.send_open_long.assert_not_called()
        ctx.gateway.send_open_short.assert_not_called()

    def test_has_pending_flip_false_initially(self, handler):
        assert handler.has_pending_flip("BTCUSDT", "4h") is False


class TestFlipPersistence:

    def test_flip_persisted_to_redis(
            self, handler, redis_client, buy_signal, filled_short):
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(buy_signal, ctx)
        blob = redis_client.get("pm:pending_flips:EMA_CROSSOVER_V1")
        assert blob is not None
        data = json.loads(blob)
        assert len(data) == 1

    def test_flip_removed_from_redis_after_consumption(
            self, handler, redis_client, buy_signal, filled_short):
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        handler.on_signal(buy_signal, ctx)
        handler.on_close_confirmed_for_flip("BTCUSDT", "4h", ctx)
        blob = redis_client.get("pm:pending_flips:EMA_CROSSOVER_V1")
        data = json.loads(blob) if blob else {}
        assert len(data) == 0

    def test_restore_pending_flips_from_redis(
            self, redis_client, buy_signal, filled_short):
        from handlers.ema_crossover_v1 import EmaCrossoverV1Handler
        h1 = EmaCrossoverV1Handler()
        h1._redis = redis_client
        positions = PositionManager(redis_client)
        positions.add(filled_short)
        ctx = make_ctx(redis_client, positions=positions)
        h1.on_signal(buy_signal, ctx)

        h2 = EmaCrossoverV1Handler()
        h2.restore_pending_flips(redis_client)
        assert h2.has_pending_flip("BTCUSDT", "4h") is True