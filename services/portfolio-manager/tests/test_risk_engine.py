"""
tests/test_risk_engine.py
==========================
Tests for RiskEngine — all pre-trade checks and position sizing.
"""

import pytest
from unittest.mock import MagicMock
from core.risk_engine import RiskEngine, TradeSpec
from core.capital_manager import CapitalManager
from core.position_manager import PositionManager
from core.circuit_breaker import CircuitBreaker
from core.metrics_tracker import MetricsTracker


CAPITAL = 10_000.0
ALLOCS  = {"EMA_CROSSOVER_V1": 0.40}


@pytest.fixture
def capital(redis_client):
    return CapitalManager(redis_client, CAPITAL, ALLOCS)


@pytest.fixture
def positions(redis_client):
    return PositionManager(redis_client)


@pytest.fixture
def breaker(redis_client):
    return CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)


@pytest.fixture
def metrics(redis_client):
    return MetricsTracker(CAPITAL, redis_client)


@pytest.fixture
def risk(capital, positions, breaker, metrics):
    return RiskEngine(
        capital_manager    = capital,
        position_manager   = positions,
        circuit_breaker    = breaker,
        metrics_tracker    = metrics,
        max_daily_dd_pct   = 5.0,
        max_overall_dd_pct = 20.0,
    )


@pytest.fixture
def valid_spec():
    """A trade spec that should pass all risk checks."""
    return TradeSpec(
        strategy       = "EMA_CROSSOVER_V1",
        symbol         = "BTCUSDT",
        interval       = "4h",
        side           = "LONG",
        entry_price    = 30_000.0,
        sl_pct         = 2.0,
        risk_pct       = 1.0,
        leverage       = 10,
        max_positions  = 1,
        min_notional   = 100.0,
        qty_precision  = 3,
        step_size      = 0.001,
    )


class TestAllChecksPass:

    def test_can_open_returns_allowed_true(self, risk, valid_spec):
        result = risk.can_open(valid_spec)
        assert result.allowed is True
        assert result.spec is not None

    def test_approved_spec_has_quantity(self, risk, valid_spec):
        result = risk.can_open(valid_spec)
        assert result.spec.quantity > 0

    def test_approved_spec_has_notional(self, risk, valid_spec):
        result = risk.can_open(valid_spec)
        assert result.spec.notional_usdt > 0

    def test_approved_spec_has_capital_to_block(self, risk, valid_spec):
        result = risk.can_open(valid_spec)
        assert result.spec.capital_to_block > 0


class TestPositionSizing:

    def test_sizing_formula(self, risk, valid_spec):
        # strategy_capital = 4000, risk_pct=1% → risk_amount=40
        # sl_distance = 30000 * 2% = 600
        # qty = 40 / 600 = 0.0666... → snapped to step 0.001 → 0.066
        result = risk.can_open(valid_spec)
        assert result.spec.quantity == pytest.approx(0.066, abs=0.001)

    def test_sizing_notional(self, risk, valid_spec):
        result = risk.can_open(valid_spec)
        # 0.066 * 30000 = 1980
        assert result.spec.notional_usdt == pytest.approx(1980.0, abs=1.0)

    def test_sizing_capital_to_block_is_notional_over_leverage(self, risk, valid_spec):
        result = risk.can_open(valid_spec)
        expected_margin = result.spec.notional_usdt / valid_spec.leverage
        assert result.spec.capital_to_block == pytest.approx(expected_margin, abs=0.01)

    def test_step_size_snapping(self, risk, valid_spec):
        # raw qty may not be a multiple of step_size=0.001
        result = risk.can_open(valid_spec)
        qty = result.spec.quantity
        remainder = round(qty % valid_spec.step_size, 6)
        assert remainder == pytest.approx(0.0, abs=1e-9)

    def test_zero_sl_pct_returns_blocked(self, risk, valid_spec):
        valid_spec.sl_pct = 0.0
        result = risk.can_open(valid_spec)
        assert result.allowed is False


class TestRejectionReasons:

    def test_emergency_stop_blocks(self, risk, valid_spec, breaker):
        breaker.set_emergency_stop(True)
        result = risk.can_open(valid_spec)
        assert result.allowed is False
        assert "EMERGENCY_STOP" in result.reason

    def test_daily_drawdown_blocks(self, risk, valid_spec, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -600.0)  # >5%
        result = risk.can_open(valid_spec)
        assert result.allowed is False
        assert "DAILY_DRAWDOWN" in result.reason

    def test_overall_drawdown_blocks(self, risk, valid_spec, metrics):
        # Set _max_drawdown_pct directly (the field overall_drawdown_pct() reads)
        # and mock daily_drawdown_pct to 0 so only the overall check fires.
        from unittest.mock import patch as _patch
        metrics._max_drawdown_pct = 25.0  # exceeds the 20% overall limit
        with _patch.object(metrics, "daily_drawdown_pct", return_value=0.0):
            result = risk.can_open(valid_spec)
        assert result.allowed is False
        assert "OVERALL_DRAWDOWN" in result.reason

    def test_circuit_breaker_blocks(self, risk, valid_spec, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        result = risk.can_open(valid_spec)
        assert result.allowed is False
        assert "CIRCUIT_BREAKER" in result.reason

    def test_max_positions_blocks(self, risk, valid_spec, positions, filled_position):
        positions.add(filled_position)
        result = risk.can_open(valid_spec)
        assert result.allowed is False
        assert "MAX_POSITIONS" in result.reason

    def test_min_notional_blocks(self, risk, valid_spec):
        valid_spec.min_notional = 999_999.0  # impossibly high
        result = risk.can_open(valid_spec)
        assert result.allowed is False
        assert "MIN_NOTIONAL" in result.reason

    def test_insufficient_capital_blocks(self, risk, valid_spec, capital):
        # Block almost all capital
        capital.block("EMA_CROSSOVER_V1", "sess_drain", 3999.0)
        valid_spec.sl_pct = 0.001  # forces very large position
        result = risk.can_open(valid_spec)
        assert result.allowed is False