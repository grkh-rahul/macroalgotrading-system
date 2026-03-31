"""
tests/test_circuit_breaker.py
==============================
Tests for CircuitBreaker — consecutive loss tracking, cooldowns,
portfolio-level breakers, and Redis persistence.
"""

import pytest
from datetime import datetime, timezone, timedelta
from unittest.mock import patch
from core.circuit_breaker import CircuitBreaker


@pytest.fixture
def breaker(redis_client):
    return CircuitBreaker(
        redis_client           = redis_client,
        max_consecutive_losses = 3,
        cooldown_minutes       = 60,
        max_daily_dd_pct       = 5.0,
        max_overall_dd_pct     = 20.0,
    )


class TestSymbolBreaker:

    def test_trading_allowed_initially(self, breaker):
        assert breaker.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is True

    def test_single_loss_does_not_trip(self, breaker):
        breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert breaker.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is True

    def test_win_resets_consecutive_count(self, breaker):
        breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT",  200.0)  # win resets
        breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert breaker.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is True

    def test_max_consecutive_losses_trips_breaker(self, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert breaker.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is False

    def test_breaker_does_not_affect_other_symbols(self, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert breaker.trading_allowed("EMA_CROSSOVER_V1", "ETHUSDT") is True

    def test_breaker_does_not_affect_other_strategies(self, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert breaker.trading_allowed("OTHER_STRAT", "BTCUSDT") is True

    def test_cooldown_expiry_auto_resets(self, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        # Simulate cooldown expired by patching _now() to return future time
        future = datetime.now(timezone.utc) + timedelta(hours=2)
        with patch("core.circuit_breaker._now", return_value=future):
            assert breaker.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is True

    def test_breaker_still_active_within_cooldown(self, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        # 30 minutes later — still within 60 min cooldown
        soon = datetime.now(timezone.utc) + timedelta(minutes=30)
        with patch("core.circuit_breaker._now", return_value=soon):
            assert breaker.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is False


class TestPortfolioBreaker:

    def test_portfolio_trading_allowed_initially(self, breaker):
        assert breaker.portfolio_trading_allowed() is True

    def test_daily_breach_blocks_portfolio(self, breaker):
        breaker.check_drawdowns(daily_dd_pct=6.0, overall_dd_pct=0.0)
        assert breaker.portfolio_trading_allowed() is False

    def test_overall_breach_blocks_portfolio(self, breaker):
        breaker.check_drawdowns(daily_dd_pct=0.0, overall_dd_pct=25.0)
        assert breaker.portfolio_trading_allowed() is False

    def test_emergency_stop_blocks_portfolio(self, breaker):
        breaker.set_emergency_stop(True)
        assert breaker.portfolio_trading_allowed() is False

    def test_emergency_stop_can_be_cleared(self, breaker):
        breaker.set_emergency_stop(True)
        breaker.set_emergency_stop(False)
        assert breaker.portfolio_trading_allowed() is True

    def test_within_limits_allows_trading(self, breaker):
        breaker.check_drawdowns(daily_dd_pct=4.0, overall_dd_pct=15.0)
        assert breaker.portfolio_trading_allowed() is True

    def test_reset_daily_breach(self, breaker):
        breaker.check_drawdowns(daily_dd_pct=6.0, overall_dd_pct=0.0)
        breaker.reset_daily_breach()
        assert breaker.portfolio_trading_allowed() is True

    def test_reset_overall_breach(self, breaker):
        breaker.check_drawdowns(daily_dd_pct=0.0, overall_dd_pct=25.0)
        breaker.reset_overall_breach()
        assert breaker.portfolio_trading_allowed() is True

    def test_daily_reset_at_midnight(self, breaker):
        breaker.check_drawdowns(daily_dd_pct=6.0, overall_dd_pct=0.0)
        tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
        with patch("core.circuit_breaker._now", return_value=tomorrow):
            breaker.check_drawdowns(daily_dd_pct=1.0, overall_dd_pct=0.0)
            assert breaker.portfolio_trading_allowed() is True


class TestPersistence:

    def test_persist_writes_to_redis(self, breaker, redis_client):
        breaker.set_emergency_stop(True)
        import json
        blob = redis_client.get("pm:circuit_breakers")
        assert blob is not None
        data = json.loads(blob)
        assert data["emergency"] is True

    def test_load_from_redis_restores_emergency(self, redis_client):
        b1 = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        b1.set_emergency_stop(True)

        b2 = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        b2.load_from_redis()
        assert b2.emergency_stop is True

    def test_load_from_redis_restores_daily_breach(self, redis_client):
        b1 = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        b1.check_drawdowns(daily_dd_pct=6.0, overall_dd_pct=0.0)

        b2 = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        b2.load_from_redis()
        assert b2.portfolio_trading_allowed() is False

    def test_load_from_redis_restores_symbol_breakers(self, redis_client):
        b1 = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        for _ in range(3):
            b1.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)

        b2 = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        b2.load_from_redis()
        assert b2.trading_allowed("EMA_CROSSOVER_V1", "BTCUSDT") is False

    def test_load_from_redis_no_data_is_silent(self, redis_client):
        b = CircuitBreaker(redis_client, 3, 60, 5.0, 20.0)
        b.load_from_redis()  # should not raise
        assert b.portfolio_trading_allowed() is True


class TestStatus:

    def test_status_dict_structure(self, breaker):
        s = breaker.status()
        assert "emergency_stop" in s
        assert "daily_breach" in s
        assert "overall_breach" in s
        assert "active_symbol_count" in s
        assert "active_symbol_breakers" in s

    def test_status_shows_tripped_breakers(self, breaker):
        for _ in range(3):
            breaker.record_outcome("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        s = breaker.status()
        assert s["active_symbol_count"] == 1
