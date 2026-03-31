"""
tests/test_app_signal_flow.py
==============================
Tests for signal deduplication, stale signal rejection,
circuit breaker gating, and the interval helper in app.py.
"""

import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone, timedelta


class TestIntervalToSeconds:
    """Test the _interval_to_seconds static helper."""

    def _convert(self, interval):
        from app import PortfolioManager
        return PortfolioManager._interval_to_seconds(interval)

    def test_minutes(self):
        assert self._convert("1m")  == 60.0
        assert self._convert("15m") == 900.0

    def test_hours(self):
        assert self._convert("1h")  == 3600.0
        assert self._convert("4h")  == 14400.0

    def test_days(self):
        assert self._convert("1d")  == 86400.0

    def test_weeks(self):
        assert self._convert("1w")  == 604800.0

    def test_invalid_returns_default(self):
        # Completely unparseable string (no numeric prefix at all)
        assert self._convert("bad") == 3600.0

    def test_unknown_unit_with_valid_number(self):
        # "5x" — valid number "5" * default 3600 = 18000, not 3600
        # The code uses units.get(last_char, 3600), so unknown unit = 3600/unit
        assert self._convert("5x") == pytest.approx(18000.0)


class TestSignalDeduplication:
    """Test that duplicate signal_ids are rejected."""

    @pytest.fixture
    def pm(self, redis_client):
        """Create a minimal PortfolioManager with mocked components."""
        with patch("app.redis.Redis", return_value=redis_client), \
             patch("app.CapitalManager"), \
             patch("app.CircuitBreaker"), \
             patch("app.MetricsTracker"), \
             patch("app.PositionManager"), \
             patch("app.RiskEngine"), \
             patch("app.RedisGateway"), \
             patch("app.TrailManager"), \
             patch("app.PartialManager"), \
             patch("app.Reconciler"), \
             patch("app.Alerter"), \
             patch("app.CandleStore"):
            from app import PortfolioManager
            pm = PortfolioManager.__new__(PortfolioManager)
            pm._redis   = redis_client
            pm._circuit = MagicMock()
            pm._circuit.portfolio_trading_allowed.return_value = True
            pm._handlers = {}
            pm._ctx      = MagicMock()
            return pm

    def test_first_signal_passes_dedup(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        signal = {
            "signal_id":  "unique_sig_001",
            "strategy":   "EMA_CROSSOVER_V1",
            "symbol":     "BTCUSDT",
            "interval":   "4h",
            "action":     "BUY",
            "produced_at": datetime.now(timezone.utc).isoformat(),
        }
        pm._on_trading_signal(signal)
        handler.on_signal.assert_called_once()

    def test_duplicate_signal_id_rejected(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        signal = {
            "signal_id":  "dup_sig_001",
            "strategy":   "EMA_CROSSOVER_V1",
            "symbol":     "BTCUSDT",
            "interval":   "4h",
            "action":     "BUY",
            "produced_at": datetime.now(timezone.utc).isoformat(),
        }
        pm._on_trading_signal(signal)
        pm._on_trading_signal(signal)   # second time — should be rejected
        assert handler.on_signal.call_count == 1

    def test_signal_without_signal_id_always_passes(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        signal = {
            "strategy":    "EMA_CROSSOVER_V1",
            "symbol":      "BTCUSDT",
            "interval":    "4h",
            "action":      "BUY",
            "produced_at": datetime.now(timezone.utc).isoformat(),
        }
        pm._on_trading_signal(signal)
        pm._on_trading_signal(signal)
        assert handler.on_signal.call_count == 2

    def test_different_signal_ids_both_pass(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        for i in range(3):
            signal = {
                "signal_id":  f"sig_{i:03d}",
                "strategy":   "EMA_CROSSOVER_V1",
                "symbol":     "BTCUSDT",
                "interval":   "4h",
                "action":     "BUY",
                "produced_at": datetime.now(timezone.utc).isoformat(),
            }
            pm._on_trading_signal(signal)
        assert handler.on_signal.call_count == 3


class TestStaleSignalRejection:

    @pytest.fixture
    def pm(self, redis_client):
        with patch("app.redis.Redis", return_value=redis_client), \
             patch("app.CapitalManager"), \
             patch("app.CircuitBreaker"), \
             patch("app.MetricsTracker"), \
             patch("app.PositionManager"), \
             patch("app.RiskEngine"), \
             patch("app.RedisGateway"), \
             patch("app.TrailManager"), \
             patch("app.PartialManager"), \
             patch("app.Reconciler"), \
             patch("app.Alerter"), \
             patch("app.CandleStore"):
            from app import PortfolioManager
            pm = PortfolioManager.__new__(PortfolioManager)
            pm._redis   = redis_client
            pm._circuit = MagicMock()
            pm._circuit.portfolio_trading_allowed.return_value = True
            pm._handlers = {}
            pm._ctx      = MagicMock()
            return pm

    def test_fresh_signal_passes(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        signal = {
            "signal_id":   "fresh_001",
            "strategy":    "EMA_CROSSOVER_V1",
            "symbol":      "BTCUSDT",
            "interval":    "4h",
            "action":      "BUY",
            "produced_at": datetime.now(timezone.utc).isoformat(),
        }
        pm._on_trading_signal(signal)
        handler.on_signal.assert_called_once()

    def test_stale_signal_rejected(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        stale_time = datetime.now(timezone.utc) - timedelta(hours=5)
        signal = {
            "signal_id":   "stale_001",
            "strategy":    "EMA_CROSSOVER_V1",
            "symbol":      "BTCUSDT",
            "interval":    "4h",
            "action":      "BUY",
            "produced_at": stale_time.isoformat(),
        }
        pm._on_trading_signal(signal)
        handler.on_signal.assert_not_called()

    def test_signal_just_within_window_passes(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        recent = datetime.now(timezone.utc) - timedelta(hours=3, minutes=59)
        signal = {
            "signal_id":   "recent_001",
            "strategy":    "EMA_CROSSOVER_V1",
            "symbol":      "BTCUSDT",
            "interval":    "4h",
            "action":      "BUY",
            "produced_at": recent.isoformat(),
        }
        pm._on_trading_signal(signal)
        handler.on_signal.assert_called_once()

    def test_missing_produced_at_passes(self, pm):
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        signal = {
            "signal_id":  "no_ts_001",
            "strategy":   "EMA_CROSSOVER_V1",
            "symbol":     "BTCUSDT",
            "interval":   "4h",
            "action":     "BUY",
        }
        pm._on_trading_signal(signal)
        handler.on_signal.assert_called_once()


class TestCircuitBreakerGating:

    @pytest.fixture
    def pm(self, redis_client):
        with patch("app.redis.Redis", return_value=redis_client), \
             patch("app.CapitalManager"), \
             patch("app.CircuitBreaker"), \
             patch("app.MetricsTracker"), \
             patch("app.PositionManager"), \
             patch("app.RiskEngine"), \
             patch("app.RedisGateway"), \
             patch("app.TrailManager"), \
             patch("app.PartialManager"), \
             patch("app.Reconciler"), \
             patch("app.Alerter"), \
             patch("app.CandleStore"):
            from app import PortfolioManager
            pm = PortfolioManager.__new__(PortfolioManager)
            pm._redis   = redis_client
            pm._circuit = MagicMock()
            pm._handlers = {}
            pm._ctx      = MagicMock()
            return pm

    def test_circuit_breaker_active_blocks_signal(self, pm):
        pm._circuit.portfolio_trading_allowed.return_value = False
        handler = MagicMock()
        pm._handlers["EMA_CROSSOVER_V1"] = handler
        signal = {
            "signal_id":   "blocked_001",
            "strategy":    "EMA_CROSSOVER_V1",
            "symbol":      "BTCUSDT",
            "interval":    "4h",
            "action":      "BUY",
            "produced_at": datetime.now(timezone.utc).isoformat(),
        }
        pm._on_trading_signal(signal)
        handler.on_signal.assert_not_called()

    def test_no_handler_for_strategy_is_ignored(self, pm):
        pm._circuit.portfolio_trading_allowed.return_value = True
        pm._handlers = {}
        signal = {
            "signal_id":   "no_handler_001",
            "strategy":    "UNKNOWN_STRATEGY",
            "symbol":      "BTCUSDT",
            "interval":    "4h",
            "action":      "BUY",
            "produced_at": datetime.now(timezone.utc).isoformat(),
        }
        pm._on_trading_signal(signal)  # should not raise