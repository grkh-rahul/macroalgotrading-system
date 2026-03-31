"""
tests/test_metrics_tracker.py
==============================
Tests for MetricsTracker — P&L, drawdown, persistence.
"""

import json
import pytest
from unittest.mock import patch
from datetime import datetime, timezone, timedelta
from core.metrics_tracker import MetricsTracker


CAPITAL = 10_000.0


@pytest.fixture
def metrics(redis_client):
    return MetricsTracker(initial_capital=CAPITAL, redis_client=redis_client)


class TestInitialState:

    def test_current_capital(self, metrics):
        assert metrics.current_capital() == pytest.approx(CAPITAL)

    def test_daily_drawdown_zero(self, metrics):
        assert metrics.daily_drawdown_pct() == 0.0

    def test_overall_drawdown_zero(self, metrics):
        assert metrics.overall_drawdown_pct() == 0.0


class TestRecordTrade:

    def test_record_win_updates_capital(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        assert metrics.current_capital() == pytest.approx(10_100.0)

    def test_record_loss_reduces_capital(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert metrics.current_capital() == pytest.approx(9_900.0)

    def test_win_rate_after_two_wins_one_loss(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -50.0)
        summary = metrics.summary()
        assert summary["overall"]["win_rate"] == pytest.approx(66.67, abs=0.01)

    def test_total_pnl_accumulates(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -30.0)
        assert metrics.summary()["overall"]["total_pnl"] == pytest.approx(70.0)

    def test_profit_factor_no_losses(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        # With no losses, profit_factor returns inf
        assert metrics.summary()["overall"]["profit_factor"] == float("inf")

    def test_profit_factor_with_losses(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 200.0)
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -100.0)
        assert metrics.summary()["overall"]["profit_factor"] == pytest.approx(2.0)

    def test_per_strategy_tracked_separately(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        metrics.record_trade("OTHER_STRAT",      "BTCUSDT", 50.0)
        s = metrics.summary()
        assert s["by_strategy"]["EMA_CROSSOVER_V1"]["trades"] == 1
        assert s["by_strategy"]["OTHER_STRAT"]["trades"] == 1

    def test_per_symbol_tracked_separately(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        metrics.record_trade("EMA_CROSSOVER_V1", "ETHUSDT", -20.0)
        s = metrics.summary()
        assert s["by_symbol"]["BTCUSDT"]["trades"] == 1
        assert s["by_symbol"]["ETHUSDT"]["trades"] == 1


class TestDrawdown:

    def test_daily_drawdown_zero_on_profit(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 200.0)
        assert metrics.daily_drawdown_pct() == 0.0

    def test_daily_drawdown_calculation(self, metrics):
        # -500 loss on 10000 start = 5%
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -500.0)
        assert metrics.daily_drawdown_pct() == pytest.approx(5.0)

    def test_daily_drawdown_partial_recovery(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -500.0)
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 200.0)
        # net = -300 / 10000 = 3%
        assert metrics.daily_drawdown_pct() == pytest.approx(3.0)

    def test_overall_drawdown_tracks_peak(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 1000.0)  # peak = 11000
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -2000.0) # now 9000
        # dd = (11000 - 9000) / 11000 ≈ 18.18%
        assert metrics.overall_drawdown_pct() == pytest.approx(18.18, abs=0.01)

    def test_overall_drawdown_zero_when_at_peak(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 500.0)
        assert metrics.overall_drawdown_pct() == 0.0

    def test_update_capital_updates_peak(self, metrics):
        metrics.update_capital(15_000.0)
        assert metrics.current_capital() == pytest.approx(15_000.0)
        # With higher capital, previous peak is now exceeded
        assert metrics.overall_drawdown_pct() == 0.0


class TestDailyRoll:

    def test_daily_roll_resets_day_start(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -200.0)
        # Simulate day change by patching _today_str
        from core.metrics_tracker import _today_str
        tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")
        with patch("core.metrics_tracker._today_str", return_value=tomorrow):
            metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 50.0)
            # After day roll, day_start is the capital at roll time
            # No losses today so daily dd = 0
            assert metrics.daily_drawdown_pct() == 0.0


class TestPersistence:

    def test_persist_writes_to_redis(self, metrics, redis_client):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -200.0)
        blob = redis_client.get("pm:metrics")
        assert blob is not None
        data = json.loads(blob)
        assert "capital" in data
        assert "peak_capital" in data
        assert "daily_pnl" in data

    def test_load_from_redis_restores_capital(self, redis_client):
        m1 = MetricsTracker(CAPITAL, redis_client)
        m1.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 500.0)

        m2 = MetricsTracker(CAPITAL, redis_client)
        found = m2.load_from_redis()
        assert found is True
        assert m2.current_capital() == pytest.approx(10_500.0)

    def test_load_from_redis_restores_drawdown(self, redis_client):
        m1 = MetricsTracker(CAPITAL, redis_client)
        m1.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 1000.0)   # peak=11000
        m1.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -2000.0)  # now=9000

        m2 = MetricsTracker(CAPITAL, redis_client)
        m2.load_from_redis()
        assert m2.overall_drawdown_pct() == pytest.approx(18.18, abs=0.01)

    def test_load_from_redis_restores_daily_pnl(self, redis_client):
        m1 = MetricsTracker(CAPITAL, redis_client)
        m1.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", -300.0)

        m2 = MetricsTracker(CAPITAL, redis_client)
        m2.load_from_redis()
        assert m2.daily_drawdown_pct() == pytest.approx(3.0)

    def test_load_from_redis_no_data_returns_false(self, redis_client):
        m = MetricsTracker(CAPITAL, redis_client)
        assert m.load_from_redis() is False

    def test_no_redis_persist_is_silent(self):
        m = MetricsTracker(CAPITAL, redis_client=None)
        m.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        assert m.current_capital() == pytest.approx(10_100.0)


class TestSummary:

    def test_summary_has_all_sections(self, metrics):
        s = metrics.summary()
        assert "capital" in s
        assert "overall" in s
        assert "by_strategy" in s
        assert "by_symbol" in s
        assert "daily_pnl" in s

    def test_summary_capital_section(self, metrics):
        c = metrics.summary()["capital"]
        assert "current" in c
        assert "peak" in c
        assert "max_drawdown_pct" in c
        assert "daily_dd_pct" in c

    def test_sharpe_with_insufficient_data(self, metrics):
        metrics.record_trade("EMA_CROSSOVER_V1", "BTCUSDT", 100.0)
        # Only 1 return → sharpe = 0
        assert metrics.summary()["overall"]["sharpe"] == 0.0
