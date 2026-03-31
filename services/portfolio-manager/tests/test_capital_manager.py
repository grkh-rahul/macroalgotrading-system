"""
tests/test_capital_manager.py
==============================
Tests for CapitalManager — block/commit/release lifecycle and persistence.
"""

import json
import pytest
from core.capital_manager import CapitalManager


ALLOCS = {"EMA_CROSSOVER_V1": 0.40, "_reserve": 0.10}
CAPITAL = 10_000.0


@pytest.fixture
def capital(redis_client):
    return CapitalManager(
        redis_client         = redis_client,
        initial_capital      = CAPITAL,
        strategy_allocations = ALLOCS,
    )


class TestInitialisation:

    def test_bucket_created_for_strategy(self, capital):
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(4000.0)

    def test_reserve_not_a_bucket(self, capital):
        assert capital.available_for("_reserve") == 0.0

    def test_total_capital(self, capital):
        assert capital.get_total_capital() == pytest.approx(CAPITAL)


class TestBlock:

    def test_block_reserves_capital(self, capital):
        ok = capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        assert ok is True
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(3500.0)

    def test_block_returns_false_on_insufficient(self, capital):
        ok = capital.block("EMA_CROSSOVER_V1", "sess_1", 5000.0)
        assert ok is False
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(4000.0)

    def test_block_unknown_strategy_returns_false(self, capital):
        ok = capital.block("UNKNOWN_STRAT", "sess_1", 100.0)
        assert ok is False

    def test_block_exactly_available_succeeds(self, capital):
        ok = capital.block("EMA_CROSSOVER_V1", "sess_1", 4000.0)
        assert ok is True
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(0.0)

    def test_multiple_blocks_cumulate(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        capital.block("EMA_CROSSOVER_V1", "sess_2", 500.0)
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(3000.0)

    def test_second_block_fails_when_budget_exhausted(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 3800.0)
        ok = capital.block("EMA_CROSSOVER_V1", "sess_2", 300.0)
        assert ok is False


class TestCommit:

    def test_commit_moves_blocked_to_committed(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        capital.commit("EMA_CROSSOVER_V1", "sess_1")
        b = capital._buckets["EMA_CROSSOVER_V1"]
        assert b.blocked   == pytest.approx(0.0)
        assert b.committed == pytest.approx(500.0)

    def test_commit_unknown_session_is_noop(self, capital):
        capital.commit("EMA_CROSSOVER_V1", "sess_ghost")
        b = capital._buckets["EMA_CROSSOVER_V1"]
        assert b.committed == 0.0

    def test_available_unchanged_after_commit(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        available_after_block = capital.available_for("EMA_CROSSOVER_V1")
        capital.commit("EMA_CROSSOVER_V1", "sess_1")
        assert capital.available_for("EMA_CROSSOVER_V1") == available_after_block


class TestRelease:

    def test_release_committed_with_profit(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        capital.commit("EMA_CROSSOVER_V1", "sess_1")
        capital.release("EMA_CROSSOVER_V1", "sess_1", realised_pnl=50.0)
        # available should be 4000 - 500 (blocked/committed) + 500 (back) + 50 (pnl)
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(4050.0)

    def test_release_committed_with_loss(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        capital.commit("EMA_CROSSOVER_V1", "sess_1")
        capital.release("EMA_CROSSOVER_V1", "sess_1", realised_pnl=-50.0)
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(3950.0)

    def test_release_blocked_no_fill(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        capital.release("EMA_CROSSOVER_V1", "sess_1", realised_pnl=0.0)
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(4000.0)

    def test_release_unknown_session_is_noop(self, capital):
        available_before = capital.available_for("EMA_CROSSOVER_V1")
        capital.release("EMA_CROSSOVER_V1", "sess_ghost", realised_pnl=999.0)
        assert capital.available_for("EMA_CROSSOVER_V1") == available_before

    def test_available_never_goes_negative(self, capital):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        capital.commit("EMA_CROSSOVER_V1", "sess_1")
        capital.release("EMA_CROSSOVER_V1", "sess_1", realised_pnl=-99999.0)
        assert capital.available_for("EMA_CROSSOVER_V1") >= 0.0


class TestPersistence:

    def test_persist_writes_to_redis(self, capital, redis_client):
        capital.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        blob = redis_client.get("pm:capital")
        assert blob is not None
        data = json.loads(blob)
        assert "buckets" in data
        assert "EMA_CROSSOVER_V1" in data["buckets"]

    def test_load_from_redis_restores_available(self, redis_client):
        # First instance — block some capital
        cap1 = CapitalManager(redis_client, CAPITAL, ALLOCS)
        cap1.block("EMA_CROSSOVER_V1", "sess_1", 500.0)
        cap1.commit("EMA_CROSSOVER_V1", "sess_1")

        # Second instance — should restore state
        cap2 = CapitalManager(redis_client, CAPITAL, ALLOCS)
        found = cap2.load_from_redis()
        assert found is True
        assert cap2.available_for("EMA_CROSSOVER_V1") == pytest.approx(3500.0)

    def test_load_from_redis_no_data_returns_false(self, redis_client):
        cap = CapitalManager(redis_client, CAPITAL, ALLOCS)
        result = cap.load_from_redis()
        assert result is False

    def test_load_from_redis_restores_blocked_map(self, redis_client):
        cap1 = CapitalManager(redis_client, CAPITAL, ALLOCS)
        cap1.block("EMA_CROSSOVER_V1", "sess_1", 500.0)

        cap2 = CapitalManager(redis_client, CAPITAL, ALLOCS)
        cap2.load_from_redis()
        # Should be able to commit the restored blocked amount
        cap2.commit("EMA_CROSSOVER_V1", "sess_1")
        assert cap2._buckets["EMA_CROSSOVER_V1"].committed == pytest.approx(500.0)


class TestSyncFromExchange:

    def test_sync_updates_total_capital(self, capital):
        capital.sync_from_exchange(12000.0)
        assert capital.get_total_capital() == pytest.approx(12000.0)

    def test_sync_redistributes_available(self, capital):
        capital.sync_from_exchange(20000.0)
        # 40% of 20000 = 8000
        assert capital.available_for("EMA_CROSSOVER_V1") == pytest.approx(8000.0)

    def test_sync_no_change_is_silent(self, capital):
        capital.sync_from_exchange(CAPITAL)
        assert capital.get_total_capital() == pytest.approx(CAPITAL)


class TestSummary:

    def test_summary_structure(self, capital):
        s = capital.summary()
        assert "total_capital" in s
        assert "buckets" in s
        assert "EMA_CROSSOVER_V1" in s["buckets"]
        b = s["buckets"]["EMA_CROSSOVER_V1"]
        assert "total_allocated" in b
        assert "available" in b
        assert "blocked" in b
        assert "committed" in b
