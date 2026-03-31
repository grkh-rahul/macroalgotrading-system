"""
tests/test_position_manager.py
================================
Tests for PositionManager — CRUD, queries, and Redis persistence.
"""

import pytest
from core.position import Position, PositionSide, PositionStatus
from core.position_manager import PositionManager


@pytest.fixture
def pm(redis_client):
    return PositionManager(redis_client)


class TestAddAndGet:

    def test_add_and_get(self, pm, sample_position):
        pm.add(sample_position)
        found = pm.get(sample_position.session_id)
        assert found is not None
        assert found.session_id == sample_position.session_id

    def test_get_unknown_returns_none(self, pm):
        assert pm.get("nonexistent_session") is None

    def test_add_persists_to_redis(self, pm, sample_position, redis_client):
        pm.add(sample_position)
        blob = redis_client.hget("pm:positions", sample_position.session_id)
        assert blob is not None

    def test_update_persists_mutation(self, pm, sample_position, redis_client):
        pm.add(sample_position)
        sample_position.mark_order_sent("req_001")
        pm.update(sample_position)
        blob = redis_client.hget("pm:positions", sample_position.session_id)
        restored = Position.from_json(blob)
        assert restored.status == PositionStatus.ORDER_SENT

    def test_update_closed_archives_to_separate_hash(self, pm, filled_position, redis_client):
        pm.add(filled_position)
        filled_position.mark_closed(31000.0, 10.0, "SL_HIT")
        pm.update(filled_position)
        # Should be in archive, not main hash
        assert redis_client.hget("pm:positions",        filled_position.session_id) is None
        assert redis_client.hget("pm:positions:closed", filled_position.session_id) is not None

    def test_remove_clears_from_memory(self, pm, sample_position):
        pm.add(sample_position)
        pm.remove(sample_position.session_id)
        assert pm.get(sample_position.session_id) is None


class TestQueries:

    def test_get_all_live_includes_active(self, pm, filled_position):
        pm.add(filled_position)
        live = pm.get_all_live()
        assert any(p.session_id == filled_position.session_id for p in live)

    def test_get_all_live_excludes_closed(self, pm, filled_position):
        pm.add(filled_position)
        filled_position.mark_closed(31000.0, 10.0, "SL_HIT")
        pm.update(filled_position)
        live = pm.get_all_live()
        assert not any(p.session_id == filled_position.session_id for p in live)

    def test_get_active_returns_exchange_active(self, pm, filled_position):
        pm.add(filled_position)
        active = pm.get_active()
        assert any(p.session_id == filled_position.session_id for p in active)

    def test_get_active_excludes_capital_blocked(self, pm, sample_position):
        pm.add(sample_position)  # CAPITAL_BLOCKED
        active = pm.get_active()
        assert not any(p.session_id == sample_position.session_id for p in active)

    def test_get_open_for_matches_strategy_symbol_interval(self, pm, filled_position):
        pm.add(filled_position)
        result = pm.get_open_for("EMA_CROSSOVER_V1", "BTCUSDT", "4h")
        assert len(result) == 1
        assert result[0].session_id == filled_position.session_id

    def test_get_open_for_no_match(self, pm, filled_position):
        pm.add(filled_position)
        result = pm.get_open_for("EMA_CROSSOVER_V1", "ETHUSDT", "4h")
        assert result == []

    def test_get_active_side_long(self, pm, filled_position):
        pm.add(filled_position)
        side = pm.get_active_side("EMA_CROSSOVER_V1", "BTCUSDT", "4h")
        assert side == PositionSide.LONG

    def test_get_active_side_none_when_no_position(self, pm):
        assert pm.get_active_side("EMA_CROSSOVER_V1", "BTCUSDT", "4h") is None

    def test_get_active_side_none_when_only_blocked(self, pm, sample_position):
        pm.add(sample_position)  # CAPITAL_BLOCKED is not in active side check
        assert pm.get_active_side("EMA_CROSSOVER_V1", "BTCUSDT", "4h") is None

    def test_count_open_for(self, pm, filled_position):
        pm.add(filled_position)
        assert pm.count_open_for("EMA_CROSSOVER_V1", "BTCUSDT", "4h") == 1

    def test_count_open_for_zero(self, pm):
        assert pm.count_open_for("EMA_CROSSOVER_V1", "BTCUSDT", "4h") == 0

    def test_get_by_request_id(self, pm, sample_position):
        sample_position.mark_order_sent("req_find_me")
        pm.add(sample_position)
        found = pm.get_by_request_id("req_find_me")
        assert found is not None
        assert found.session_id == sample_position.session_id

    def test_get_by_request_id_not_found(self, pm):
        assert pm.get_by_request_id("req_ghost") is None

    def test_get_by_exchange_order_id(self, pm, sample_position):
        sample_position.mark_accepted("exchange_order_999")
        pm.add(sample_position)
        found = pm.get_by_exchange_order_id("exchange_order_999")
        assert found is not None

    def test_get_by_strategy(self, pm, filled_position):
        pm.add(filled_position)
        result = pm.get_by_strategy("EMA_CROSSOVER_V1")
        assert len(result) == 1


class TestLoadFromRedis:

    def test_load_returns_live_positions(self, redis_client):
        pm1 = PositionManager(redis_client)
        pos = Position(
            strategy="EMA_CROSSOVER_V1", symbol="BTCUSDT",
            interval="4h", side=PositionSide.LONG
        )
        pos.mark_order_sent("req_001")
        pos.mark_accepted("ex_001")
        pos.mark_filled(0.01, 30000.0)
        pm1.add(pos)
        pm1.update(pos)

        pm2 = PositionManager(redis_client)
        live = pm2.load_from_redis()
        assert len(live) == 1
        assert live[0].session_id == pos.session_id

    def test_load_skips_closed_positions(self, redis_client):
        pm1 = PositionManager(redis_client)
        pos = Position(
            strategy="EMA_CROSSOVER_V1", symbol="BTCUSDT",
            interval="4h", side=PositionSide.LONG
        )
        pos.mark_filled(0.01, 30000.0)
        pos.mark_closed(31000.0, 10.0, "SL_HIT")
        pm1.add(pos)
        pm1.update(pos)

        pm2 = PositionManager(redis_client)
        live = pm2.load_from_redis()
        assert live == []


class TestSummary:

    def test_summary_structure(self, pm, filled_position):
        pm.add(filled_position)
        s = pm.summary()
        assert "total_tracked" in s
        assert "live" in s
        assert "by_status" in s

    def test_summary_counts(self, pm, redis_client):
        from core.position import Position, PositionSide
        # Create two independent positions with distinct session_ids
        pos1 = Position(strategy="EMA_CROSSOVER_V1", symbol="BTCUSDT",
                        interval="4h", side=PositionSide.LONG)
        pos2 = Position(strategy="EMA_CROSSOVER_V1", symbol="ETHUSDT",
                        interval="4h", side=PositionSide.SHORT)
        pm.add(pos1)
        pm.add(pos2)
        s = pm.summary()
        assert s["total_tracked"] == 2