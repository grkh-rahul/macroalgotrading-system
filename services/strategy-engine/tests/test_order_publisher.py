"""
tests/test_order_publisher.py
==============================
Unit tests for OrderPublisher.

Redis is fully mocked — no actual Redis connection required.

Covers:
  - publish_signal() calls redis.publish on both correct channels
  - Both channels receive identical JSON payload
  - Payload is the full Signal.to_dict() — all fields present
  - opposite_signal_closes present in published payload
  - sl_price, sl_pct, trailing, partial fields all in payload
  - extras present in payload
  - stats() published counter increments on success
  - stats() error counter increments on failure
  - publish_signal() returns True on success, False on failure
  - heartbeat() calls redis.set with correct key and TTL
  - On ConnectionError, publisher reconnects and retries
  - published counter does NOT double-count (one signal = one count)
  - HOLD signal publishes correctly (no sl/trail fields required)
"""

import sys
import os
import json
import unittest
from unittest.mock import MagicMock, patch, call

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

# Mock the redis module before importing anything that depends on it
_mock_redis_module = MagicMock()
_mock_redis_module.ConnectionError = ConnectionError
sys.modules["redis"] = _mock_redis_module

from engine.base_strategy import Signal


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_signal(
    action              = "BUY",
    strategy            = "EMA_CROSSOVER_V1",
    symbol              = "BTCUSDT",
    interval            = "4h",
    confidence          = 1.0,
    opposite_signal_closes = True,
    sl_price            = 48000.0,
    sl_pct              = 2.125,
    tp_price            = 52000.0,
    tp_pct              = 2.125,
    trailing            = True,
    trail_type          = "atr",
    trail_atr_mult      = 3.5,
    trail_atr_period    = 14,
    partial_exit        = True,
    partial_at_r        = 1.0,
    partial_close_pct   = 0.5,
    extras              = None,
) -> Signal:
    return Signal(
        strategy               = strategy,
        symbol                 = symbol,
        interval               = interval,
        action                 = action,
        confidence             = confidence,
        reason                 = "test signal",
        opposite_signal_closes = opposite_signal_closes,
        sl_price               = sl_price,
        sl_pct                 = sl_pct,
        tp_price               = tp_price,
        tp_pct                 = tp_pct,
        trailing               = trailing,
        trail_type             = trail_type,
        trail_atr_mult         = trail_atr_mult,
        trail_atr_period       = trail_atr_period,
        partial_exit           = partial_exit,
        partial_at_r           = partial_at_r,
        partial_close_pct      = partial_close_pct,
        candle_open_time       = "2026-01-01T00:00:00+00:00",
        extras                 = extras or {"ema_50": 50100.0},
    )


def _make_publisher():
    """
    Build an OrderPublisher with a fully mocked Redis client.
    Returns (publisher, mock_redis_client).
    """
    from engine.order_publisher import OrderPublisher

    mock_client = MagicMock()
    mock_client.ping.return_value = True

    _mock_redis_module.Redis.return_value = mock_client
    publisher = OrderPublisher(host="localhost", port=6379)

    # Replace internal client with fresh mock for clean call tracking
    publisher._client = mock_client
    return publisher, mock_client


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestPublishChannels(unittest.TestCase):
    """Verify the correct channels are used."""

    def test_publishes_to_trading_signals_channel(self):
        pub, mock = _make_publisher()
        sig = _make_signal(symbol="BTCUSDT", interval="4h")
        pub.publish_signal(sig)

        calls = [str(c) for c in mock.publish.call_args_list]
        self.assertTrue(
            any("trading_signals:BTCUSDT:4h" in c for c in calls),
            "Expected publish to trading_signals:BTCUSDT:4h"
        )

    def test_publishes_to_strategy_orders_channel(self):
        pub, mock = _make_publisher()
        sig = _make_signal(strategy="EMA_CROSSOVER_V1")
        pub.publish_signal(sig)

        calls = [str(c) for c in mock.publish.call_args_list]
        self.assertTrue(
            any("strategy_orders:EMA_CROSSOVER_V1" in c for c in calls),
            "Expected publish to strategy_orders:EMA_CROSSOVER_V1"
        )

    def test_publishes_to_exactly_two_channels(self):
        pub, mock = _make_publisher()
        pub.publish_signal(_make_signal())
        self.assertEqual(mock.publish.call_count, 2)

    def test_channel_names_use_signal_symbol_and_interval(self):
        pub, mock = _make_publisher()
        sig = _make_signal(symbol="ETHUSDT", interval="1h",
                           strategy="MY_STRAT")
        pub.publish_signal(sig)

        published_channels = [c.args[0] for c in mock.publish.call_args_list]
        self.assertIn("trading_signals:ETHUSDT:1h",  published_channels)
        self.assertIn("strategy_orders:MY_STRAT",    published_channels)


class TestPublishPayload(unittest.TestCase):
    """Verify the published JSON contains all expected fields."""

    def _get_payload(self, signal):
        pub, mock = _make_publisher()
        pub.publish_signal(signal)
        # Both channels receive same payload — grab from first call
        raw_json = mock.publish.call_args_list[0].args[1]
        return json.loads(raw_json)

    def test_both_channels_receive_identical_payload(self):
        pub, mock = _make_publisher()
        pub.publish_signal(_make_signal())
        payload1 = json.loads(mock.publish.call_args_list[0].args[1])
        payload2 = json.loads(mock.publish.call_args_list[1].args[1])
        self.assertEqual(payload1, payload2)

    def test_payload_has_action(self):
        d = self._get_payload(_make_signal(action="BUY"))
        self.assertEqual(d["action"], "BUY")

    def test_payload_has_opposite_signal_closes(self):
        d = self._get_payload(_make_signal(opposite_signal_closes=True))
        self.assertIn("opposite_signal_closes", d)
        self.assertTrue(d["opposite_signal_closes"])

    def test_payload_opposite_signal_closes_false(self):
        d = self._get_payload(_make_signal(opposite_signal_closes=False))
        self.assertFalse(d["opposite_signal_closes"])

    def test_payload_has_sl_fields(self):
        d = self._get_payload(_make_signal(sl_price=48000.0, sl_pct=2.125))
        self.assertAlmostEqual(d["sl_price"], 48000.0)
        self.assertAlmostEqual(d["sl_pct"],   2.125)

    def test_payload_has_tp_fields(self):
        d = self._get_payload(_make_signal(tp_price=52000.0, tp_pct=3.0))
        self.assertAlmostEqual(d["tp_price"], 52000.0)
        self.assertAlmostEqual(d["tp_pct"],   3.0)

    def test_payload_has_trailing_fields(self):
        d = self._get_payload(_make_signal(
            trailing=True, trail_type="atr",
            trail_atr_mult=3.5, trail_atr_period=14
        ))
        self.assertTrue(d["trailing"])
        self.assertEqual(d["trail_type"],       "atr")
        self.assertAlmostEqual(d["trail_atr_mult"],   3.5)
        self.assertEqual(d["trail_atr_period"], 14)

    def test_payload_has_partial_fields(self):
        d = self._get_payload(_make_signal(
            partial_exit=True, partial_at_r=1.0, partial_close_pct=0.5
        ))
        self.assertTrue(d["partial_exit"])
        self.assertAlmostEqual(d["partial_at_r"],      1.0)
        self.assertAlmostEqual(d["partial_close_pct"], 0.5)

    def test_payload_has_extras(self):
        d = self._get_payload(_make_signal(extras={"ema_50": 71200.0}))
        self.assertIn("extras", d)
        self.assertAlmostEqual(d["extras"]["ema_50"], 71200.0)

    def test_payload_has_signal_id(self):
        d = self._get_payload(_make_signal())
        self.assertIn("signal_id", d)
        self.assertIsNotNone(d["signal_id"])

    def test_payload_has_produced_at(self):
        d = self._get_payload(_make_signal())
        self.assertIn("produced_at", d)
        self.assertIsNotNone(d["produced_at"])

    def test_payload_is_valid_json(self):
        pub, mock = _make_publisher()
        pub.publish_signal(_make_signal())
        raw = mock.publish.call_args_list[0].args[1]
        # Should not raise
        parsed = json.loads(raw)
        self.assertIsInstance(parsed, dict)

    def test_sell_signal_payload(self):
        """SELL signal has same structure — sl above close, osc=True."""
        d = self._get_payload(_make_signal(
            action="SELL",
            sl_price=52000.0, sl_pct=2.0,
            tp_price=48000.0, tp_pct=2.0,
            trail_atr_mult=5.0,
            partial_at_r=3.0,
        ))
        self.assertEqual(d["action"],           "SELL")
        self.assertTrue(d["opposite_signal_closes"])
        self.assertAlmostEqual(d["trail_atr_mult"], 5.0)
        self.assertAlmostEqual(d["partial_at_r"],   3.0)

    def test_hold_signal_payload(self):
        """HOLD signal publishes without sl/trail/partial fields set."""
        sig = Signal(
            strategy="S", symbol="BTCUSDT", interval="4h",
            action="HOLD", confidence=1.0, reason="informational",
        )
        d = self._get_payload(sig)
        self.assertEqual(d["action"],  "HOLD")
        self.assertIsNone(d["sl_price"])
        self.assertFalse(d["trailing"])
        self.assertFalse(d["partial_exit"])

    def test_no_metadata_key_in_payload(self):
        """Old 'metadata' key must not exist — replaced by typed fields."""
        d = self._get_payload(_make_signal())
        self.assertNotIn("metadata", d)

    def test_no_order_id_key_in_payload(self):
        """Old 'order_id' key must not exist — removed in redesign."""
        d = self._get_payload(_make_signal())
        self.assertNotIn("order_id", d)


class TestReturnValues(unittest.TestCase):

    def test_returns_true_on_success(self):
        pub, _ = _make_publisher()
        result = pub.publish_signal(_make_signal())
        self.assertTrue(result)

    def test_returns_false_on_redis_error(self):
        pub, mock = _make_publisher()
        mock.publish.side_effect = Exception("Redis down")
        result = pub.publish_signal(_make_signal())
        self.assertFalse(result)


class TestStats(unittest.TestCase):

    def test_published_increments_on_success(self):
        pub, _ = _make_publisher()
        pub.publish_signal(_make_signal())
        pub.publish_signal(_make_signal())
        self.assertEqual(pub.stats()["published"], 2)

    def test_published_does_not_double_count(self):
        """One signal → one count, even though it publishes to 2 channels."""
        pub, _ = _make_publisher()
        pub.publish_signal(_make_signal())
        self.assertEqual(pub.stats()["published"], 1)

    def test_error_counter_increments_on_failure(self):
        pub, mock = _make_publisher()
        mock.publish.side_effect = Exception("fail")
        pub.publish_signal(_make_signal())
        self.assertEqual(pub.stats()["errors"], 1)

    def test_published_not_incremented_on_failure(self):
        pub, mock = _make_publisher()
        mock.publish.side_effect = Exception("fail")
        pub.publish_signal(_make_signal())
        self.assertEqual(pub.stats()["published"], 0)

    def test_stats_keys_present(self):
        pub, _ = _make_publisher()
        s = pub.stats()
        self.assertIn("published", s)
        self.assertIn("errors",    s)
        # Old key must be gone
        self.assertNotIn("published_signals", s)
        self.assertNotIn("published_orders",  s)


class TestHeartbeat(unittest.TestCase):

    def test_heartbeat_calls_set(self):
        pub, mock = _make_publisher()
        pub.heartbeat()
        mock.set.assert_called_once()

    def test_heartbeat_uses_correct_key(self):
        pub, mock = _make_publisher()
        pub.heartbeat()
        key = mock.set.call_args.args[0]
        self.assertEqual(key, "strategy-engine:heartbeat")

    def test_heartbeat_sets_ttl_10(self):
        pub, mock = _make_publisher()
        pub.heartbeat()
        kwargs = mock.set.call_args.kwargs
        self.assertEqual(kwargs.get("ex"), 10)

    def test_heartbeat_value_is_iso_timestamp(self):
        from datetime import datetime
        pub, mock = _make_publisher()
        pub.heartbeat()
        value = mock.set.call_args.args[1]
        # Should parse as ISO datetime without error
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        self.assertIsNotNone(dt)

    def test_heartbeat_does_not_raise_on_redis_error(self):
        pub, mock = _make_publisher()
        mock.set.side_effect = Exception("Redis down")
        # Should log warning but not raise
        try:
            pub.heartbeat()
        except Exception as e:
            self.fail(f"heartbeat() raised unexpectedly: {e}")


class TestReconnect(unittest.TestCase):
    """Publisher reconnects transparently on ConnectionError."""

    def test_reconnects_and_retries_on_connection_error(self):
        from engine.order_publisher import OrderPublisher

        mock_client = MagicMock()
        mock_client.ping.return_value = True

        # First publish call raises ConnectionError, second succeeds
        mock_client.publish.side_effect = [
            ConnectionError("disconnected"),
            None,   # success on retry after reconnect
            None,   # second channel
        ]

        _mock_redis_module.Redis.return_value = mock_client
        pub = OrderPublisher(host="localhost", port=6379)
        pub._client = mock_client
        result = pub.publish_signal(_make_signal())
        self.assertTrue(result)


if __name__ == "__main__":
    unittest.main(verbosity=2)