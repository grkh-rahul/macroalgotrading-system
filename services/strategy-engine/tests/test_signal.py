"""
tests/test_signal.py
=====================
Unit tests for the Signal dataclass and BaseStrategy.signal() factory.

Covers:
  - All fields present in to_dict()
  - Default fields auto-populated (signal_id, produced_at)
  - opposite_signal_closes defaults to True
  - opposite_signal_closes=False is respected
  - Entry signals carry sl/trail/partial fields
  - confidence clamped to 0.0 – 1.0
  - action is uppercased
  - __repr__ shows key info
  - No CLOSE_LONG / CLOSE_SHORT in action vocabulary
"""

import sys
import os
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from engine.base_strategy import Signal, BaseStrategy


class _StubStrategy(BaseStrategy):
    NAME       = "STUB"
    PAIRS      = [("BTCUSDT", "1m")]
    INDICATORS = []
    LOOKBACK   = 10

    def on_candle(self, symbol, interval, candle, indicators, candle_df):
        return None


class TestSignalDefaults(unittest.TestCase):

    def _make(self, **kwargs):
        defaults = dict(
            strategy="S", symbol="BTCUSDT", interval="1m",
            action="BUY", confidence=0.8, reason="test",
        )
        defaults.update(kwargs)
        return Signal(**defaults)

    def test_signal_id_auto_generated(self):
        s1, s2 = self._make(), self._make()
        self.assertIsNotNone(s1.signal_id)
        self.assertNotEqual(s1.signal_id, s2.signal_id)

    def test_produced_at_is_utc_string(self):
        s = self._make()
        dt = datetime.fromisoformat(s.produced_at.replace("Z", "+00:00"))
        self.assertIsNotNone(dt)

    def test_opposite_signal_closes_defaults_true(self):
        s = self._make()
        self.assertTrue(s.opposite_signal_closes)

    def test_opposite_signal_closes_false_respected(self):
        s = self._make(opposite_signal_closes=False)
        self.assertFalse(s.opposite_signal_closes)

    def test_optional_risk_fields_default_none(self):
        s = self._make()
        for f in ["sl_price", "sl_pct", "tp_price", "tp_pct"]:
            self.assertIsNone(getattr(s, f), f"{f} should default to None")

    def test_optional_trail_fields_default_none(self):
        s = self._make()
        for f in ["trail_type", "trail_atr_mult", "trail_atr_period", "trail_fixed_pct"]:
            self.assertIsNone(getattr(s, f), f"{f} should default to None")

    def test_optional_partial_fields_default_none(self):
        s = self._make()
        for f in ["partial_at_r", "partial_close_pct"]:
            self.assertIsNone(getattr(s, f), f"{f} should default to None")

    def test_bool_fields_default_false(self):
        s = self._make()
        self.assertFalse(s.trailing)
        self.assertFalse(s.partial_exit)

    def test_extras_defaults_empty_dict(self):
        self.assertEqual(self._make().extras, {})


class TestSignalToDict(unittest.TestCase):

    def test_all_keys_present(self):
        s = Signal(
            strategy="EMA", symbol="BTCUSDT", interval="4h",
            action="BUY", confidence=0.9, reason="cross",
            opposite_signal_closes=True,
            sl_price=48000.0, sl_pct=1.5,
            trailing=True, trail_type="atr",
            trail_atr_mult=3.5, trail_atr_period=14,
            partial_exit=True, partial_at_r=1.0, partial_close_pct=0.5,
        )
        d = s.to_dict()
        expected = [
            "strategy", "symbol", "interval", "action", "confidence", "reason",
            "opposite_signal_closes",
            "sl_price", "sl_pct", "tp_price", "tp_pct",
            "trailing", "trail_type", "trail_atr_mult",
            "trail_atr_period", "trail_fixed_pct",
            "partial_exit", "partial_at_r", "partial_close_pct",
            "signal_id", "produced_at", "candle_open_time", "extras",
        ]
        for key in expected:
            self.assertIn(key, d, f"Missing key: {key}")

    def test_opposite_signal_closes_in_dict(self):
        s = Signal(
            strategy="S", symbol="BTCUSDT", interval="1m",
            action="BUY", confidence=0.8, reason="r",
            opposite_signal_closes=False,
        )
        self.assertFalse(s.to_dict()["opposite_signal_closes"])

    def test_values_round_trip(self):
        s = Signal(
            strategy="EMA", symbol="ETHUSDT", interval="4h",
            action="SELL", confidence=0.75, reason="death cross",
            opposite_signal_closes=True,
            sl_price=3200.0, sl_pct=2.1,
            trailing=True, trail_type="atr",
            trail_atr_mult=5.0, trail_atr_period=14,
            partial_exit=True, partial_at_r=3.0, partial_close_pct=0.5,
        )
        d = s.to_dict()
        self.assertEqual(d["action"],          "SELL")
        self.assertTrue(d["opposite_signal_closes"])
        self.assertAlmostEqual(d["sl_pct"],    2.1)
        self.assertAlmostEqual(d["trail_atr_mult"], 5.0)
        self.assertAlmostEqual(d["partial_at_r"],   3.0)

    def test_none_fields_serialise_as_none(self):
        s = Signal(
            strategy="S", symbol="BTCUSDT", interval="1m",
            action="BUY", confidence=0.8, reason="r",
        )
        d = s.to_dict()
        self.assertIsNone(d["sl_price"])
        self.assertIsNone(d["tp_price"])
        self.assertIsNone(d["trail_type"])


class TestSignalActionHandling(unittest.TestCase):

    def setUp(self):
        self.stub = _StubStrategy()

    def test_action_uppercased(self):
        s = self.stub.signal(action="buy", confidence=0.8, reason="r",
                             symbol="BTCUSDT", interval="1m")
        self.assertEqual(s.action, "BUY")

    def test_confidence_clamped_above_1(self):
        s = self.stub.signal(action="BUY", confidence=1.5, reason="r",
                             symbol="BTCUSDT", interval="1m")
        self.assertEqual(s.confidence, 1.0)

    def test_confidence_clamped_below_0(self):
        s = self.stub.signal(action="BUY", confidence=-0.3, reason="r",
                             symbol="BTCUSDT", interval="1m")
        self.assertEqual(s.confidence, 0.0)

    def test_strategy_name_set_from_class(self):
        s = self.stub.signal(action="BUY", confidence=0.8, reason="r",
                             symbol="BTCUSDT", interval="1m")
        self.assertEqual(s.strategy, "STUB")

    def test_no_close_long_action(self):
        """CLOSE_LONG is not a valid action in the new vocabulary."""
        s = self.stub.signal(action="CLOSE_LONG", confidence=1.0, reason="r",
                             symbol="BTCUSDT", interval="1m")
        # action is uppercased but the validator will reject it —
        # confirm it is NOT treated as BUY or SELL
        self.assertNotIn(s.action, {"BUY", "SELL", "HOLD"})


class TestSignalFactory(unittest.TestCase):

    def setUp(self):
        self.stub = _StubStrategy()

    def test_entry_signal_with_all_params(self):
        s = self.stub.signal(
            action="BUY", confidence=0.9, reason="golden cross",
            symbol="BTCUSDT", interval="4h",
            opposite_signal_closes=True,
            sl_price=48000.0, sl_pct=1.5,
            tp_price=52000.0, tp_pct=2.5,
            trailing=True, trail_type="atr",
            trail_atr_mult=3.5, trail_atr_period=14,
            partial_exit=True, partial_at_r=1.0, partial_close_pct=0.5,
            candle_open_time="2026-01-01T00:00:00",
            extras={"ema_50": 50100.0},
        )
        self.assertEqual(s.action,                   "BUY")
        self.assertTrue(s.opposite_signal_closes)
        self.assertAlmostEqual(s.sl_price,           48000.0)
        self.assertTrue(s.trailing)
        self.assertEqual(s.trail_type,               "atr")
        self.assertAlmostEqual(s.trail_atr_mult,     3.5)
        self.assertEqual(s.trail_atr_period,         14)
        self.assertTrue(s.partial_exit)
        self.assertAlmostEqual(s.partial_at_r,       1.0)
        self.assertAlmostEqual(s.partial_close_pct,  0.5)
        self.assertEqual(s.extras["ema_50"],         50100.0)

    def test_opposite_signal_closes_false(self):
        s = self.stub.signal(
            action="BUY", confidence=0.7, reason="r",
            symbol="BTCUSDT", interval="4h",
            opposite_signal_closes=False,
            sl_price=48000.0, sl_pct=1.5,
        )
        self.assertFalse(s.opposite_signal_closes)


class TestSignalRepr(unittest.TestCase):

    def test_repr_contains_key_fields(self):
        s = Signal(
            strategy="EMA", symbol="BTCUSDT", interval="4h",
            action="BUY", confidence=0.85, reason="cross",
            opposite_signal_closes=True,
            trailing=True, trail_type="atr", trail_atr_mult=3.5,
            partial_exit=True, partial_at_r=1.0, partial_close_pct=0.5,
        )
        r = repr(s)
        self.assertIn("EMA",     r)
        self.assertIn("BTCUSDT", r)
        self.assertIn("BUY",     r)
        self.assertIn("0.85",    r)
        self.assertIn("atr",     r)
        self.assertIn("3.5",     r)
        self.assertIn("flip",    r)   # opposite_signal_closes shown as "flip"


if __name__ == "__main__":
    unittest.main(verbosity=2)