"""
tests/test_signal_validator.py
===============================
Unit tests for SignalValidator.

Covers:
  - BUY/SELL below MIN_CONFIDENCE rejected
  - BUY/SELL at/above threshold accepted
  - Cooldown blocks second entry within window
  - Cooldown allows entry after window expires
  - Cooldown isolated per pair
  - Dedup blocks same action twice in a row
  - Dedup allows BUY → SELL → BUY sequence
  - HOLD always passes regardless of confidence/cooldown/dedup
  - stats() counts are accurate
  - reset_pair() clears state
  - No CLOSE_LONG / CLOSE_SHORT — those actions no longer exist
"""

import sys
import os
import unittest
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from engine.base_strategy import Signal
from engine.signal_validator import SignalValidator


def _signal(action="BUY", confidence=0.9, strategy="S",
            symbol="BTCUSDT", interval="1m",
            opposite_signal_closes=True) -> Signal:
    return Signal(
        strategy=strategy, symbol=symbol, interval=interval,
        action=action, confidence=confidence, reason="test",
        opposite_signal_closes=opposite_signal_closes,
        sl_price=48000.0, sl_pct=1.5,
    )


class TestConfidenceGate(unittest.TestCase):

    def setUp(self):
        self.v = SignalValidator()

    def test_below_threshold_rejected(self):
        self.assertIsNone(
            self.v.validate(_signal("BUY", confidence=0.50),
                            min_confidence=0.65, cooldown_s=0)
        )

    def test_at_threshold_accepted(self):
        self.assertIsNotNone(
            self.v.validate(_signal("BUY", confidence=0.65),
                            min_confidence=0.65, cooldown_s=0)
        )

    def test_above_threshold_accepted(self):
        self.assertIsNotNone(
            self.v.validate(_signal("BUY", confidence=0.90),
                            min_confidence=0.65, cooldown_s=0)
        )

    def test_sell_below_threshold_rejected(self):
        self.assertIsNone(
            self.v.validate(_signal("SELL", confidence=0.40),
                            min_confidence=0.65, cooldown_s=0)
        )


class TestCooldown(unittest.TestCase):

    def setUp(self):
        self.v = SignalValidator()

    def test_second_entry_within_cooldown_rejected(self):
        self.v.validate(_signal("BUY"),  min_confidence=0.5, cooldown_s=60)
        result = self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=60)
        self.assertIsNone(result)

    def test_zero_cooldown_allows_immediate_second_entry(self):
        self.v.validate(_signal("BUY"),  min_confidence=0.5, cooldown_s=0)
        result = self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=0)
        self.assertIsNotNone(result)

    def test_entry_allowed_after_cooldown_expires(self):
        self.v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=60)
        # Backdate last signal time to simulate expiry
        key = "S__BTCUSDT__1m"
        self.v._last_entry_time[key] = (
            datetime.now(timezone.utc) - timedelta(seconds=120)
        )
        result = self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=60)
        self.assertIsNotNone(result)

    def test_cooldown_isolated_per_pair(self):
        self.v.validate(_signal("BUY", symbol="BTCUSDT"),
                        min_confidence=0.5, cooldown_s=300)
        result = self.v.validate(_signal("BUY", symbol="ETHUSDT"),
                                 min_confidence=0.5, cooldown_s=300)
        self.assertIsNotNone(result)

    def test_cooldown_isolated_per_strategy(self):
        self.v.validate(_signal("BUY", strategy="STRAT_A"),
                        min_confidence=0.5, cooldown_s=300)
        result = self.v.validate(_signal("BUY", strategy="STRAT_B"),
                                 min_confidence=0.5, cooldown_s=300)
        self.assertIsNotNone(result)


class TestDeduplication(unittest.TestCase):

    def setUp(self):
        self.v = SignalValidator()

    def test_same_action_twice_rejected(self):
        self.v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        result = self.v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        self.assertIsNone(result)

    def test_alternating_buy_sell_accepted(self):
        r1 = self.v.validate(_signal("BUY"),  min_confidence=0.5, cooldown_s=0)
        r2 = self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=0)
        self.assertIsNotNone(r1)
        self.assertIsNotNone(r2)

    def test_buy_sell_buy_all_accepted(self):
        for action in ["BUY", "SELL", "BUY"]:
            r = self.v.validate(_signal(action), min_confidence=0.5, cooldown_s=0)
            self.assertIsNotNone(r, f"{action} was rejected unexpectedly")

    def test_sell_sell_second_rejected(self):
        self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=0)
        result = self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=0)
        self.assertIsNone(result)


class TestHoldBypass(unittest.TestCase):
    """HOLD signals bypass all rules."""

    def setUp(self):
        self.v = SignalValidator()

    def test_hold_bypasses_confidence(self):
        s = Signal(strategy="S", symbol="BTCUSDT", interval="1m",
                   action="HOLD", confidence=0.0, reason="r")
        result = self.v.validate(s, min_confidence=0.99, cooldown_s=3600)
        self.assertIsNotNone(result)

    def test_hold_twice_in_row_accepted(self):
        for _ in range(2):
            s = Signal(strategy="S", symbol="BTCUSDT", interval="1m",
                       action="HOLD", confidence=0.0, reason="r")
            result = self.v.validate(s, min_confidence=0.5, cooldown_s=0)
            self.assertIsNotNone(result)

    def test_hold_does_not_affect_entry_dedup(self):
        """HOLD between two BUYs should not prevent the second BUY from
        being deduplicated."""
        self.v.validate(_signal("BUY"),  min_confidence=0.5, cooldown_s=0)
        # HOLD in between
        s = Signal(strategy="S", symbol="BTCUSDT", interval="1m",
                   action="HOLD", confidence=1.0, reason="r")
        self.v.validate(s, min_confidence=0.5, cooldown_s=0)
        # Second BUY still should be deduped
        result = self.v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        self.assertIsNone(result)


class TestOppositeSignalCloses(unittest.TestCase):
    """
    opposite_signal_closes affects portfolio-manager behaviour, not the
    validator. The validator only checks action string for dedup, not
    the flag. These tests confirm the flag passes through unchanged.
    """

    def setUp(self):
        self.v = SignalValidator()

    def test_osc_true_passes_through(self):
        s = _signal("BUY", opposite_signal_closes=True)
        result = self.v.validate(s, min_confidence=0.5, cooldown_s=0)
        self.assertIsNotNone(result)
        self.assertTrue(result.opposite_signal_closes)

    def test_osc_false_passes_through(self):
        s = _signal("BUY", opposite_signal_closes=False)
        result = self.v.validate(s, min_confidence=0.5, cooldown_s=0)
        self.assertIsNotNone(result)
        self.assertFalse(result.opposite_signal_closes)


class TestStats(unittest.TestCase):

    def setUp(self):
        self.v = SignalValidator()

    def test_accepted_count(self):
        self.v.validate(_signal("BUY"),  min_confidence=0.5, cooldown_s=0)
        self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=0)
        self.assertEqual(self.v.stats()["accepted"], 2)

    def test_rejected_confidence_count(self):
        self.v.validate(_signal("BUY", confidence=0.2),
                        min_confidence=0.5, cooldown_s=0)
        self.assertEqual(self.v.stats()["rejected_confidence"], 1)

    def test_rejected_cooldown_count(self):
        self.v.validate(_signal("BUY"),  min_confidence=0.5, cooldown_s=300)
        self.v.validate(_signal("SELL"), min_confidence=0.5, cooldown_s=300)
        self.assertEqual(self.v.stats()["rejected_cooldown"], 1)

    def test_rejected_dedup_count(self):
        self.v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        self.v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        self.assertEqual(self.v.stats()["rejected_dedup"], 1)


class TestResetPair(unittest.TestCase):

    def test_reset_clears_cooldown(self):
        v = SignalValidator()
        v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=3600)
        v.reset_pair("S", "BTCUSDT", "1m")
        result = v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=3600)
        self.assertIsNotNone(result)

    def test_reset_clears_dedup(self):
        v = SignalValidator()
        v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        v.reset_pair("S", "BTCUSDT", "1m")
        result = v.validate(_signal("BUY"), min_confidence=0.5, cooldown_s=0)
        self.assertIsNotNone(result)

    def test_reset_only_affects_target_pair(self):
        v = SignalValidator()
        v.validate(_signal("BUY", symbol="BTCUSDT"), min_confidence=0.5, cooldown_s=3600)
        v.validate(_signal("BUY", symbol="ETHUSDT"), min_confidence=0.5, cooldown_s=3600)
        v.reset_pair("S", "BTCUSDT", "1m")
        # BTCUSDT should now accept again
        r_btc = v.validate(_signal("BUY", symbol="BTCUSDT"),
                            min_confidence=0.5, cooldown_s=3600)
        # ETHUSDT still blocked
        r_eth = v.validate(_signal("BUY", symbol="ETHUSDT"),
                            min_confidence=0.5, cooldown_s=3600)
        self.assertIsNotNone(r_btc)
        self.assertIsNone(r_eth)


if __name__ == "__main__":
    unittest.main(verbosity=2)