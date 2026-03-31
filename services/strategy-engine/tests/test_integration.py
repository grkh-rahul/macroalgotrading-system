"""
tests/test_integration.py
==========================
Integration tests for the full strategy-engine pipeline.

Tests the complete flow:
  candle dict → CandleBuffer → FeatureEngine → EmaCrossoverV1
              → SignalValidator → MockPublisher

Redis is mocked — no actual Redis connection required.

Covers:
  - Golden cross series → BUY signal reaches publisher with all fields
  - Death cross series  → SELL signal reaches publisher
  - Flat market         → no signals published
  - Low confidence signal blocked by validator
  - Valid signal reaches publisher
  - BUY signal carries opposite_signal_closes=True
  - SELL signal carries opposite_signal_closes=True
  - No CLOSE_LONG / CLOSE_SHORT ever published
  - Signal to_dict() is fully JSON-serialisable
"""

import sys
import os
import json
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from engine.candle_buffer    import CandleBuffer
from engine.feature_engine   import FeatureEngine
from engine.signal_validator  import SignalValidator
from engine.base_strategy     import Signal
from tests.helpers import make_candle_series


# ── Mock publisher ────────────────────────────────────────────────────────────

class MockPublisher:
    def __init__(self):
        self.published = []

    def publish_signal(self, signal: Signal) -> bool:
        self.published.append(signal)
        return True


# ── Pipeline runner ───────────────────────────────────────────────────────────

def _run(candles, strategy, symbol="BTCUSDT", interval="4h"):
    """
    Push candles through the full pipeline.
    Returns MockPublisher — inspect .published for results.
    """
    buf       = CandleBuffer(symbol, interval, max_size=500)
    fe        = FeatureEngine()
    validator = SignalValidator()
    publisher = MockPublisher()

    for candle in candles:
        buf.append(candle)
        if not buf.ready(strategy.LOOKBACK):
            continue

        df      = fe.calculate(buf.to_dataframe(), strategy.INDICATORS)
        ind     = fe.latest_values(df, strategy.INDICATORS)
        raw_sig = strategy.on_candle(symbol, interval, candle, ind, df)

        if raw_sig is None:
            continue

        raw_sig.symbol   = raw_sig.symbol   or symbol
        raw_sig.interval = raw_sig.interval or interval

        validated = validator.validate(
            raw_sig,
            min_confidence = strategy.MIN_CONFIDENCE,
            cooldown_s     = strategy.COOLDOWN_S,
        )
        if validated:
            publisher.publish_signal(validated)

    return publisher


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestGoldenCrossPipeline(unittest.TestCase):

    def setUp(self):
        from strategies.ema_crossover_v1 import EmaCrossoverV1
        self.strategy = EmaCrossoverV1()
        down = make_candle_series(250, start_price=50000, trend=-0.0004, volatility=0.004)
        up   = make_candle_series(40,  start_price=down[-1]["close"], trend=0.012, volatility=0.002)
        for c in down + up:
            c["symbol"] = "BTCUSDT"
            c["timeframe"] = "4h"
        self.candles = down + up

    def test_produces_buy_signal(self):
        pub = _run(self.candles, self.strategy)
        buys = [s for s in pub.published if s.action == "BUY"]
        self.assertGreater(len(buys), 0)

    def test_buy_has_sl_price(self):
        pub  = _run(self.candles, self.strategy)
        buys = [s for s in pub.published if s.action == "BUY"]
        if buys:
            self.assertIsNotNone(buys[0].sl_price)
            self.assertGreater(buys[0].sl_price, 0)

    def test_buy_opposite_signal_closes_true(self):
        pub  = _run(self.candles, self.strategy)
        buys = [s for s in pub.published if s.action == "BUY"]
        if buys:
            self.assertTrue(buys[0].opposite_signal_closes)

    def test_buy_has_trailing_params(self):
        pub  = _run(self.candles, self.strategy)
        buys = [s for s in pub.published if s.action == "BUY"]
        if buys:
            sig = buys[0]
            self.assertTrue(sig.trailing)
            self.assertEqual(sig.trail_type, "atr")
            self.assertAlmostEqual(sig.trail_atr_mult, 3.5)
            self.assertEqual(sig.trail_atr_period, 14)

    def test_buy_has_partial_params(self):
        pub  = _run(self.candles, self.strategy)
        buys = [s for s in pub.published if s.action == "BUY"]
        if buys:
            sig = buys[0]
            self.assertTrue(sig.partial_exit)
            self.assertAlmostEqual(sig.partial_at_r,      1.0)
            self.assertAlmostEqual(sig.partial_close_pct, 0.5)

    def test_no_close_actions_published(self):
        pub = _run(self.candles, self.strategy)
        close_sigs = [s for s in pub.published
                      if s.action in {"CLOSE_LONG", "CLOSE_SHORT"}]
        self.assertEqual(len(close_sigs), 0)

    def test_no_sell_in_uptrend(self):
        pub = _run(self.candles, self.strategy)
        sells = [s for s in pub.published if s.action == "SELL"]
        self.assertEqual(len(sells), 0)


class TestDeathCrossPipeline(unittest.TestCase):

    def setUp(self):
        from strategies.ema_crossover_v1 import EmaCrossoverV1
        self.strategy = EmaCrossoverV1()
        up   = make_candle_series(250, start_price=50000, trend=0.0004, volatility=0.004)
        down = make_candle_series(40,  start_price=up[-1]["close"], trend=-0.012, volatility=0.002)
        for c in up + down:
            c["symbol"] = "BTCUSDT"
            c["timeframe"] = "4h"
        self.candles = up + down

    def test_produces_sell_signal(self):
        pub   = _run(self.candles, self.strategy)
        sells = [s for s in pub.published if s.action == "SELL"]
        self.assertGreater(len(sells), 0)

    def test_sell_opposite_signal_closes_true(self):
        pub   = _run(self.candles, self.strategy)
        sells = [s for s in pub.published if s.action == "SELL"]
        if sells:
            self.assertTrue(sells[0].opposite_signal_closes)

    def test_sell_sl_price_set(self):
        pub   = _run(self.candles, self.strategy)
        sells = [s for s in pub.published if s.action == "SELL"]
        if sells:
            self.assertIsNotNone(sells[0].sl_price)

    def test_no_close_actions_published(self):
        pub = _run(self.candles, self.strategy)
        close_sigs = [s for s in pub.published
                      if s.action in {"CLOSE_LONG", "CLOSE_SHORT"}]
        self.assertEqual(len(close_sigs), 0)


class TestFlatMarket(unittest.TestCase):

    def setUp(self):
        from strategies.ema_crossover_v1 import EmaCrossoverV1
        self.strategy = EmaCrossoverV1()

    def test_flat_produces_no_signals(self):
        # Zero volatility — price is perfectly flat, EMAs never cross
        candles = make_candle_series(300, trend=0.0, volatility=0.0)
        for c in candles:
            c["symbol"] = "BTCUSDT"
            c["timeframe"] = "4h"
        pub = _run(candles, self.strategy)
        self.assertEqual(len(pub.published), 0)


class TestValidatorGating(unittest.TestCase):

    def test_low_confidence_not_published(self):
        validator = SignalValidator()
        publisher = MockPublisher()
        sig = Signal(
            strategy="TEST", symbol="BTCUSDT", interval="4h",
            action="BUY", confidence=0.30, reason="test",
            sl_price=48000.0, sl_pct=1.5,
        )
        validated = validator.validate(sig, min_confidence=0.80, cooldown_s=0)
        if validated:
            publisher.publish_signal(validated)
        self.assertEqual(len(publisher.published), 0)

    def test_good_signal_reaches_publisher(self):
        validator = SignalValidator()
        publisher = MockPublisher()
        sig = Signal(
            strategy="TEST", symbol="BTCUSDT", interval="4h",
            action="BUY", confidence=0.95, reason="test",
            sl_price=48000.0, sl_pct=1.5,
            opposite_signal_closes=True,
        )
        validated = validator.validate(sig, min_confidence=0.80, cooldown_s=0)
        if validated:
            publisher.publish_signal(validated)
        self.assertEqual(len(publisher.published), 1)
        self.assertTrue(publisher.published[0].opposite_signal_closes)


class TestSignalSerialisation(unittest.TestCase):

    def test_to_dict_json_serialisable(self):
        sig = Signal(
            strategy="EMA_CROSSOVER_V1", symbol="BTCUSDT", interval="4h",
            action="BUY", confidence=1.0, reason="Golden Cross",
            opposite_signal_closes=True,
            sl_price=48000.0, sl_pct=1.5,
            tp_price=52000.0, tp_pct=3.0,
            trailing=True, trail_type="atr",
            trail_atr_mult=3.5, trail_atr_period=14,
            partial_exit=True, partial_at_r=1.0, partial_close_pct=0.5,
        )
        serialised = json.dumps(sig.to_dict())
        self.assertIsInstance(serialised, str)

    def test_to_dict_opposite_signal_closes_present(self):
        sig = Signal(
            strategy="EMA_CROSSOVER_V1", symbol="BTCUSDT", interval="4h",
            action="SELL", confidence=1.0, reason="Death Cross",
            opposite_signal_closes=True,
            sl_price=52000.0, sl_pct=2.0,
            trailing=True, trail_type="atr",
            trail_atr_mult=3.5, trail_atr_period=14,
        )
        d = sig.to_dict()
        self.assertIn("opposite_signal_closes", d)
        self.assertTrue(d["opposite_signal_closes"])
        self.assertNotIn("CLOSE_LONG",  str(d))
        self.assertNotIn("CLOSE_SHORT", str(d))


if __name__ == "__main__":
    unittest.main(verbosity=2)