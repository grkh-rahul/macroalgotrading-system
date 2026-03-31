"""
tests/test_strategy_ema_crossover_v1.py
========================================
Unit tests for EmaCrossoverV1 strategy.

Covers:
  - Golden Cross  → BUY with correct sl/tp/trail/partial fields
  - Death Cross   → SELL with correct short-side sl/tp
  - No cross      → None
  - Insufficient candles → None
  - Missing / zero indicators → None
  - Unknown symbol → None
  - BUY: sl below close, tp above close
  - SELL: sl above close, tp below close
  - Both BUY and SELL carry opposite_signal_closes=True
  - Per-symbol CONFIG applied (BTC 3.5× trail vs ETH 5.0×)
  - Stateless — no _positions dict
  - Two instances are fully independent
  - No CLOSE_LONG / CLOSE_SHORT emitted
"""

import sys
import os
import unittest

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from strategies.ema_crossover_v1 import EmaCrossoverV1
from engine.feature_engine import FeatureEngine
from tests.helpers import make_ohlcv_df


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_df_with_indicators(n=250, trend=0.0002):
    fe = FeatureEngine()
    df = make_ohlcv_df(n=n, trend=trend)
    return fe.calculate(df, ["ema_50", "ema_200", "atr_14"])


def _indicators_from_df(df):
    return {
        "ema_50":  float(df["ema_50"].iloc[-1]),
        "ema_200": float(df["ema_200"].iloc[-1]),
        "atr_14":  float(df["atr_14"].iloc[-1]),
    }


def _make_cross_df(direction="golden", n=250):
    """Force a crossover on the last bar by directly setting EMA values."""
    df = _make_df_with_indicators(n=n)
    if direction == "golden":
        df.loc[df.index[-2], "ema_50"] = df["ema_200"].iloc[-2] - 100
        df.loc[df.index[-1], "ema_50"] = df["ema_200"].iloc[-1] + 100
    else:
        df.loc[df.index[-2], "ema_50"] = df["ema_200"].iloc[-2] + 100
        df.loc[df.index[-1], "ema_50"] = df["ema_200"].iloc[-1] - 100
    return df


# ── Tests ─────────────────────────────────────────────────────────────────────

class TestGoldenCross(unittest.TestCase):

    def setUp(self):
        self.strategy   = EmaCrossoverV1()
        self.df         = _make_cross_df("golden")
        self.close      = float(self.df["close"].iloc[-1])
        self.candle     = {
            "close": self.close,
            "high":  float(self.df["high"].iloc[-1]),
            "low":   float(self.df["low"].iloc[-1]),
            "open_time": "2026-01-01T00:00:00",
        }
        self.indicators = _indicators_from_df(self.df)

    def _sig(self):
        return self.strategy.on_candle(
            "BTCUSDT", "4h", self.candle, self.indicators, self.df
        )

    def test_returns_buy(self):
        self.assertEqual(self._sig().action, "BUY")

    def test_confidence_is_1(self):
        self.assertAlmostEqual(self._sig().confidence, 1.0)

    def test_strategy_name(self):
        self.assertEqual(self._sig().strategy, "EMA_CROSSOVER_V1")

    def test_sl_below_close(self):
        self.assertLess(self._sig().sl_price, self.close)

    def test_tp_above_close(self):
        self.assertGreater(self._sig().tp_price, self.close)

    def test_sl_pct_positive(self):
        self.assertGreater(self._sig().sl_pct, 0)

    def test_opposite_signal_closes_true(self):
        self.assertTrue(self._sig().opposite_signal_closes)

    def test_trailing_enabled(self):
        sig = self._sig()
        self.assertTrue(sig.trailing)
        self.assertEqual(sig.trail_type, "atr")
        self.assertIsNotNone(sig.trail_atr_mult)
        self.assertEqual(sig.trail_atr_period, 14)

    def test_partial_enabled(self):
        sig = self._sig()
        self.assertTrue(sig.partial_exit)
        self.assertIsNotNone(sig.partial_at_r)
        self.assertAlmostEqual(sig.partial_close_pct, 0.50)

    def test_does_not_emit_close_action(self):
        """Strategy must never emit CLOSE_LONG or CLOSE_SHORT."""
        sig = self._sig()
        self.assertNotIn(sig.action, {"CLOSE_LONG", "CLOSE_SHORT"})


class TestDeathCross(unittest.TestCase):

    def setUp(self):
        self.strategy   = EmaCrossoverV1()
        self.df         = _make_cross_df("death")
        self.close      = float(self.df["close"].iloc[-1])
        self.candle     = {
            "close": self.close,
            "high":  float(self.df["high"].iloc[-1]),
            "low":   float(self.df["low"].iloc[-1]),
            "open_time": "2026-01-01T00:00:00",
        }
        self.indicators = _indicators_from_df(self.df)

    def _sig(self):
        return self.strategy.on_candle(
            "BTCUSDT", "4h", self.candle, self.indicators, self.df
        )

    def test_returns_sell(self):
        self.assertEqual(self._sig().action, "SELL")

    def test_confidence_is_1(self):
        self.assertAlmostEqual(self._sig().confidence, 1.0)

    def test_sl_above_close(self):
        self.assertGreater(self._sig().sl_price, self.close)

    def test_tp_below_close(self):
        self.assertLess(self._sig().tp_price, self.close)

    def test_opposite_signal_closes_true(self):
        self.assertTrue(self._sig().opposite_signal_closes)

    def test_trailing_enabled(self):
        sig = self._sig()
        self.assertTrue(sig.trailing)
        self.assertEqual(sig.trail_type, "atr")

    def test_partial_enabled(self):
        sig = self._sig()
        self.assertTrue(sig.partial_exit)
        self.assertAlmostEqual(sig.partial_close_pct, 0.50)

    def test_does_not_emit_close_action(self):
        sig = self._sig()
        self.assertNotIn(sig.action, {"CLOSE_LONG", "CLOSE_SHORT"})


class TestNoCross(unittest.TestCase):

    def setUp(self):
        self.strategy = EmaCrossoverV1()

    def test_no_cross_returns_none(self):
        df = _make_df_with_indicators(n=250, trend=0.001)
        # Keep EMA50 above EMA200 for both last bars — no cross
        df.loc[df.index[-2], "ema_50"] = df["ema_200"].iloc[-2] + 200
        df.loc[df.index[-1], "ema_50"] = df["ema_200"].iloc[-1] + 200
        candle     = {"close": float(df["close"].iloc[-1]),
                      "high":  float(df["high"].iloc[-1]),
                      "low":   float(df["low"].iloc[-1])}
        indicators = _indicators_from_df(df)
        self.assertIsNone(
            self.strategy.on_candle("BTCUSDT", "4h", candle, indicators, df)
        )

    def test_stable_below_returns_none(self):
        df = _make_df_with_indicators(n=250, trend=-0.001)
        df.loc[df.index[-2], "ema_50"] = df["ema_200"].iloc[-2] - 200
        df.loc[df.index[-1], "ema_50"] = df["ema_200"].iloc[-1] - 200
        candle     = {"close": float(df["close"].iloc[-1]),
                      "high":  float(df["high"].iloc[-1]),
                      "low":   float(df["low"].iloc[-1])}
        indicators = _indicators_from_df(df)
        self.assertIsNone(
            self.strategy.on_candle("BTCUSDT", "4h", candle, indicators, df)
        )


class TestEdgeCases(unittest.TestCase):

    def setUp(self):
        self.strategy = EmaCrossoverV1()
        self.df       = _make_cross_df("golden")

    def test_single_row_df_returns_none(self):
        df = self.df.iloc[-1:]
        candle     = {"close": 50000.0, "high": 51000.0, "low": 49000.0}
        indicators = {"ema_50": 50100.0, "ema_200": 49900.0, "atr_14": 500.0}
        self.assertIsNone(
            self.strategy.on_candle("BTCUSDT", "4h", candle, indicators, df)
        )

    def test_zero_close_returns_none(self):
        candle     = {"close": 0.0, "high": 0.0, "low": 0.0}
        indicators = {"ema_50": 100.0, "ema_200": 90.0, "atr_14": 5.0}
        self.assertIsNone(
            self.strategy.on_candle("BTCUSDT", "4h", candle, indicators, self.df)
        )

    def test_zero_atr_returns_none(self):
        candle     = {"close": 50000.0, "high": 51000.0, "low": 49000.0}
        indicators = {"ema_50": 50100.0, "ema_200": 49900.0, "atr_14": 0.0}
        self.assertIsNone(
            self.strategy.on_candle("BTCUSDT", "4h", candle, indicators, self.df)
        )

    def test_unknown_symbol_returns_none(self):
        candle     = {"close": 50000.0, "high": 51000.0, "low": 49000.0}
        indicators = {"ema_50": 50100.0, "ema_200": 49900.0, "atr_14": 500.0}
        self.assertIsNone(
            self.strategy.on_candle("XRPUSDT", "4h", candle, indicators, self.df)
        )


class TestPerSymbolConfig(unittest.TestCase):

    def setUp(self):
        self.strategy = EmaCrossoverV1()

    def _buy_signal(self, symbol):
        df = _make_cross_df("golden")
        if symbol == "ETHUSDT":
            df["close"] = df["close"] / 20
            df["high"]  = df["high"]  / 20
            df["low"]   = df["low"]   / 20
        candle = {
            "close": float(df["close"].iloc[-1]),
            "high":  float(df["high"].iloc[-1]),
            "low":   float(df["low"].iloc[-1]),
            "open_time": "2026-01-01",
        }
        indicators = _indicators_from_df(df)
        return self.strategy.on_candle(symbol, "4h", candle, indicators, df)

    def test_btc_trail_mult_3_5(self):
        self.assertAlmostEqual(self._buy_signal("BTCUSDT").trail_atr_mult, 3.5)

    def test_eth_trail_mult_5_0(self):
        self.assertAlmostEqual(self._buy_signal("ETHUSDT").trail_atr_mult, 5.0)

    def test_btc_partial_at_r_1_0(self):
        self.assertAlmostEqual(self._buy_signal("BTCUSDT").partial_at_r, 1.0)

    def test_eth_partial_at_r_3_0(self):
        self.assertAlmostEqual(self._buy_signal("ETHUSDT").partial_at_r, 3.0)

    def test_both_symbols_have_osc_true(self):
        for sym in ["BTCUSDT", "ETHUSDT"]:
            sig = self._buy_signal(sym)
            self.assertIsNotNone(sig)
            self.assertTrue(sig.opposite_signal_closes,
                            f"{sym} opposite_signal_closes should be True")


class TestStateless(unittest.TestCase):

    def test_no_positions_dict(self):
        s = EmaCrossoverV1()
        self.assertFalse(hasattr(s, "_positions"))

    def test_two_instances_independent(self):
        s1, s2 = EmaCrossoverV1(), EmaCrossoverV1()
        df = _make_cross_df("golden")
        candle = {
            "close": float(df["close"].iloc[-1]),
            "high":  float(df["high"].iloc[-1]),
            "low":   float(df["low"].iloc[-1]),
        }
        indicators = _indicators_from_df(df)
        sig1 = s1.on_candle("BTCUSDT", "4h", candle, indicators, df)
        sig2 = s2.on_candle("BTCUSDT", "4h", candle, indicators, df)
        self.assertEqual(sig1 is None, sig2 is None)
        if sig1 and sig2:
            self.assertEqual(sig1.action, sig2.action)


if __name__ == "__main__":
    unittest.main(verbosity=2)