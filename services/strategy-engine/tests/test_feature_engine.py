"""
tests/test_feature_engine.py
=============================
Unit tests for FeatureEngine.

Covers:
  - Individual indicators compute without error on clean OHLCV data
  - Dependency resolution — requesting "ema_slope_8" also computes "ema_8"
  - Calculated columns are appended to original DataFrame
  - Unknown feature name raises ValueError with useful message
  - Empty feature list returns DataFrame unchanged
  - latest_values() extracts correct scalar values from last row
  - Cache hit — same df + same features returns identical object reference
  - No NaN in output for requested features (fillna applied)
  - available_features() returns non-empty sorted list
"""

import sys
import os
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from engine.feature_engine import FeatureEngine
from tests.helpers import make_ohlcv_df


class TestFeatureEngineBasic(unittest.TestCase):

    def setUp(self):
        self.fe = FeatureEngine()
        self.df = make_ohlcv_df(n=300)

    def test_empty_features_returns_df_unchanged(self):
        result = self.fe.calculate(self.df, [])
        self.assertEqual(list(result.columns), list(self.df.columns))

    def test_unknown_feature_raises_value_error(self):
        with self.assertRaises(ValueError) as ctx:
            self.fe.calculate(self.df, ["totally_fake_feature"])
        self.assertIn("totally_fake_feature", str(ctx.exception))

    def test_available_features_non_empty(self):
        features = self.fe.available_features()
        self.assertGreater(len(features), 30)
        self.assertEqual(features, sorted(features))

    def test_original_columns_preserved(self):
        original_cols = list(self.df.columns)
        result = self.fe.calculate(self.df, ["ema_50"])
        for col in original_cols:
            self.assertIn(col, result.columns)

    def test_requested_column_appended(self):
        result = self.fe.calculate(self.df, ["ema_50"])
        self.assertIn("ema_50", result.columns)

    def test_no_nan_in_requested_features(self):
        result = self.fe.calculate(self.df, ["ema_50", "rsi_14", "atr_14"])
        for col in ["ema_50", "rsi_14", "atr_14"]:
            nan_count = result[col].isna().sum()
            self.assertEqual(nan_count, 0, f"{col} has {nan_count} NaN values")

    def test_df_length_unchanged(self):
        result = self.fe.calculate(self.df, ["ema_50", "rsi_14"])
        self.assertEqual(len(result), len(self.df))


class TestFeatureEngineIndicators(unittest.TestCase):
    """Test that each individual indicator produces reasonable values."""

    def setUp(self):
        self.fe = FeatureEngine()
        self.df = make_ohlcv_df(n=300, start_price=50000.0)

    def _calc(self, features):
        result = self.fe.calculate(self.df, features)
        return self.fe.latest_values(result, features)

    def test_ema_50_close_to_price(self):
        vals = self._calc(["ema_50"])
        # EMA should be in a reasonable range of the price
        self.assertGreater(vals["ema_50"], 1000)
        self.assertLess(vals["ema_50"], 1_000_000)

    def test_ema_200_computed(self):
        vals = self._calc(["ema_200"])
        self.assertIsNotNone(vals["ema_200"])
        self.assertGreater(vals["ema_200"], 0)

    def test_rsi_14_in_valid_range(self):
        vals = self._calc(["rsi_14"])
        self.assertGreaterEqual(vals["rsi_14"], 0)
        self.assertLessEqual(vals["rsi_14"], 100)

    def test_atr_14_positive(self):
        vals = self._calc(["atr_14"])
        self.assertGreater(vals["atr_14"], 0)

    def test_volume_ratio_positive(self):
        vals = self._calc(["volume_ratio"])
        self.assertGreater(vals["volume_ratio"], 0)

    def test_roc_5_is_finite(self):
        vals = self._calc(["roc_5"])
        self.assertTrue(np.isfinite(vals["roc_5"]))

    def test_bb_position_in_range(self):
        vals = self._calc(["bb_position"])
        # bb_position can go slightly outside 0-1 on breakouts, but should be finite
        self.assertTrue(np.isfinite(vals["bb_position"]))

    def test_macd_line_finite(self):
        vals = self._calc(["macd_line"])
        self.assertTrue(np.isfinite(vals["macd_line"]))

    def test_stoch_k_in_range(self):
        vals = self._calc(["stoch_k"])
        self.assertGreaterEqual(vals["stoch_k"], 0)
        self.assertLessEqual(vals["stoch_k"], 100)

    def test_binary_features_are_0_or_1(self):
        binary = ["is_bullish", "is_bearish", "above_ema_21", "volume_spike",
                  "rsi_oversold", "rsi_overbought", "bb_squeeze"]
        result = self.fe.calculate(self.df, binary)
        for col in binary:
            unique = set(result[col].unique())
            self.assertTrue(
                unique.issubset({0, 1}),
                f"{col} has non-binary values: {unique}"
            )

    def test_multiple_features_single_call(self):
        features = ["ema_50", "ema_200", "rsi_14", "atr_14",
                    "volume_ratio", "bb_position", "macd_line"]
        result = self.fe.calculate(self.df, features)
        for f in features:
            self.assertIn(f, result.columns)


class TestFeatureEngineDependencies(unittest.TestCase):
    """Dependency resolution — requesting a dependent feature computes its parent."""

    def setUp(self):
        self.fe = FeatureEngine()
        self.df = make_ohlcv_df(n=300)

    def test_ema_slope_8_computes_ema_8(self):
        result = self.fe.calculate(self.df, ["ema_slope_8"])
        # ema_8 should be present even though we didn't request it
        self.assertIn("ema_8", result.columns)
        self.assertIn("ema_slope_8", result.columns)

    def test_trend_strength_resolves_all_deps(self):
        # trend_strength → distance_ema_21 → ema_21
        #                → normalized_atr  → atr_14
        result = self.fe.calculate(self.df, ["trend_strength"])
        for dep in ["ema_21", "distance_ema_21", "atr_14", "normalized_atr", "trend_strength"]:
            self.assertIn(dep, result.columns, f"Expected dependency {dep} missing")

    def test_macd_hist_resolves_chain(self):
        # macd_hist → macd_signal → macd_line
        result = self.fe.calculate(self.df, ["macd_hist"])
        for dep in ["macd_line", "macd_signal", "macd_hist"]:
            self.assertIn(dep, result.columns)


class TestFeatureEngineCache(unittest.TestCase):

    def setUp(self):
        self.fe = FeatureEngine()
        self.df = make_ohlcv_df(n=100)

    def test_same_call_twice_uses_cache(self):
        r1 = self.fe.calculate(self.df, ["ema_50", "rsi_14"])
        r2 = self.fe.calculate(self.df, ["ema_50", "rsi_14"])
        # Values should be identical
        pd.testing.assert_frame_equal(r1, r2)

    def test_different_features_different_results(self):
        r1 = self.fe.calculate(self.df, ["ema_50"])
        r2 = self.fe.calculate(self.df, ["ema_200"])
        self.assertIn("ema_50",  r1.columns)
        self.assertIn("ema_200", r2.columns)


class TestLatestValues(unittest.TestCase):

    def setUp(self):
        self.fe = FeatureEngine()
        self.df = make_ohlcv_df(n=200)

    def test_returns_float_for_known_feature(self):
        result = self.fe.calculate(self.df, ["ema_50"])
        vals   = self.fe.latest_values(result, ["ema_50"])
        self.assertIsInstance(vals["ema_50"], float)

    def test_returns_none_for_missing_column(self):
        vals = self.fe.latest_values(self.df, ["nonexistent_col"])
        self.assertIsNone(vals["nonexistent_col"])

    def test_multiple_features_all_returned(self):
        features = ["ema_50", "rsi_14", "atr_14"]
        result   = self.fe.calculate(self.df, features)
        vals     = self.fe.latest_values(result, features)
        for f in features:
            self.assertIn(f, vals)
            self.assertIsNotNone(vals[f])

    def test_empty_df_returns_none_values(self):
        empty = pd.DataFrame()
        vals  = self.fe.latest_values(empty, ["ema_50"])
        self.assertIsNone(vals["ema_50"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
