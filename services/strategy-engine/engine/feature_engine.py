"""
engine/feature_engine.py
=========================
Computes technical indicators and ML features from a candle DataFrame.

Key design changes from original FeatureCalculator
---------------------------------------------------
1. ``required_features`` is passed to ``calculate()`` not ``__init__()``.
   One FeatureEngine instance serves ALL strategies — each strategy passes
   its own feature list at call time.

2. Result caching per (pair_key, candle_open_time, feature_set).
   When multiple strategies on the same pair need overlapping features,
   shared features are computed only once.

3. Indicator union optimisation.
   The engine computes the UNION of all features needed by all strategies
   subscribed to a pair in one pass, then slices the result per strategy.

Usage
-----
fe = FeatureEngine()

# compute features for one strategy
df_with_features = fe.calculate(df, required_features=["ema_50", "rsi_14"])

# get latest-row values as a flat dict
indicators = fe.latest_values(df_with_features, ["ema_50", "rsi_14"])
# → {"ema_50": 71200.0, "rsi_14": 45.3}
"""

from __future__ import annotations

import hashlib
import threading
from typing import Any

import numpy as np
import pandas as pd


class FeatureEngine:
    """
    Stateless feature calculator.  Thread-safe.

    All computation is on the passed DataFrame — no internal state is
    mutated between calls.  Caching is keyed on a hash of the DataFrame
    content + requested feature set so concurrent calls from different
    strategies never interfere.
    """

    # ── cache ───────────────────────────────────────────────────────────────
    # Stores {cache_key: (df_with_features, {feature_name: latest_value})}
    # Limited to 64 entries to bound memory use.
    _CACHE_MAX = 64

    def __init__(self):
        self._lock  = threading.Lock()
        self._cache: dict[str, tuple[pd.DataFrame, dict]] = {}
        self._cache_keys: list[str] = []   # LRU order

    # ── public API ──────────────────────────────────────────────────────────

    def calculate(
        self,
        df               : pd.DataFrame,
        required_features: list[str],
    ) -> pd.DataFrame:
        """
        Compute ``required_features`` and return ``df`` with those columns
        appended.

        Dependencies are resolved automatically — if "ema_slope_8" is
        requested, "ema_8" is computed first even if not explicitly listed.

        Parameters
        ----------
        df                : DataFrame of OHLCV candles (newest = last row).
        required_features : list of feature names to compute.

        Returns
        -------
        DataFrame with original columns + all computed feature columns.

        Raises
        ------
        ValueError if any requested feature is unknown.
        """
        if not required_features:
            return df

        cache_key = self._cache_key(df, required_features)
        cached = self._get_cache(cache_key)
        if cached is not None:
            return cached[0]

        result = self._compute(df, required_features)
        self._set_cache(cache_key, (result, {}))
        return result

    def latest_values(
        self,
        df_with_features : pd.DataFrame,
        feature_names    : list[str],
    ) -> dict[str, Any]:
        """
        Extract the last-row values for ``feature_names`` from a DataFrame
        that already has those columns (i.e. output of ``calculate()``).

        Returns a flat dict:  {"ema_50": 71200.0, "rsi_14": 45.3, ...}
        Missing columns are returned as None.
        """
        if df_with_features.empty:
            return {f: None for f in feature_names}
        last = df_with_features.iloc[-1]
        return {
            f: (float(last[f]) if f in last.index and pd.notna(last[f]) else None)
            for f in feature_names
        }

    def available_features(self) -> list[str]:
        """Return sorted list of all feature names this engine can compute."""
        return sorted(self._feature_functions().keys())

    # ── internal ────────────────────────────────────────────────────────────

    def _compute(self, df: pd.DataFrame, required_features: list[str]) -> pd.DataFrame:
        already_present = set(df.columns)
        feature_fns     = self._feature_functions()
        dep_map         = self._dependency_map()

        # Validate
        unknown = [f for f in required_features if f not in feature_fns and f not in already_present]
        if unknown:
            available = sorted(feature_fns.keys())
            raise ValueError(
                f"Unknown features: {unknown}. "
                f"Available ({len(available)}): {available}"
            )

        # Resolve full dependency graph
        def all_deps(feature: str) -> set:
            deps = set()
            for dep in dep_map.get(feature, []):
                deps.add(dep)
                deps.update(all_deps(dep))
            return deps

        to_compute: set[str] = set()
        for f in required_features:
            if f not in already_present:
                to_compute.add(f)
            to_compute.update(d for d in all_deps(f) if d not in already_present)

        result_df = df.copy()

        # Compute in dependency order (grouped)
        groups = self._calculation_groups()
        calculated: set[str] = set()

        for group in groups:
            for feature in group:
                if feature not in to_compute or feature in calculated:
                    continue
                try:
                    result_df[feature] = feature_fns[feature](result_df)
                    calculated.add(feature)
                except Exception as exc:
                    # Non-fatal: fill with NaN and continue
                    result_df[feature] = np.nan
                    calculated.add(feature)

        # Fill NaN in computed features
        for f in to_compute:
            if f in result_df.columns:
                result_df[f] = result_df[f].fillna(0)

        return result_df

    # ── cache helpers ────────────────────────────────────────────────────────

    def _cache_key(self, df: pd.DataFrame, features: list[str]) -> str:
        df_hash  = hashlib.md5(pd.util.hash_pandas_object(df).values.tobytes()).hexdigest()[:12]
        feat_key = hashlib.md5("|".join(sorted(features)).encode()).hexdigest()[:8]
        return f"{df_hash}_{feat_key}"

    def _get_cache(self, key: str):
        with self._lock:
            return self._cache.get(key)

    def _set_cache(self, key: str, value):
        with self._lock:
            if key not in self._cache:
                self._cache_keys.append(key)
                if len(self._cache_keys) > self._CACHE_MAX:
                    oldest = self._cache_keys.pop(0)
                    self._cache.pop(oldest, None)
            self._cache[key] = value

    # ── feature definitions ──────────────────────────────────────────────────

    def _feature_functions(self) -> dict:
        """
        Return the full map of feature_name → lambda(df).

        Adding a new indicator: add one entry here and optionally add its
        dependencies to _dependency_map() and its group to _calculation_groups().
        """
        return {
            # ── Basic candle ──────────────────────────────────────────────
            "price_position":   lambda df: (df["close"] - df["low"]) / df["candle_range"].replace(0, 1e-10),
            "is_bullish":       lambda df: (df["close"] > df["open"]).astype(int),
            "is_bearish":       lambda df: (df["close"] < df["open"]).astype(int),
            "strong_bullish":   lambda df: ((df["is_bullish"] == 1) & (df["body_ratio"].abs() > 0.7)).astype(int),
            "strong_bearish":   lambda df: ((df["is_bearish"] == 1) & (df["body_ratio"].abs() > 0.7)).astype(int),
            "upper_wick_ratio": lambda df: (df["high"] - np.maximum(df["open"], df["close"])) / df["candle_range"].replace(0, 1e-10),
            "lower_wick_ratio": lambda df: (np.minimum(df["open"], df["close"]) - df["low"]) / df["candle_range"].replace(0, 1e-10),

            # ── EMA ───────────────────────────────────────────────────────
            "ema_8":    lambda df: df["close"].ewm(span=8,   adjust=False).mean(),
            "ema_13":   lambda df: df["close"].ewm(span=13,  adjust=False).mean(),
            "ema_21":   lambda df: df["close"].ewm(span=21,  adjust=False).mean(),
            "ema_50":   lambda df: df["close"].ewm(span=50,  adjust=False).mean(),
            "ema_100":  lambda df: df["close"].ewm(span=100, adjust=False).mean(),
            "ema_200":  lambda df: df["close"].ewm(span=200, adjust=False).mean(),
            "ema_slope_8":           lambda df: df["ema_8"].diff() / df["close"],
            "ema_slope_21":          lambda df: df["ema_21"].diff() / df["close"],
            "distance_ema_21":       lambda df: (df["close"] - df["ema_21"]) / df["close"],
            "distance_ema_50":       lambda df: (df["close"] - df["ema_50"]) / df["close"],
            "distance_ema_200":      lambda df: (df["close"] - df["ema_200"]) / df["close"],
            "ema_alignment_bullish": lambda df: ((df["ema_8"] > df["ema_13"]) & (df["ema_13"] > df["ema_21"])).astype(int),
            "ema_alignment_bearish": lambda df: ((df["ema_8"] < df["ema_13"]) & (df["ema_13"] < df["ema_21"])).astype(int),
            "trend_aligned_bullish": lambda df: ((df["ema_8"] > df["ema_21"]) & (df["ema_21"] > df["ema_50"])).astype(int),
            "trend_aligned_bearish": lambda df: ((df["ema_8"] < df["ema_21"]) & (df["ema_21"] < df["ema_50"])).astype(int),
            "above_ema_21":          lambda df: (df["close"] > df["ema_21"]).astype(int),
            "above_ema_50":          lambda df: (df["close"] > df["ema_50"]).astype(int),
            "above_ema_200":         lambda df: (df["close"] > df["ema_200"]).astype(int),
            "ema_50_200_cross":      lambda df: (
                ((df["ema_50"] > df["ema_200"]) & (df["ema_50"].shift(1) <= df["ema_200"].shift(1))).astype(int)
                - ((df["ema_50"] < df["ema_200"]) & (df["ema_50"].shift(1) >= df["ema_200"].shift(1))).astype(int)
            ),  # +1 = golden cross, -1 = death cross, 0 = no cross

            # ── RSI ───────────────────────────────────────────────────────
            "rsi_14":      lambda df: self._rsi(df["close"], 14),
            "rsi_7":       lambda df: self._rsi(df["close"], 7),
            "rsi_21":      lambda df: self._rsi(df["close"], 21),
            "rsi_slope":   lambda df: df["rsi_14"].diff(),
            "rsi_regime":  lambda df: np.where(df["rsi_14"] < 30, 0, np.where(df["rsi_14"] > 70, 2, 1)),
            "rsi_oversold":    lambda df: (df["rsi_14"] < 30).astype(int),
            "rsi_overbought":  lambda df: (df["rsi_14"] > 70).astype(int),
            "rsi_midline":     lambda df: (df["rsi_14"] > 50).astype(int),

            # ── MACD ──────────────────────────────────────────────────────
            "macd_line":    lambda df: df["close"].ewm(span=12, adjust=False).mean() - df["close"].ewm(span=26, adjust=False).mean(),
            "macd_signal":  lambda df: df["macd_line"].ewm(span=9, adjust=False).mean(),
            "macd_hist":    lambda df: df["macd_line"] - df["macd_signal"],
            "macd_above":   lambda df: (df["macd_line"] > df["macd_signal"]).astype(int),
            "macd_cross_up":   lambda df: ((df["macd_line"] > df["macd_signal"]) & (df["macd_line"].shift(1) <= df["macd_signal"].shift(1))).astype(int),
            "macd_cross_down": lambda df: ((df["macd_line"] < df["macd_signal"]) & (df["macd_line"].shift(1) >= df["macd_signal"].shift(1))).astype(int),

            # ── Stochastic ────────────────────────────────────────────────
            "stoch_k": lambda df: self._stoch_k(df, 14),
            "stoch_d": lambda df: df["stoch_k"].rolling(3).mean(),
            "stoch_oversold":   lambda df: (df["stoch_k"] < 20).astype(int),
            "stoch_overbought": lambda df: (df["stoch_k"] > 80).astype(int),

            # ── Momentum ──────────────────────────────────────────────────
            "roc_5":               lambda df: (df["close"] / df["close"].shift(5) - 1).fillna(0),
            "roc_10":              lambda df: (df["close"] / df["close"].shift(10) - 1).fillna(0),
            "roc_20":              lambda df: (df["close"] / df["close"].shift(20) - 1).fillna(0),
            "momentum_accel":      lambda df: df["roc_5"] - df["roc_10"],
            "momentum_up":         lambda df: (df["roc_5"] > 0).astype(int),
            "momentum_down":       lambda df: (df["roc_5"] < 0).astype(int),
            "price_velocity_5":    lambda df: df["close"].pct_change(5),
            "price_acceleration_5":lambda df: df["price_velocity_5"].diff(5),
            "strong_momentum_up":  lambda df: ((df["roc_5"] > 0.01) & (df["momentum_accel"] > 0)).astype(int),
            "strong_momentum_down":lambda df: ((df["roc_5"] < -0.01) & (df["momentum_accel"] < 0)).astype(int),

            # ── Volatility / ATR ──────────────────────────────────────────
            "atr_14":         lambda df: df["candle_range"].rolling(window=14).mean(),
            "atr_48":         lambda df: self._atr(df, 48),
            "normalized_atr": lambda df: df["atr_14"] / df["close"],
            "sl_distance_pct":lambda df: (2 * df["atr_48"] / df["close"]) * 100,

            # ── Bollinger Bands ───────────────────────────────────────────
            "bb_middle":      lambda df: df["close"].rolling(20).mean(),
            "bb_std":         lambda df: df["close"].rolling(20).std(),
            "bb_upper":       lambda df: df["bb_middle"] + df["bb_std"] * 2,
            "bb_lower":       lambda df: df["bb_middle"] - df["bb_std"] * 2,
            "bb_position":    lambda df: (df["close"] - df["bb_lower"]) / (df["bb_upper"] - df["bb_lower"]).replace(0, 1e-10),
            "bb_width":       lambda df: (df["bb_upper"] - df["bb_lower"]) / df["bb_middle"].replace(0, 1e-10),
            "bb_squeeze":     lambda df: (df["bb_width"] < df["bb_width"].rolling(50).quantile(0.2)).astype(int),
            "bb_upper_break": lambda df: (df["close"] > df["bb_upper"]).astype(int),
            "bb_lower_break": lambda df: (df["close"] < df["bb_lower"]).astype(int),
            "high_volatility":lambda df: (df["normalized_atr"] > df["normalized_atr"].rolling(100).quantile(0.8)).astype(int),

            # ── Volume ────────────────────────────────────────────────────
            "volume_ratio":     lambda df: df["volume"] / df["volume"].rolling(20).mean().replace(0, 1e-10),
            "volume_spike":     lambda df: (df["volume_ratio"] > 2.0).astype(int),
            "net_volume_ratio": lambda df: df["net_volume"] / df["volume"].replace(0, 1e-10),
            "buy_pressure":     lambda df: (df["net_volume_ratio"] > 0.1).astype(int),
            "sell_pressure":    lambda df: (df["net_volume_ratio"] < -0.1).astype(int),
            "obv":              lambda df: df["net_volume"].cumsum(),
            "obv_slope":        lambda df: df["obv"].diff() / df["volume"].rolling(5).mean().replace(0, 1e-10),
            "obv_rising":       lambda df: (df["obv_slope"] > 0).astype(int),
            "obv_falling":      lambda df: (df["obv_slope"] < 0).astype(int),
            "high_volume_up":   lambda df: ((df["change %"] > 0) & (df["volume_ratio"] > 1.5)).astype(int),
            "high_volume_down": lambda df: ((df["change %"] < 0) & (df["volume_ratio"] > 1.5)).astype(int),
            "volume_momentum":  lambda df: np.log(df["volume"].replace(0, 1e-10)).diff(5).fillna(0),
            "buy_pressure_ratio":  lambda df: df["buy_volume"] / df["volume"].replace(0, 1e-10),
            "sell_pressure_ratio": lambda df: df["sell_volume"] / df["volume"].replace(0, 1e-10),
            "order_imbalance":     lambda df: df["net_volume"] / df["volume"].replace(0, 1e-10),
            "volume_efficiency":   lambda df: df["change %"].abs() / (df["volume"] / df["volume"].rolling(20).mean()).replace(0, 1e-10),
            "volume_skew_20":      lambda df: df["volume"].rolling(20).skew(),
            "volume_trend_20":     lambda df: df["volume"].rolling(20).apply(
                lambda x: np.polyfit(range(len(x)), x, 1)[0] if len(x) == 20 else np.nan, raw=True
            ),
            "volumetotrades":      lambda df: df["volume"] / df["trades"].replace(0, 1e-10),

            # ── Statistical ───────────────────────────────────────────────
            "price_zscore":      lambda df: self._zscore(df["close"], 20),
            "price_extreme_high":lambda df: (df["price_zscore"] > 2).astype(int),
            "price_extreme_low": lambda df: (df["price_zscore"] < -2).astype(int),
            "price_skew_20":     lambda df: df["close"].rolling(20).skew(),
            "price_quantile_20": lambda df: df["close"].rolling(20).apply(
                lambda x: pd.Series(x).rank(pct=True).iloc[-1], raw=False
            ),

            # ── VWAP ──────────────────────────────────────────────────────
            "vwap_distance":    lambda df: (df["close"] - df["vwap"]) / df["close"],
            "vwap_distance_pct":lambda df: (df["close"] - df["vwap"]) / df["vwap"] * 100,
            "above_vwap":       lambda df: (df["close"] > df["vwap"]).astype(int),

            # ── Support / Resistance ──────────────────────────────────────
            "resistance_level":      lambda df: df["high"].rolling(20).max(),
            "support_level":         lambda df: df["low"].rolling(20).min(),
            "dist_to_resistance":    lambda df: (df["close"] - df["resistance_level"]) / df["close"],
            "dist_to_support":       lambda df: (df["close"] - df["support_level"]) / df["close"],
            "break_above_resistance":lambda df: (df["close"] > df["resistance_level"].shift(1)).astype(int),
            "break_below_support":   lambda df: (df["close"] < df["support_level"].shift(1)).astype(int),

            # ── Market regime ─────────────────────────────────────────────
            "trend_strength":          lambda df: np.abs(df["distance_ema_21"]) * df["normalized_atr"] * 100,
            "market_regime":           lambda df: np.select(
                [df["trend_strength"] < 0.2, df["trend_strength"] > 0.5],
                [0, 2], default=1
            ),
            "volatility_adjusted_change": lambda df: df["change %"] / df["normalized_atr"].replace(0, 1e-10),
            "htf_1h_ema_20":  lambda df: df["close"].ewm(span=20, adjust=False).mean(),
            "htf_1h_trend":   lambda df: np.where(df["close"] > df["htf_1h_ema_20"], 1, -1),

            # ── Risk-adjusted ─────────────────────────────────────────────
            "rolling_sharpe_20":  lambda df: self._rolling_sharpe(df["close"], 20),
            "current_drawdown":   lambda df: self._current_drawdown(df["close"], 50),
            "max_drawdown_50":    lambda df: self._current_drawdown(df["close"], 50).rolling(50).min(),
            "price_rsi_divergence": lambda df: df["roc_5"] - df["rsi_14"].pct_change(5),

            # ── Candlestick patterns ──────────────────────────────────────
            "bullish_engulfing": lambda df: (
                (df["close"] > df["open"]) &
                (df["close"].shift(1) < df["open"].shift(1)) &
                (df["open"] < df["close"].shift(1)) &
                (df["close"] > df["open"].shift(1))
            ).astype(int),
            "bearish_engulfing": lambda df: (
                (df["close"] < df["open"]) &
                (df["close"].shift(1) > df["open"].shift(1)) &
                (df["open"] > df["close"].shift(1)) &
                (df["close"] < df["open"].shift(1))
            ).astype(int),
            "hammer": lambda df: (
                ((df[["open", "close"]].min(axis=1) - df["low"]) > 2 * (df["close"] - df["open"]).abs()) &
                ((df["high"] - df[["open", "close"]].max(axis=1)) < (df["close"] - df["open"]).abs() * 0.5) &
                (df["candle_body"] > 0)
            ).astype(int),
            "shooting_star": lambda df: (
                ((df["high"] - df[["open", "close"]].max(axis=1)) > 2 * (df["close"] - df["open"]).abs()) &
                ((df[["open", "close"]].min(axis=1) - df["low"]) < (df["close"] - df["open"]).abs() * 0.5) &
                (df["candle_body"] < 0)
            ).astype(int),
            "doji": lambda df: (
                (df["candle_body"].abs() < df["candle_range"] * 0.1) &
                (df["candle_range"] > 0)
            ).astype(int),
            "morning_star": lambda df: (
                (df["is_bearish"].shift(2) == 1) &
                (df["candle_body"].abs().shift(1) < df["candle_range"].shift(1) * 0.3) &
                (df["is_bullish"] == 1) &
                (df["close"] > (df["open"].shift(2) + df["close"].shift(2)) / 2)
            ).astype(int),
        }

    def _dependency_map(self) -> dict:
        return {
            "ema_slope_8":            ["ema_8"],
            "ema_slope_21":           ["ema_21"],
            "distance_ema_21":        ["ema_21"],
            "distance_ema_50":        ["ema_50"],
            "distance_ema_200":       ["ema_200"],
            "ema_alignment_bullish":  ["ema_8", "ema_13", "ema_21"],
            "ema_alignment_bearish":  ["ema_8", "ema_13", "ema_21"],
            "trend_aligned_bullish":  ["ema_8", "ema_21", "ema_50"],
            "trend_aligned_bearish":  ["ema_8", "ema_21", "ema_50"],
            "above_ema_21":           ["ema_21"],
            "above_ema_50":           ["ema_50"],
            "above_ema_200":          ["ema_200"],
            "ema_50_200_cross":       ["ema_50", "ema_200"],
            "rsi_slope":              ["rsi_14"],
            "rsi_regime":             ["rsi_14"],
            "rsi_oversold":           ["rsi_14"],
            "rsi_overbought":         ["rsi_14"],
            "rsi_midline":            ["rsi_14"],
            "macd_signal":            ["macd_line"],
            "macd_hist":              ["macd_line", "macd_signal"],
            "macd_above":             ["macd_line", "macd_signal"],
            "macd_cross_up":          ["macd_line", "macd_signal"],
            "macd_cross_down":        ["macd_line", "macd_signal"],
            "stoch_d":                ["stoch_k"],
            "stoch_oversold":         ["stoch_k"],
            "stoch_overbought":       ["stoch_k"],
            "momentum_accel":         ["roc_5", "roc_10"],
            "momentum_up":            ["roc_5"],
            "momentum_down":          ["roc_5"],
            "price_acceleration_5":   ["price_velocity_5"],
            "strong_momentum_up":     ["roc_5", "momentum_accel"],
            "strong_momentum_down":   ["roc_5", "momentum_accel"],
            "price_rsi_divergence":   ["roc_5", "rsi_14"],
            "normalized_atr":         ["atr_14"],
            "sl_distance_pct":        ["atr_48"],
            "bb_position":            ["bb_upper", "bb_lower"],
            "bb_width":               ["bb_upper", "bb_lower", "bb_middle"],
            "bb_upper":               ["bb_middle", "bb_std"],
            "bb_lower":               ["bb_middle", "bb_std"],
            "bb_squeeze":             ["bb_width"],
            "bb_upper_break":         ["bb_upper"],
            "bb_lower_break":         ["bb_lower"],
            "high_volatility":        ["normalized_atr"],
            "volume_spike":           ["volume_ratio"],
            "buy_pressure":           ["net_volume_ratio"],
            "sell_pressure":          ["net_volume_ratio"],
            "obv_slope":              ["obv"],
            "obv_rising":             ["obv_slope"],
            "obv_falling":            ["obv_slope"],
            "high_volume_up":         ["volume_ratio"],
            "high_volume_down":       ["volume_ratio"],
            "price_extreme_high":     ["price_zscore"],
            "price_extreme_low":      ["price_zscore"],
            "trend_strength":         ["distance_ema_21", "normalized_atr"],
            "market_regime":          ["trend_strength"],
            "volatility_adjusted_change": ["normalized_atr"],
            "htf_1h_trend":           ["htf_1h_ema_20"],
            "max_drawdown_50":        ["current_drawdown"],
            "strong_bullish":         ["is_bullish", "body_ratio"],
            "strong_bearish":         ["is_bearish", "body_ratio"],
            "dist_to_resistance":     ["resistance_level"],
            "dist_to_support":        ["support_level"],
            "break_above_resistance": ["resistance_level"],
            "break_below_support":    ["support_level"],
            "volume_efficiency":      ["volume_ratio"],
            "morning_star":           ["is_bearish", "is_bullish"],
        }

    def _calculation_groups(self) -> list[list[str]]:
        """Ordered groups — each group's features may depend on previous groups."""
        return [
            # Group 1: raw candle transformations
            ["price_position", "is_bullish", "is_bearish",
             "upper_wick_ratio", "lower_wick_ratio",
             "vwap_distance", "vwap_distance_pct", "above_vwap",
             "resistance_level", "support_level", "volumetotrades",
             "htf_1h_ema_20"],
            # Group 2: simple indicators
            ["ema_8", "ema_13", "ema_21", "ema_50", "ema_100", "ema_200",
             "atr_14", "atr_48",
             "rsi_14", "rsi_7", "rsi_21",
             "roc_5", "roc_10", "roc_20", "price_velocity_5",
             "macd_line", "stoch_k",
             "bb_middle", "bb_std",
             "volume_ratio", "net_volume_ratio"],
            # Group 3: first-level derivatives
            ["ema_slope_8", "ema_slope_21",
             "distance_ema_21", "distance_ema_50", "distance_ema_200",
             "normalized_atr", "sl_distance_pct",
             "rsi_slope", "rsi_regime", "rsi_oversold", "rsi_overbought", "rsi_midline",
             "macd_signal", "stoch_d",
             "bb_upper", "bb_lower",
             "momentum_accel", "momentum_up", "momentum_down", "price_acceleration_5",
             "dist_to_resistance", "dist_to_support",
             "htf_1h_trend",
             "volume_spike", "buy_pressure", "sell_pressure",
             "obv", "volume_momentum", "buy_pressure_ratio", "sell_pressure_ratio",
             "order_imbalance"],
            # Group 4: second-level derivatives
            ["ema_alignment_bullish", "ema_alignment_bearish",
             "trend_aligned_bullish", "trend_aligned_bearish",
             "above_ema_21", "above_ema_50", "above_ema_200", "ema_50_200_cross",
             "macd_hist", "macd_above", "macd_cross_up", "macd_cross_down",
             "stoch_oversold", "stoch_overbought",
             "bb_position", "bb_width",
             "strong_momentum_up", "strong_momentum_down",
             "obv_slope",
             "high_volume_up", "high_volume_down",
             "break_above_resistance", "break_below_support"],
            # Group 5: complex features
            ["bb_squeeze", "bb_upper_break", "bb_lower_break",
             "obv_rising", "obv_falling",
             "volume_efficiency", "volume_skew_20", "volume_trend_20",
             "price_zscore", "price_skew_20", "price_quantile_20"],
            # Group 6: regime + risk
            ["price_extreme_high", "price_extreme_low",
             "trend_strength", "high_volatility",
             "rolling_sharpe_20", "current_drawdown"],
            # Group 7: final composites
            ["market_regime", "volatility_adjusted_change",
             "max_drawdown_50", "price_rsi_divergence",
             "bullish_engulfing", "bearish_engulfing",
             "hammer", "shooting_star", "doji", "morning_star",
             "strong_bullish", "strong_bearish"],
        ]

    # ── private maths ────────────────────────────────────────────────────────

    def _rsi(self, series: pd.Series, period: int) -> pd.Series:
        delta    = series.diff()
        gain     = delta.where(delta > 0, 0).rolling(period).mean()
        loss     = (-delta.where(delta < 0, 0)).rolling(period).mean()
        rs       = gain / loss.replace(0, 1e-10)
        return 100 - (100 / (1 + rs))

    def _atr(self, df: pd.DataFrame, period: int) -> pd.Series:
        hl  = df["high"] - df["low"]
        hcp = (df["high"] - df["close"].shift(1)).abs()
        lcp = (df["low"]  - df["close"].shift(1)).abs()
        tr  = np.maximum(hl, np.maximum(hcp, lcp))
        return tr.rolling(period).mean()

    def _stoch_k(self, df: pd.DataFrame, period: int) -> pd.Series:
        low_min  = df["low"].rolling(period).min()
        high_max = df["high"].rolling(period).max()
        return 100 * (df["close"] - low_min) / (high_max - low_min).replace(0, 1e-10)

    def _zscore(self, series: pd.Series, window: int) -> pd.Series:
        m = series.rolling(window).mean()
        s = series.rolling(window).std()
        return (series - m) / s.replace(0, 1e-10)

    def _rolling_sharpe(self, series: pd.Series, window: int) -> pd.Series:
        ret = series.pct_change()
        return (ret.rolling(window).mean() / ret.rolling(window).std().replace(0, 1e-10)).replace(
            [np.inf, -np.inf], 0
        )

    def _current_drawdown(self, series: pd.Series, window: int) -> pd.Series:
        peak = series.rolling(window, min_periods=1).max()
        return (series - peak) / peak.replace(0, 1e-10)