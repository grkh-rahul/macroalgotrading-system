"""
tests/helpers.py
=================
Shared test utilities — candle factories, DataFrame builders.
Import these in every test module instead of duplicating fixture code.
"""

from __future__ import annotations

import random
from datetime import datetime, timezone, timedelta

import numpy as np
import pandas as pd


# ── Candle factory ────────────────────────────────────────────────────────────

def make_candle(
    close      : float = 50000.0,
    open_      : float = None,
    high       : float = None,
    low        : float = None,
    volume     : float = 1000.0,
    open_time  : str   = None,
    change_pct : float = 0.0,
) -> dict:
    """
    Build a single candle dict that matches what data-ingestor publishes.
    All derived fields (candle_range, body_ratio, vwap, etc.) are included
    so the CandleBuffer and FeatureEngine receive a complete row.
    """
    o = open_  if open_  is not None else close * (1 - change_pct / 100)
    h = high   if high   is not None else max(o, close) * 1.002
    l = low    if low    is not None else min(o, close) * 0.998
    v = volume

    buy_vol  = v * 0.55
    sell_vol = v * 0.45
    net_vol  = buy_vol - sell_vol
    vwap     = (h + l + close) / 3

    return {
        "symbol":       "BTCUSDT",
        "timeframe":    "4h",
        "open_time":    open_time or datetime.now(timezone.utc).isoformat(),
        "open":         o,
        "high":         h,
        "low":          l,
        "close":        close,
        "volume":       v,
        "change %":     change_pct,
        "buy_volume":   buy_vol,
        "sell_volume":  sell_vol,
        "net_volume":   net_vol,
        "candle_range": h - l,
        "candle_body":  close - o,
        "body_ratio":   (close - o) / (h - l) if (h - l) > 0 else 0,
        "vwap":         vwap,
        "trades":       int(v / 0.1),
    }


def make_candle_series(
    n          : int   = 300,
    start_price: float = 50000.0,
    trend      : float = 0.0002,   # per-candle drift  (+0.02% = slow uptrend)
    volatility : float = 0.008,    # per-candle std dev
    volume     : float = 1000.0,
    symbol     : str   = "BTCUSDT",
    interval   : str   = "4h",
) -> list[dict]:
    """
    Generate a realistic list of n candles with configurable trend and noise.
    Useful for warming up buffers and testing indicator computation.
    """
    candles = []
    price   = start_price
    t0      = datetime.now(timezone.utc) - timedelta(hours=4 * n)

    for i in range(n):
        ret   = trend + volatility * random.gauss(0, 1)
        o     = price
        c     = o * (1 + ret)
        h     = max(o, c) * (1 + abs(random.gauss(0, 0.002)))
        l     = min(o, c) * (1 - abs(random.gauss(0, 0.002)))
        v     = volume * (0.5 + random.random())
        bv    = v * random.uniform(0.4, 0.6)
        sv    = v - bv
        vwap  = (h + l + c) / 3
        ts    = (t0 + timedelta(hours=4 * i)).isoformat()

        candles.append({
            "symbol":       symbol,
            "timeframe":    interval,
            "open_time":    ts,
            "open":         round(o, 2),
            "high":         round(h, 2),
            "low":          round(l, 2),
            "close":        round(c, 2),
            "volume":       round(v, 4),
            "change %":     round(ret * 100, 4),
            "buy_volume":   round(bv, 4),
            "sell_volume":  round(sv, 4),
            "net_volume":   round(bv - sv, 4),
            "candle_range": round(h - l, 4),
            "candle_body":  round(c - o, 4),
            "body_ratio":   round((c - o) / (h - l), 4) if (h - l) > 0 else 0,
            "vwap":         round(vwap, 2),
            "trades":       int(v * 10),
        })
        price = c

    return candles


def make_ohlcv_df(
    n          : int   = 300,
    start_price: float = 50000.0,
    trend      : float = 0.0002,
    volatility : float = 0.008,
) -> pd.DataFrame:
    """Return candle series as a DataFrame — ready for FeatureEngine."""
    candles = make_candle_series(n, start_price, trend, volatility)
    df = pd.DataFrame(candles)
    numeric = [
        "open", "high", "low", "close", "volume",
        "change %", "buy_volume", "sell_volume", "net_volume",
        "candle_range", "candle_body", "body_ratio", "vwap", "trades",
    ]
    for col in numeric:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def make_golden_cross_series(n_before: int = 210) -> list[dict]:
    """
    Generate a candle series where a Golden Cross (EMA50 > EMA200) occurs
    at the very last candle. Useful for testing EMA crossover strategy entry.

    Method: start with a downtrend (EMA50 < EMA200), then switch to
    a strong uptrend for the final candles to force the cross.
    """
    # Downtrend phase — ensures EMA50 starts below EMA200
    down = make_candle_series(n_before, start_price=50000.0, trend=-0.0005, volatility=0.005)
    # Strong uptrend final candles — forces EMA50 to cross above EMA200
    up   = make_candle_series(30, start_price=down[-1]["close"], trend=0.008, volatility=0.002)
    return down + up


def make_death_cross_series(n_before: int = 210) -> list[dict]:
    """
    Generate a candle series where a Death Cross (EMA50 < EMA200) occurs
    at the very last candle.
    """
    up   = make_candle_series(n_before, start_price=50000.0, trend=0.0005, volatility=0.005)
    down = make_candle_series(30, start_price=up[-1]["close"], trend=-0.008, volatility=0.002)
    return up + down
