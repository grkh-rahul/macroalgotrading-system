"""
core/candle_store.py
=====================
Lightweight rolling candle buffer for the PM's internal use.

The PM subscribes to candle_data:{SYMBOL}:{INTERVAL} for two purposes:
  1. Trail manager — needs latest ATR to recompute stop levels.
  2. Partial manager — needs latest close price to check R-multiple.

This is NOT a copy of strategy-engine's full FeatureEngine.
We only compute what the PM needs: ATR and latest close.

ATR formula used: Wilder's smoothed ATR (same as FeatureEngine).
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from typing import Dict, Optional, Tuple

import numpy as np

logger = logging.getLogger(__name__)

_DEFAULT_MAXSIZE = 300   # enough for ATR(200) with headroom


class CandleWindow:
    """Rolling window of OHLC data for one (symbol, interval) pair."""

    def __init__(self, symbol: str, interval: str, maxsize: int = _DEFAULT_MAXSIZE):
        self.symbol   = symbol
        self.interval = interval
        self._q: deque = deque(maxlen=maxsize)
        self._lock = threading.Lock()

    def append(self, candle: dict) -> None:
        with self._lock:
            self._q.append({
                "open":  float(candle.get("open",  0)),
                "high":  float(candle.get("high",  0)),
                "low":   float(candle.get("low",   0)),
                "close": float(candle.get("close", 0)),
            })

    @property
    def latest_close(self) -> Optional[float]:
        with self._lock:
            return self._q[-1]["close"] if self._q else None

    def atr(self, period: int = 14) -> Optional[float]:
        """
        Wilder's ATR. Returns None if insufficient data.
        """
        with self._lock:
            data = list(self._q)

        if len(data) < period + 1:
            return None

        # True Range
        tr_list = []
        for i in range(1, len(data)):
            high  = data[i]["high"]
            low   = data[i]["low"]
            prev_close = data[i - 1]["close"]
            tr = max(
                high - low,
                abs(high - prev_close),
                abs(low  - prev_close),
            )
            tr_list.append(tr)

        if len(tr_list) < period:
            return None

        # Wilder's smoothing
        tr_arr = np.array(tr_list)
        atr    = float(tr_arr[:period].mean())   # seed with simple mean
        for tr in tr_arr[period:]:
            atr = (atr * (period - 1) + tr) / period

        return round(atr, 8)

    def ready(self, min_candles: int) -> bool:
        with self._lock:
            return len(self._q) >= min_candles

    def __len__(self) -> int:
        with self._lock:
            return len(self._q)


class CandleStore:
    """Registry of CandleWindows, one per (symbol, interval) pair."""

    def __init__(self):
        self._windows: Dict[Tuple[str, str], CandleWindow] = {}
        self._lock = threading.Lock()

    def on_candle(self, symbol: str, interval: str, candle: dict) -> None:
        """Called for every closed candle received from data-ingestor."""
        key = (symbol, interval)
        with self._lock:
            if key not in self._windows:
                self._windows[key] = CandleWindow(symbol, interval)
        self._windows[key].append(candle)

    def get_window(self, symbol: str,
                   interval: str) -> Optional[CandleWindow]:
        return self._windows.get((symbol, interval))

    def latest_close(self, symbol: str, interval: str) -> Optional[float]:
        w = self.get_window(symbol, interval)
        return w.latest_close if w else None

    def atr(self, symbol: str, interval: str,
            period: int = 14) -> Optional[float]:
        w = self.get_window(symbol, interval)
        return w.atr(period) if w else None

    def all_pairs(self):
        with self._lock:
            return list(self._windows.keys())
