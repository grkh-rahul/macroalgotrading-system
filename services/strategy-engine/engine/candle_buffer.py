"""
engine/candle_buffer.py
========================
Thread-safe rolling candle buffer per (symbol, interval) pair.

One buffer instance is shared across ALL strategies subscribed to the same
pair — candles are stored once regardless of how many strategies need them.

The buffer grows up to ``max_size`` candles then drops the oldest.  When a
new candle arrives it is appended and the DataFrame cache is invalidated.

Usage
-----
buf = CandleBuffer(symbol="BTCUSDT", interval="1m", max_size=500)
buf.append(candle_dict)

if buf.ready(min_candles=200):
    df = buf.to_dataframe()      # pandas DataFrame, newest = last row
    latest = buf.latest          # most recent candle dict
"""

from __future__ import annotations

import threading
from collections import deque
from datetime import datetime
from typing import Optional

import pandas as pd


class CandleBuffer:
    """
    Rolling window of raw candle dicts for one (symbol, interval) pair.

    Thread-safe: append() and to_dataframe() can be called from different
    threads simultaneously.
    """

    # Columns guaranteed to exist in every candle dict from the data-ingestor
    CANDLE_COLUMNS = [
        "open_time", "open", "high", "low", "close", "volume",
        "change %", "buy_volume", "sell_volume", "net_volume",
        "candle_range", "candle_body", "body_ratio", "vwap", "trades",
    ]

    def __init__(self, symbol: str, interval: str, max_size: int = 500):
        self.symbol   = symbol
        self.interval = interval
        self.max_size = max_size

        self._lock     = threading.Lock()
        self._buf: deque[dict] = deque(maxlen=max_size)
        self._df_cache: Optional[pd.DataFrame] = None
        self._dirty    = True   # True = cache is stale, rebuild on next to_dataframe()

        # stats
        self.total_received = 0
        self.last_candle_at: Optional[datetime] = None

    # ── public API ─────────────────────────────────────────────────────────

    def append(self, candle: dict) -> None:
        """Add a new closed candle. Invalidates the DataFrame cache."""
        with self._lock:
            self._buf.append(candle)
            self._dirty = True
            self.total_received += 1
            self.last_candle_at = datetime.utcnow()

    def ready(self, min_candles: int) -> bool:
        """Return True if the buffer holds at least ``min_candles`` entries."""
        with self._lock:
            return len(self._buf) >= min_candles

    @property
    def size(self) -> int:
        with self._lock:
            return len(self._buf)

    @property
    def latest(self) -> Optional[dict]:
        """Return the most recent candle dict, or None if buffer is empty."""
        with self._lock:
            return self._buf[-1] if self._buf else None

    def to_dataframe(self) -> pd.DataFrame:
        """
        Return all buffered candles as a pandas DataFrame.

        The result is cached — repeated calls with no new candles are free.
        Newest candle is the last row.

        The DataFrame contains only the standard OHLCV + derived columns
        guaranteed by the data-ingestor.  Feature columns (EMA, RSI, etc.)
        are added by FeatureEngine on top of this base DataFrame.
        """
        with self._lock:
            if not self._dirty and self._df_cache is not None:
                return self._df_cache.copy()

            if not self._buf:
                return pd.DataFrame(columns=self.CANDLE_COLUMNS)

            rows = list(self._buf)

        # Build outside lock to minimise contention
        df = pd.DataFrame(rows)

        # Ensure numeric types for all OHLCV columns
        numeric_cols = [
            "open", "high", "low", "close", "volume",
            "change %", "buy_volume", "sell_volume", "net_volume",
            "candle_range", "candle_body", "body_ratio", "vwap", "trades",
        ]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        # Parse open_time to datetime if it's a string
        if "open_time" in df.columns and df["open_time"].dtype == object:
            df["open_time"] = pd.to_datetime(df["open_time"], utc=True, errors="coerce")

        df = df.reset_index(drop=True)

        with self._lock:
            self._df_cache = df
            self._dirty    = False

        return df.copy()

    def __repr__(self):
        return (
            f"CandleBuffer({self.symbol} {self.interval} "
            f"size={self.size}/{self.max_size})"
        )


class BufferRegistry:
    """
    Global registry of all CandleBuffer instances.

    The engine creates one buffer per unique (symbol, interval) pair on
    startup.  All strategies sharing a pair share the same buffer object.
    """

    def __init__(self):
        self._buffers: dict[str, CandleBuffer] = {}
        self._lock = threading.Lock()

    def get_or_create(
        self,
        symbol   : str,
        interval : str,
        max_size : int = 500,
    ) -> CandleBuffer:
        key = f"{symbol}_{interval}"
        with self._lock:
            if key not in self._buffers:
                self._buffers[key] = CandleBuffer(symbol, interval, max_size)
            return self._buffers[key]

    def get(self, symbol: str, interval: str) -> Optional[CandleBuffer]:
        key = f"{symbol}_{interval}"
        with self._lock:
            return self._buffers.get(key)

    def all_pairs(self) -> list[tuple[str, str]]:
        with self._lock:
            return [(k.split("_")[0], k.split("_")[1]) for k in self._buffers]

    def stats(self) -> dict:
        with self._lock:
            return {
                k: {
                    "size":           buf.size,
                    "total_received": buf.total_received,
                    "last_candle_at": buf.last_candle_at.isoformat()
                                      if buf.last_candle_at else None,
                }
                for k, buf in self._buffers.items()
            }