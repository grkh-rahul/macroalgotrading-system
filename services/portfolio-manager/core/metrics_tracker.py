"""
core/metrics_tracker.py
========================
Tracks performance metrics across all strategies and symbols.

Metrics computed
-----------------
  Overall:        total trades, win rate, profit factor, Sharpe ratio,
                  total P&L, max drawdown, daily P&L
  Per-strategy:   same breakdown isolated to each strategy's trades
  Per-symbol:     same breakdown isolated to each symbol

Drawdown tracking
-----------------
  Peak capital is tracked and updated after every close.
  daily_drawdown_pct  = abs(today's negative P&L) / capital at day start
  overall_drawdown_pct= (peak - current) / peak

The circuit breaker reads daily and overall drawdown from here.

Redis persistence
-----------------
  Critical drawdown state is persisted after every trade so a PM crash
  does not reset daily drawdown to 0% (which would bypass the circuit breaker).

  Key: pm:metrics  (JSON blob)
  Persisted fields: capital, peak_capital, day_start_capital, today,
                    max_drawdown_pct, daily_pnl history.
  Accumulator trade history is NOT persisted (too large) — win rate / Sharpe
  are reset on restart, which is acceptable. Drawdown is the safety-critical field.
"""

from __future__ import annotations

import json
import logging
import threading
from collections import defaultdict
from datetime import datetime, timezone
from typing import Dict, List, Optional

import numpy as np
import redis

logger = logging.getLogger(__name__)

_REDIS_KEY = "pm:metrics"


def _today_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


class _Accumulator:
    """Simple P&L accumulator used at every level of aggregation."""
    __slots__ = (
        "trades", "wins", "losses",
        "total_pnl", "gross_profit", "gross_loss",
        "returns",
    )

    def __init__(self):
        self.trades       = 0
        self.wins         = 0
        self.losses       = 0
        self.total_pnl    = 0.0
        self.gross_profit = 0.0
        self.gross_loss   = 0.0
        self.returns: List[float] = []

    def record(self, pnl: float, capital_before: float) -> None:
        self.trades    += 1
        self.total_pnl += pnl
        if pnl > 0:
            self.wins         += 1
            self.gross_profit += pnl
        else:
            self.losses    += 1
            self.gross_loss += abs(pnl)

        if capital_before > 0:
            self.returns.append(pnl / capital_before)

        # Cap returns history
        if len(self.returns) > 2000:
            self.returns = self.returns[-2000:]

    @property
    def win_rate(self) -> float:
        return (self.wins / self.trades * 100) if self.trades > 0 else 0.0

    @property
    def profit_factor(self) -> float:
        return (self.gross_profit / self.gross_loss
                if self.gross_loss > 0 else float("inf"))

    @property
    def sharpe(self) -> float:
        if len(self.returns) < 2:
            return 0.0
        arr = np.array(self.returns)
        std = arr.std()
        if std == 0:
            return 0.0
        return float(arr.mean() / std * (252 ** 0.5))

    def to_dict(self) -> dict:
        return {
            "trades":        self.trades,
            "wins":          self.wins,
            "losses":        self.losses,
            "win_rate":      round(self.win_rate,     2),
            "total_pnl":     round(self.total_pnl,    4),
            "profit_factor": round(self.profit_factor,4),
            "sharpe":        round(self.sharpe,        4),
        }


class MetricsTracker:

    def __init__(self, initial_capital: float,
                 redis_client: Optional[redis.Redis] = None):
        self._redis         = redis_client
        self._lock          = threading.RLock()
        self._overall       = _Accumulator()
        self._by_strategy: Dict[str, _Accumulator] = defaultdict(_Accumulator)
        self._by_symbol  : Dict[str, _Accumulator] = defaultdict(_Accumulator)

        # Drawdown tracking — these are persisted
        self._capital           = initial_capital
        self._peak_capital      = initial_capital
        self._day_start_capital = initial_capital
        self._today             = _today_str()
        self._max_drawdown_pct  = 0.0

        # Daily P&L history (last 30 days) — persisted
        self._daily_pnl: Dict[str, float] = defaultdict(float)

    def load_from_redis(self) -> bool:
        """
        Restore critical drawdown state after a crash.
        Must be called at startup before any circuit breaker checks.
        Returns True if data was found and restored.
        """
        if not self._redis:
            return False
        try:
            blob = self._redis.get(_REDIS_KEY)
            if not blob:
                return False
            data = json.loads(blob)
            with self._lock:
                self._capital           = data.get("capital",           self._capital)
                self._peak_capital      = data.get("peak_capital",      self._peak_capital)
                self._day_start_capital = data.get("day_start_capital", self._day_start_capital)
                self._today             = data.get("today",             self._today)
                self._max_drawdown_pct  = data.get("max_drawdown_pct",  0.0)
                self._daily_pnl         = defaultdict(
                    float, data.get("daily_pnl", {})
                )
            logger.info(
                "♻️  MetricsTracker restored: capital=%.2f peak=%.2f "
                "max_dd=%.2f%% today_pnl=%.2f",
                self._capital, self._peak_capital,
                self._max_drawdown_pct,
                self._daily_pnl.get(self._today, 0.0)
            )
            return True
        except Exception as exc:
            logger.error("MetricsTracker Redis restore failed: %s", exc)
            return False

    def update_capital(self, new_capital: float) -> None:
        """Called when exchange balance is synced."""
        with self._lock:
            self._capital = new_capital
            if new_capital > self._peak_capital:
                self._peak_capital = new_capital

    def record_trade(self, strategy: str, symbol: str,
                     pnl: float) -> None:
        """
        Call after every position CLOSE.
        """
        with self._lock:
            capital_before = self._capital

            # Roll daily tracking if day changed
            today = _today_str()
            if today != self._today:
                self._today             = today
                self._day_start_capital = self._capital

            self._overall.record(pnl, capital_before)
            self._by_strategy[strategy].record(pnl, capital_before)
            self._by_symbol[symbol].record(pnl, capital_before)

            # Update capital
            self._capital += pnl
            self._daily_pnl[today] += pnl

            # Update peak and max drawdown
            if self._capital > self._peak_capital:
                self._peak_capital = self._capital

            if self._peak_capital > 0:
                dd = (self._peak_capital - self._capital) / self._peak_capital * 100
                self._max_drawdown_pct = max(self._max_drawdown_pct, dd)

        logger.info(
            "📊 Trade recorded: %s/%s pnl=%.4f capital=%.2f "
            "win_rate=%.1f%% dd=%.2f%%",
            strategy, symbol, pnl, self._capital,
            self._overall.win_rate, self._max_drawdown_pct
        )
        self._persist()

    def _persist(self) -> None:
        """Write critical drawdown state to Redis."""
        if not self._redis:
            return
        try:
            data = {
                "capital":           self._capital,
                "peak_capital":      self._peak_capital,
                "day_start_capital": self._day_start_capital,
                "today":             self._today,
                "max_drawdown_pct":  self._max_drawdown_pct,
                "daily_pnl":         dict(self._daily_pnl),
            }
            self._redis.set(_REDIS_KEY, json.dumps(data))
        except Exception as exc:
            logger.error("MetricsTracker Redis persist failed: %s", exc)

    def daily_drawdown_pct(self) -> float:
        """
        Today's drawdown relative to start-of-day capital.
        Only negative daily P&L counts.
        """
        with self._lock:
            today_pnl = self._daily_pnl.get(_today_str(), 0.0)
            if today_pnl >= 0 or self._day_start_capital <= 0:
                return 0.0
            return abs(today_pnl) / self._day_start_capital * 100

    def overall_drawdown_pct(self) -> float:
        with self._lock:
            return self._max_drawdown_pct

    def current_capital(self) -> float:
        with self._lock:
            return self._capital

    def summary(self) -> dict:
        with self._lock:
            return {
                "capital": {
                    "current":         round(self._capital,        2),
                    "peak":            round(self._peak_capital,   2),
                    "max_drawdown_pct":round(self._max_drawdown_pct,2),
                    "daily_dd_pct":    round(self.daily_drawdown_pct(), 2),
                },
                "overall":     self._overall.to_dict(),
                "by_strategy": {k: v.to_dict()
                                for k, v in self._by_strategy.items()},
                "by_symbol":   {k: v.to_dict()
                                for k, v in self._by_symbol.items()},
                "daily_pnl":   dict(self._daily_pnl),
            }