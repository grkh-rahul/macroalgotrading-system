"""
core/capital_manager.py
========================
Per-strategy capital isolation.

Every strategy gets a fixed slice of total capital defined in config.
No strategy can consume another's allocation even if it is idle.

Capital lifecycle per trade
----------------------------
  1. block(session_id, amount)
       Capital is reserved — cannot be used for another trade in the same
       strategy. This happens BEFORE the order is sent to EG.

  2. On FILLED confirmation:
       commit(session_id)
       Blocked amount becomes committed (in active use).

  3. On CLOSED / CANCELLED / REJECTED:
       release(session_id, realised_pnl)
       Committed (or blocked if never filled) is returned.
       Total capital is updated by realised_pnl.

Redis persistence
-----------------
Capital state is written to pm:capital after every mutation so it
survives a PM restart. On startup, load_from_redis() restores it.
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, asdict
from typing import Dict, Optional

import redis

logger = logging.getLogger(__name__)

_REDIS_KEY = "pm:capital"


@dataclass
class CapitalBucket:
    """
    Tracks capital for one strategy.

    invariant: blocked + committed + available == total_allocated (approximately)
    The small difference comes from accumulated P&L — total_allocated grows
    (or shrinks) as profitable (or losing) trades are closed.
    """
    strategy        : str
    total_allocated : float   # fixed slice of account capital
    available       : float   # can be used for new trades
    blocked         : float   # reserved for pending orders
    committed       : float   # in active positions

    # session_id → amount blocked/committed for that specific position
    _blocked_map    : Dict[str, float] = None
    _committed_map  : Dict[str, float] = None

    def __post_init__(self):
        if self._blocked_map   is None: self._blocked_map   = {}
        if self._committed_map is None: self._committed_map = {}


class CapitalManager:
    """
    Thread-safe capital accounting with per-strategy isolation.
    """

    def __init__(self, redis_client: redis.Redis,
                 initial_capital: float,
                 strategy_allocations: dict[str, float]):
        """
        Parameters
        ----------
        initial_capital         Total account capital in USDT.
        strategy_allocations    {strategy_name: fraction} e.g. {"EMA": 0.40}
        """
        self._redis = redis_client
        self._lock  = threading.Lock()
        self._total_capital = initial_capital
        self._buckets: Dict[str, CapitalBucket] = {}
        self._allocations = strategy_allocations

        self._init_buckets(initial_capital, strategy_allocations)
        logger.info("💰 CapitalManager initialised — total: $%.2f", initial_capital)

    # ── Startup ───────────────────────────────────────────────────────────────

    def _init_buckets(self, capital: float, allocs: dict) -> None:
        for strategy, fraction in allocs.items():
            if strategy == "_reserve":
                continue
            allocated = capital * fraction
            self._buckets[strategy] = CapitalBucket(
                strategy        = strategy,
                total_allocated = allocated,
                available       = allocated,
                blocked         = 0.0,
                committed       = 0.0,
            )
            logger.info("  └─ %s: $%.2f (%.0f%%)",
                        strategy, allocated, fraction * 100)

    def load_from_redis(self) -> bool:
        """Restore capital state after crash. Returns True if data found."""
        try:
            blob = self._redis.get(_REDIS_KEY)
            if not blob:
                return False
            data = json.loads(blob)
            with self._lock:
                self._total_capital = data.get("total_capital", self._total_capital)
                for strategy, bucket_data in data.get("buckets", {}).items():
                    if strategy in self._buckets:
                        b = self._buckets[strategy]
                        b.total_allocated = bucket_data["total_allocated"]
                        b.available       = bucket_data["available"]
                        b.blocked         = bucket_data["blocked"]
                        b.committed       = bucket_data["committed"]
                        b._blocked_map    = bucket_data.get("blocked_map", {})
                        b._committed_map  = bucket_data.get("committed_map", {})
            logger.info("♻️  Capital restored from Redis: $%.2f", self._total_capital)
            return True
        except Exception as exc:
            logger.error("Capital Redis restore failed: %s", exc)
            return False

    def sync_from_exchange(self, exchange_balance_usdt: float) -> None:
        """
        Called after reconciliation. Updates total capital and redistributes
        allocations proportionally if the balance has changed.
        """
        with self._lock:
            old = self._total_capital
            self._total_capital = exchange_balance_usdt
            if abs(old - exchange_balance_usdt) > 0.01:
                logger.warning(
                    "⚠️  Capital drift detected: internal=%.2f exchange=%.2f",
                    old, exchange_balance_usdt
                )
                # Redistribute: keep relative fractions, adjust totals
                for strategy, fraction in self._allocations.items():
                    if strategy == "_reserve" or strategy not in self._buckets:
                        continue
                    b = self._buckets[strategy]
                    new_total = exchange_balance_usdt * fraction
                    # available = new_total - blocked - committed
                    b.total_allocated = new_total
                    b.available = max(0.0, new_total - b.blocked - b.committed)
            self._persist()

    # ── Operations ────────────────────────────────────────────────────────────

    def block(self, strategy: str, session_id: str, amount: float) -> bool:
        """
        Reserve capital for a pending order.
        Returns False if the strategy has insufficient available capital.
        Must be called BEFORE sending OrderRequest to EG.
        """
        with self._lock:
            bucket = self._buckets.get(strategy)
            if bucket is None:
                logger.error("No capital bucket for strategy: %s", strategy)
                return False
            if amount > bucket.available:
                logger.warning(
                    "Insufficient capital for %s: need $%.2f have $%.2f",
                    strategy, amount, bucket.available
                )
                return False
            bucket.available -= amount
            bucket.blocked   += amount
            bucket._blocked_map[session_id] = amount
            self._persist()
            logger.debug("🔒 Blocked $%.2f for %s [%s]", amount, strategy, session_id)
            return True

    def commit(self, strategy: str, session_id: str) -> None:
        """
        Move blocked capital to committed when order is FILLED.
        Called after receiving FILLED confirmation from EG.
        """
        with self._lock:
            bucket = self._buckets.get(strategy)
            if not bucket:
                return
            amount = bucket._blocked_map.pop(session_id, 0.0)
            if amount == 0:
                logger.warning("commit() called for unknown session: %s", session_id)
                return
            bucket.blocked              -= amount
            bucket.committed            += amount
            bucket._committed_map[session_id] = amount
            self._persist()
            logger.debug("✅ Committed $%.2f for %s [%s]", amount, strategy, session_id)

    def release(self, strategy: str, session_id: str,
                realised_pnl: float) -> None:
        """
        Release capital after a position is CLOSED or CANCELLED.

        For a closed trade: committed amount is returned + P&L applied.
        For a cancelled/rejected trade: blocked amount is returned, no P&L.
        """
        with self._lock:
            bucket = self._buckets.get(strategy)
            if not bucket:
                return

            # Try committed first (filled position closed)
            amount = bucket._committed_map.pop(session_id, None)
            if amount is not None:
                bucket.committed        -= amount
                bucket.total_allocated  += realised_pnl
                bucket.available        = (bucket.total_allocated
                                           - bucket.blocked
                                           - bucket.committed)
                logger.info(
                    "💸 Released committed $%.2f pnl=$%.2f [%s] "
                    "→ available=$%.2f",
                    amount, realised_pnl, strategy, bucket.available
                )
            else:
                # Try blocked (cancelled/rejected order)
                amount = bucket._blocked_map.pop(session_id, 0.0)
                bucket.blocked   -= amount
                bucket.available += amount
                logger.info(
                    "🔓 Released blocked $%.2f (no fill) [%s] "
                    "→ available=$%.2f",
                    amount, strategy, bucket.available
                )

            # Safety floor
            bucket.blocked   = max(0.0, bucket.blocked)
            bucket.committed = max(0.0, bucket.committed)
            bucket.available = max(0.0, bucket.available)
            self._persist()

    # ── Queries ───────────────────────────────────────────────────────────────

    def available_for(self, strategy: str) -> float:
        with self._lock:
            b = self._buckets.get(strategy)
            return b.available if b else 0.0

    def get_total_capital(self) -> float:
        with self._lock:
            return self._total_capital

    def summary(self) -> dict:
        with self._lock:
            buckets = {}
            for name, b in self._buckets.items():
                buckets[name] = {
                    "total_allocated": round(b.total_allocated, 2),
                    "available":       round(b.available,       2),
                    "blocked":         round(b.blocked,         2),
                    "committed":       round(b.committed,       2),
                }
            return {
                "total_capital": round(self._total_capital, 2),
                "buckets": buckets,
            }

    # ── Redis persistence ─────────────────────────────────────────────────────

    def _persist(self) -> None:
        try:
            data = {
                "total_capital": self._total_capital,
                "buckets": {
                    name: {
                        "total_allocated": b.total_allocated,
                        "available":       b.available,
                        "blocked":         b.blocked,
                        "committed":       b.committed,
                        "blocked_map":     b._blocked_map,
                        "committed_map":   b._committed_map,
                    }
                    for name, b in self._buckets.items()
                }
            }
            self._redis.set(_REDIS_KEY, json.dumps(data))
        except Exception as exc:
            logger.error("Capital Redis persist failed: %s", exc)
