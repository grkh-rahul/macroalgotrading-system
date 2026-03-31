"""
core/circuit_breaker.py
========================
Two-level circuit breaker system.

Level 1 — Strategy+Symbol breaker
  Triggered by N consecutive losses for a specific strategy+symbol combo.
  Blocks new entries for COOLDOWN_PERIOD_MINUTES after trigger.
  Resets automatically when cooldown expires.

Level 2 — Portfolio breaker
  Triggered by daily or overall drawdown limits, or emergency stop.
  Blocks ALL new entries until manually reset (or daily reset at midnight).

Thread-safe. Persisted to Redis so it survives restarts.
"""

from __future__ import annotations

import json
import logging
import threading
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional

import redis

logger = logging.getLogger(__name__)

_REDIS_KEY = "pm:circuit_breakers"


def _now() -> datetime:
    return datetime.now(timezone.utc)


class CircuitBreaker:

    def __init__(self,
                 redis_client           : redis.Redis,
                 max_consecutive_losses : int,
                 cooldown_minutes       : int,
                 max_daily_dd_pct       : float,
                 max_overall_dd_pct     : float):

        self._redis             = redis_client
        self._lock              = threading.Lock()
        self._max_losses        = max_consecutive_losses
        self._cooldown          = timedelta(minutes=cooldown_minutes)
        self._max_daily_dd      = max_daily_dd_pct
        self._max_overall_dd    = max_overall_dd_pct

        # {f"{strategy}_{symbol}" → {consecutive_losses, blocked_until}}
        self._symbol_breakers: Dict[str, dict] = defaultdict(
            lambda: {"consecutive_losses": 0, "blocked_until": None}
        )

        self._daily_breach   = False
        self._overall_breach = False
        self._emergency      = False
        self._last_daily_reset: datetime = _now().replace(
            hour=0, minute=0, second=0, microsecond=0
        )

    # ── Public API ────────────────────────────────────────────────────────────

    @property
    def emergency_stop(self) -> bool:
        with self._lock:
            return self._emergency

    def set_emergency_stop(self, active: bool) -> None:
        with self._lock:
            self._emergency = active
            logger.warning("🚨 Emergency stop set to: %s", active)
        self._persist()

    def trading_allowed(self, strategy: str, symbol: str) -> bool:
        """Check Level-1 breaker for a specific strategy+symbol."""
        with self._lock:
            key = f"{strategy}_{symbol}"
            breaker = self._symbol_breakers[key]
            blocked_until = breaker.get("blocked_until")
            if blocked_until is None:
                return True
            # Parse ISO string back to datetime
            if isinstance(blocked_until, str):
                blocked_until = datetime.fromisoformat(blocked_until)
            if _now() >= blocked_until:
                # Cooldown expired — auto-reset
                breaker["blocked_until"]       = None
                breaker["consecutive_losses"]  = 0
                logger.info("🔓 Circuit breaker expired for %s", key)
                self._persist()
                return True
            remaining = (blocked_until - _now()).seconds // 60
            logger.debug("Circuit breaker active for %s — %dm remaining", key, remaining)
            return False

    def record_outcome(self, strategy: str, symbol: str, pnl: float) -> None:
        """Call after every trade close. Updates consecutive loss counter."""
        with self._lock:
            key     = f"{strategy}_{symbol}"
            breaker = self._symbol_breakers[key]

            if pnl < 0:
                breaker["consecutive_losses"] += 1
                if breaker["consecutive_losses"] >= self._max_losses:
                    until = _now() + self._cooldown
                    breaker["blocked_until"] = until.isoformat()
                    logger.warning(
                        "⚡ Circuit breaker TRIPPED for %s "
                        "(%d consecutive losses) — blocked until %s",
                        key, breaker["consecutive_losses"], until
                    )
            else:
                breaker["consecutive_losses"] = 0
                breaker["blocked_until"]      = None

        self._persist()

    def check_drawdowns(self, daily_dd_pct: float,
                        overall_dd_pct: float) -> None:
        """
        Called periodically by metrics_tracker.
        Updates portfolio-level breakers.
        """
        with self._lock:
            # Daily reset at midnight UTC
            today = _now().date()
            if today > self._last_daily_reset.date():
                self._daily_breach       = False
                self._last_daily_reset   = _now()
                logger.info("🔄 Daily drawdown breaker reset")

            if daily_dd_pct >= self._max_daily_dd:
                if not self._daily_breach:
                    logger.warning(
                        "⚡ Daily drawdown limit breached: %.2f%% >= %.2f%%",
                        daily_dd_pct, self._max_daily_dd
                    )
                self._daily_breach = True

            if overall_dd_pct >= self._max_overall_dd:
                if not self._overall_breach:
                    logger.warning(
                        "⚡ Overall drawdown limit breached: %.2f%% >= %.2f%%",
                        overall_dd_pct, self._max_overall_dd
                    )
                self._overall_breach = True

        self._persist()

    def portfolio_trading_allowed(self) -> bool:
        """Returns False if any portfolio-level breaker is active."""
        with self._lock:
            return not (self._emergency or
                        self._daily_breach or
                        self._overall_breach)

    def reset_daily_breach(self) -> None:
        with self._lock:
            self._daily_breach = False
        self._persist()

    def reset_overall_breach(self) -> None:
        with self._lock:
            self._overall_breach = False
        self._persist()

    def status(self) -> dict:
        with self._lock:
            active_symbol = {
                k: v for k, v in self._symbol_breakers.items()
                if v.get("blocked_until") is not None
            }
            return {
                "emergency_stop":       self._emergency,
                "daily_breach":         self._daily_breach,
                "overall_breach":       self._overall_breach,
                "active_symbol_count":  len(active_symbol),
                "active_symbol_breakers": active_symbol,
            }

    # ── Redis persistence ─────────────────────────────────────────────────────

    def _persist(self) -> None:
        try:
            data = {
                "emergency":         self._emergency,
                "daily_breach":      self._daily_breach,
                "overall_breach":    self._overall_breach,
                "last_daily_reset":  self._last_daily_reset.isoformat(),
                "symbol_breakers":   dict(self._symbol_breakers),
            }
            self._redis.set(_REDIS_KEY, json.dumps(data))
        except Exception as exc:
            logger.error("CircuitBreaker Redis persist failed: %s", exc)

    def load_from_redis(self) -> None:
        try:
            blob = self._redis.get(_REDIS_KEY)
            if not blob:
                return
            data = json.loads(blob)
            with self._lock:
                self._emergency      = data.get("emergency",      False)
                self._daily_breach   = data.get("daily_breach",   False)
                self._overall_breach = data.get("overall_breach", False)
                ldr = data.get("last_daily_reset")
                if ldr:
                    self._last_daily_reset = datetime.fromisoformat(ldr)
                for k, v in data.get("symbol_breakers", {}).items():
                    self._symbol_breakers[k] = v
            logger.info("♻️  CircuitBreaker state restored from Redis")
        except Exception as exc:
            logger.error("CircuitBreaker Redis load failed: %s", exc)
