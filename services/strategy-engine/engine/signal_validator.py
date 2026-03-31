"""
engine/signal_validator.py
===========================
Validates, deduplicates, and rate-limits signals before they reach Redis.

Action vocabulary
-----------------
BUY   — enter long  (PM closes open SHORT first if opposite_signal_closes=True)
SELL  — enter short (PM closes open LONG  first if opposite_signal_closes=True)
HOLD  — informational, passes through without checks

There are no CLOSE_LONG / CLOSE_SHORT actions. Closing is handled by
the portfolio-manager when it receives an opposite entry signal with
opposite_signal_closes=True. The validator only deals with entry signals.

Rules applied to BUY / SELL (in order)
----------------------------------------
1. Confidence threshold
   Signals below strategy.MIN_CONFIDENCE are dropped.

2. Cooldown
   Same strategy+pair cannot fire a new entry within strategy.COOLDOWN_S
   seconds of the last accepted entry.
   Set COOLDOWN_S=0 to disable.

3. Deduplication
   Same action (BUY/SELL) cannot fire twice in a row on the same
   strategy+pair without an intervening opposite action.

   Exception: when opposite_signal_closes=True, a BUY always resets
   dedup state after a SELL (and vice versa), so the next BUY is never
   blocked even if it follows a BUY on a different side.

All state is keyed by (strategy, symbol, interval) — strategies on
different pairs never interfere with each other.
"""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timezone
from typing import Optional

from engine.base_strategy import Signal

logger = logging.getLogger(__name__)

# Informational — bypass all rules
_INFO_ACTIONS  = {"HOLD"}

# Entry actions — subject to all three rules
_ENTRY_ACTIONS = {"BUY", "SELL"}


class SignalValidator:
    """
    Thread-safe signal gate.

    validate() returns the Signal if it passes all rules, or None if
    rejected (with a debug-level log explaining why).
    """

    def __init__(self):
        self._lock = threading.Lock()

        # key → datetime of last accepted entry signal
        self._last_entry_time:   dict[str, datetime] = {}

        # key → last accepted entry action ("BUY" or "SELL")
        self._last_entry_action: dict[str, str]      = {}

        # counters
        self._accepted            = 0
        self._rejected_confidence = 0
        self._rejected_cooldown   = 0
        self._rejected_dedup      = 0

    # ── public API ───────────────────────────────────────────────────────────

    def validate(
        self,
        signal        : Signal,
        min_confidence: float,
        cooldown_s    : int,
    ) -> Optional[Signal]:
        """
        Run all validation rules.

        Parameters
        ----------
        signal          Signal produced by a strategy
        min_confidence  Confidence floor (strategy.MIN_CONFIDENCE)
        cooldown_s      Min seconds between entries (strategy.COOLDOWN_S)

        Returns
        -------
        Signal  — passes all rules
        None    — rejected
        """
        key = f"{signal.strategy}__{signal.symbol}__{signal.interval}"

        # ── Informational signals — pass through unchanged ────────────────
        if signal.action in _INFO_ACTIONS:
            with self._lock:
                self._accepted += 1
            return signal

        # ── Entry signals — apply all three rules ─────────────────────────

        # Rule 1: confidence threshold
        if signal.confidence < min_confidence:
            with self._lock:
                self._rejected_confidence += 1
            logger.debug(
                "Signal rejected [confidence] %s | %s: %.2f < %.2f",
                key, signal.action, signal.confidence, min_confidence,
            )
            return None

        now = datetime.now(timezone.utc)

        with self._lock:
            last_action = self._last_entry_action.get(key)

            # Rule 2: cooldown
            if cooldown_s > 0:
                last_time = self._last_entry_time.get(key)
                if last_time is not None:
                    elapsed = (now - last_time).total_seconds()
                    if elapsed < cooldown_s:
                        self._rejected_cooldown += 1
                        logger.debug(
                            "Signal rejected [cooldown] %s | %s: "
                            "%.1fs elapsed < %ds required",
                            key, signal.action, elapsed, cooldown_s,
                        )
                        return None

            # Rule 3: deduplication
            # A BUY after a BUY (without intervening SELL) is rejected.
            # EXCEPT: if opposite_signal_closes=True the incoming signal
            # will cause the PM to flip sides, so the new signal is always
            # a valid directional change — never a duplicate in intent.
            # We check purely on action string: BUY≠SELL so alternating
            # always passes. Same action twice is the only case to catch.
            if last_action == signal.action:
                self._rejected_dedup += 1
                logger.debug(
                    "Signal rejected [dedup] %s | repeated %s",
                    key, signal.action,
                )
                return None

            # All rules passed — record and accept
            self._last_entry_time[key]   = now
            self._last_entry_action[key] = signal.action
            self._accepted += 1

        logger.info(
            "✅ Signal validated: %s %s %s | %s conf=%.2f "
            "sl_pct=%s osc=%s",
            signal.strategy, signal.symbol, signal.interval,
            signal.action, signal.confidence,
            signal.sl_pct, signal.opposite_signal_closes,
        )
        return signal

    def reset_pair(self, strategy: str, symbol: str, interval: str) -> None:
        """
        Clear cooldown and dedup state for one (strategy, pair).
        Called by hot-reload watcher when a strategy file changes.
        """
        key = f"{strategy}__{symbol}__{interval}"
        with self._lock:
            self._last_entry_time.pop(key, None)
            self._last_entry_action.pop(key, None)

    def stats(self) -> dict:
        with self._lock:
            return {
                "accepted":            self._accepted,
                "rejected_confidence": self._rejected_confidence,
                "rejected_cooldown":   self._rejected_cooldown,
                "rejected_dedup":      self._rejected_dedup,
            }