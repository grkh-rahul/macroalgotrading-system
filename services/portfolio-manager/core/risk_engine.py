"""
core/risk_engine.py
====================
All pre-trade checks in one place.

Before any handler opens a position, it calls risk_engine.can_open().
If any check fails, the trade is blocked and the reason is logged.

Checks (in order)
------------------
1. Emergency stop — global kill switch
2. Portfolio daily drawdown limit
3. Portfolio overall drawdown limit
4. Circuit breaker — strategy+symbol consecutive losses
5. Strategy capital available
6. Max positions per strategy+symbol+interval
7. Min notional (position size too small for exchange)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Optional

from core.capital_manager import CapitalManager
from core.circuit_breaker import CircuitBreaker
from core.metrics_tracker import MetricsTracker
from core.position_manager import PositionManager

logger = logging.getLogger(__name__)


@dataclass
class TradeSpec:
    """
    Pre-filled by handler before calling risk_engine.can_open().
    Contains everything the risk engine needs to evaluate the trade.
    """
    strategy        : str
    symbol          : str
    interval        : str
    side            : str           # LONG | SHORT
    entry_price     : float
    sl_pct          : float         # stop distance as % of entry
    risk_pct        : float         # from STRATEGY_SYMBOL_CONFIG
    leverage        : int           # from SYMBOL_CONFIG
    max_positions   : int           # from STRATEGY_SYMBOL_CONFIG
    min_notional    : float         # from SYMBOL_CONFIG
    qty_precision   : int           # from SYMBOL_CONFIG
    step_size       : float         # from SYMBOL_CONFIG

    # Computed by risk_engine.size_position() — zero until that is called
    quantity        : float = 0.0
    notional_usdt   : float = 0.0
    capital_to_block: float = 0.0   # margin = notional / leverage


@dataclass
class RiskCheckResult:
    allowed : bool
    reason  : Optional[str] = None
    spec    : Optional[TradeSpec] = None   # populated if allowed=True


class RiskEngine:
    """
    Stateless risk checker — all state lives in the managers.
    """

    def __init__(self,
                 capital_manager  : CapitalManager,
                 position_manager : PositionManager,
                 circuit_breaker  : CircuitBreaker,
                 metrics_tracker  : MetricsTracker,
                 max_daily_dd_pct   : float,
                 max_overall_dd_pct : float):
        self._capital    = capital_manager
        self._positions  = position_manager
        self._breaker    = circuit_breaker
        self._metrics    = metrics_tracker
        self._max_daily  = max_daily_dd_pct
        self._max_overall= max_overall_dd_pct

    def can_open(self, spec: TradeSpec) -> RiskCheckResult:
        """
        Run all pre-trade checks and compute position size.
        Returns RiskCheckResult with allowed=True and a populated spec
        if all checks pass.
        """

        # ── 1. Emergency stop ─────────────────────────────────────────────────
        if self._breaker.emergency_stop:
            return RiskCheckResult(False, "EMERGENCY_STOP")

        # ── 2. Portfolio drawdown ─────────────────────────────────────────────
        daily_dd   = self._metrics.daily_drawdown_pct()
        overall_dd = self._metrics.overall_drawdown_pct()

        if daily_dd >= self._max_daily:
            return RiskCheckResult(
                False, f"DAILY_DRAWDOWN_LIMIT: {daily_dd:.2f}% >= {self._max_daily}%"
            )
        if overall_dd >= self._max_overall:
            return RiskCheckResult(
                False, f"OVERALL_DRAWDOWN_LIMIT: {overall_dd:.2f}% >= {self._max_overall}%"
            )

        # ── 3. Circuit breaker (consecutive losses for this strategy+symbol) ──
        if not self._breaker.trading_allowed(spec.strategy, spec.symbol):
            return RiskCheckResult(
                False,
                f"CIRCUIT_BREAKER: consecutive losses on {spec.strategy}/{spec.symbol}"
            )

        # ── 4. Max positions ──────────────────────────────────────────────────
        open_count = self._positions.count_open_for(
            spec.strategy, spec.symbol, spec.interval
        )
        if open_count >= spec.max_positions:
            return RiskCheckResult(
                False,
                f"MAX_POSITIONS: {open_count}/{spec.max_positions} "
                f"for {spec.strategy}/{spec.symbol}/{spec.interval}"
            )

        # ── 5. Size the position ──────────────────────────────────────────────
        sized = self._size_position(spec)
        if sized is None:
            return RiskCheckResult(False, "SIZING_FAILED: could not compute quantity")

        # ── 6. Min notional ───────────────────────────────────────────────────
        if sized.notional_usdt < spec.min_notional:
            return RiskCheckResult(
                False,
                f"MIN_NOTIONAL: ${sized.notional_usdt:.2f} < ${spec.min_notional:.2f}"
            )

        # ── 7. Strategy capital ───────────────────────────────────────────────
        available = self._capital.available_for(spec.strategy)
        if sized.capital_to_block > available:
            return RiskCheckResult(
                False,
                f"INSUFFICIENT_CAPITAL: need ${sized.capital_to_block:.2f} "
                f"have ${available:.2f} for {spec.strategy}"
            )

        logger.info(
            "✅ RiskEngine approved: %s %s/%s %s "
            "qty=%.4f notional=$%.2f margin=$%.2f",
            spec.side, spec.strategy, spec.symbol, spec.interval,
            sized.quantity, sized.notional_usdt, sized.capital_to_block
        )
        return RiskCheckResult(True, spec=sized)

    def _size_position(self, spec: TradeSpec) -> Optional[TradeSpec]:
        """
        Position sizing via risk percentage.

        quantity = (strategy_capital × risk_pct) / (sl_pct × entry_price)

        The sl_pct comes from the signal — it represents the stop distance
        as a percentage of entry price. Risking risk_pct of strategy capital
        gives the exact quantity to place.
        """
        try:
            strategy_capital = (
                self._capital.available_for(spec.strategy)
                + self._capital._buckets[spec.strategy].committed
                + self._capital._buckets[spec.strategy].blocked
            )  # use total_allocated, not just available

            # Use total_allocated directly for consistent sizing
            bucket = self._capital._buckets.get(spec.strategy)
            if not bucket:
                return None
            strategy_capital = bucket.total_allocated

            risk_amount  = strategy_capital * (spec.risk_pct / 100.0)
            sl_distance  = spec.entry_price * (spec.sl_pct / 100.0)

            if sl_distance <= 0:
                logger.error("sl_distance is zero/negative for %s", spec.symbol)
                return None

            raw_qty = risk_amount / sl_distance

            # Snap to step_size
            import math
            steps   = math.floor(raw_qty / spec.step_size)
            quantity= round(steps * spec.step_size, spec.qty_precision)

            if quantity <= 0:
                return None

            notional        = quantity * spec.entry_price
            capital_to_block= notional / spec.leverage

            spec.quantity         = quantity
            spec.notional_usdt    = notional
            spec.capital_to_block = capital_to_block
            return spec

        except Exception as exc:
            logger.error("Position sizing failed: %s", exc)
            return None
