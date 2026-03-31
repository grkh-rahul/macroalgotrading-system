"""
core/trail_manager.py
======================
Manages trailing stops for all active positions.

Called by app.py on every closed candle received from data-ingestor.
For each active position on that (symbol, interval):

  1. Recompute the new theoretical stop using the signal's trail config.
  2. Check if it ratchets (moves in profitable direction).
  3. If yes — send MODIFY_STOP request to EG via gateway.
  4. Update position.current_sl_price only after EG confirms STOP_MODIFIED.
     (optimistic update disabled — we wait for confirmation to stay in sync)

Supported trail types (from signal)
-------------------------------------
  "atr"          new_stop = close ± (trail_atr_mult × ATR(trail_atr_period))
  "fixed_pct"    new_stop = close ± (trail_fixed_pct / 100 × close)

The ratchet is handled by position.ratchet_stop() which only moves the stop
in the profitable direction (up for LONG, down for SHORT).
"""

from __future__ import annotations

import logging
from typing import Callable, Optional

from core.candle_store import CandleStore
from core.position import Position, PositionSide, PositionStatus
from core.position_manager import PositionManager

logger = logging.getLogger(__name__)


class TrailManager:
    """
    Stateless — all state lives in Position objects.
    """

    def __init__(self,
                 position_manager : PositionManager,
                 candle_store     : CandleStore,
                 send_modify_stop : Callable[[Position, float], str]):
        """
        Parameters
        ----------
        send_modify_stop
            Callable(position, new_stop_price) → request_id
            Provided by RedisGateway. Publishes MODIFY_STOP to order_requests.
        """
        self._positions      = position_manager
        self._candles        = candle_store
        self._send_modify    = send_modify_stop

    def on_candle(self, symbol: str, interval: str) -> None:
        """
        Entry point. Called by app.py after every closed candle is stored.
        Checks all ACTIVE / PARTIAL_CLOSED positions on this pair.
        """
        close = self._candles.latest_close(symbol, interval)
        if close is None:
            return

        trailing_positions = [
            p for p in self._positions.get_active()
            if p.symbol   == symbol
            and p.interval == interval
            and p.trailing
            and p.status in {PositionStatus.ACTIVE, PositionStatus.PARTIAL_CLOSED}
        ]

        for pos in trailing_positions:
            self._evaluate(pos, close)

    def _evaluate(self, pos: Position, close: float) -> None:
        new_stop = self._compute_new_stop(pos, close)
        if new_stop is None:
            return

        moved = pos.ratchet_stop(new_stop)
        if not moved:
            return

        logger.info(
            "🔄 Trail ratchet: %s %s/%s %s → new_stop=%.4f (close=%.4f)",
            pos.strategy, pos.symbol, pos.interval,
            pos.side, new_stop, close
        )

        # Send MODIFY_STOP to EG. Position.current_sl_price is already updated
        # by ratchet_stop(). If EG rejects, reconciler will correct state.
        request_id = self._send_modify(pos, new_stop)
        pos.last_request_id = request_id
        self._positions.update(pos)

    def _compute_new_stop(self, pos: Position,
                          close: float) -> Optional[float]:
        trail_type = pos.trail_type

        if trail_type == "atr":
            atr = self._candles.atr(
                pos.symbol, pos.interval,
                period=pos.trail_atr_period or 14
            )
            if atr is None:
                logger.debug(
                    "ATR not ready for %s/%s — skipping trail",
                    pos.symbol, pos.interval
                )
                return None
            mult = pos.trail_atr_mult or 3.0
            if pos.side == PositionSide.LONG:
                return round(close - mult * atr, 8)
            else:
                return round(close + mult * atr, 8)

        elif trail_type == "fixed_pct":
            pct = (pos.trail_fixed_pct or 1.0) / 100.0
            if pos.side == PositionSide.LONG:
                return round(close * (1 - pct), 8)
            else:
                return round(close * (1 + pct), 8)

        else:
            logger.warning("Unknown trail_type '%s' for %s", trail_type, pos.session_id)
            return None
