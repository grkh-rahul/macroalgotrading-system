"""
core/partial_manager.py
========================
Manages partial position exits.

Called on every closed candle, same as TrailManager.

Logic (per position)
---------------------
  1. If partial_exit=True and partial_done=False:
       Check if current R-multiple >= partial_at_r
       If yes:
         a. Send CLOSE request for partial_close_pct of filled_qty to EG.
         b. Mark position as PARTIAL_CLOSED.
         c. Once close confirmed → move stop to breakeven (entry price).

The stop-to-BE move is sent as MODIFY_STOP after partial close is confirmed.
The gateway callbacks (on_partial_close_confirmed) handle this sequencing.

Why we wait for close confirmation before moving stop
------------------------------------------------------
If we move the stop to BE immediately and the partial close fails on exchange,
we'd have a full position with a BE stop — unintended risk reduction.
By waiting for confirmation, stop is only moved when we're sure the partial
was actually executed.
"""

from __future__ import annotations

import logging
from typing import Callable, Optional

from core.candle_store import CandleStore
from core.position import Position, PositionSide, PositionStatus
from core.position_manager import PositionManager

logger = logging.getLogger(__name__)


class PartialManager:

    def __init__(self,
                 position_manager       : PositionManager,
                 candle_store           : CandleStore,
                 send_partial_close     : Callable[[Position, float], str],
                 send_modify_stop       : Callable[[Position, float], str]):
        """
        Parameters
        ----------
        send_partial_close
            Callable(position, qty_to_close) → request_id
            Publishes CLOSE_LONG or CLOSE_SHORT with the partial quantity.

        send_modify_stop
            Callable(position, new_stop_price) → request_id
            Publishes MODIFY_STOP to move stop to breakeven.
        """
        self._positions         = position_manager
        self._candles           = candle_store
        self._send_partial_close= send_partial_close
        self._send_modify_stop  = send_modify_stop

    def on_candle(self, symbol: str, interval: str) -> None:
        """
        Entry point. Called by app.py after every closed candle.
        """
        close = self._candles.latest_close(symbol, interval)
        if close is None:
            return

        candidates = [
            p for p in self._positions.get_active()
            if p.symbol    == symbol
            and p.interval == interval
            and p.partial_exit
            and not p.partial_done
            and p.status == PositionStatus.ACTIVE
        ]

        for pos in candidates:
            self._evaluate(pos, close)

    def _evaluate(self, pos: Position, close: float) -> None:
        r_mult = pos.r_multiple_at_price(close)

        if r_mult < (pos.partial_at_r or 1.0):
            return  # not at target yet

        partial_qty = round(
            pos.filled_qty * (pos.partial_close_pct or 0.5), 8
        )
        if partial_qty <= 0:
            logger.warning("Partial qty is zero for %s", pos.session_id)
            return

        logger.info(
            "🎯 Partial exit triggered: %s %s/%s R=%.2f "
            "closing %.4f of %.4f",
            pos.strategy, pos.symbol, pos.interval,
            r_mult, partial_qty, pos.filled_qty
        )

        request_id = self._send_partial_close(pos, partial_qty)

        # Mark as partial_closed — stop will move to BE on close confirmation
        pos.mark_partial_closed(close)
        pos.last_request_id = request_id
        self._positions.update(pos)

    def on_partial_close_confirmed(self, position: Position,
                                   close_price: float) -> None:
        """
        Called by the confirmation handler in app.py after EG confirms
        the partial close was executed on exchange.

        At this point we move the stop to breakeven.
        """
        if position.be_stop_set:
            return  # already done

        be_price = position.entry_price
        logger.info(
            "🛡️  Moving stop to BE: %s %s → %.4f",
            position.session_id, position.symbol, be_price
        )

        request_id = self._send_modify_stop(position, be_price)
        position.mark_stop_moved_to_be()
        position.last_request_id = request_id
        self._positions.update(position)
