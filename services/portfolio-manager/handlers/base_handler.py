"""
handlers/base_handler.py
=========================
Abstract base class for all strategy signal handlers.

Each strategy that runs in strategy-engine has exactly one handler here.
The handler knows the trading rules for that strategy:
  - Which symbols/intervals it handles
  - The mode per (symbol, interval): BOTH | LONG_ONLY | SHORT_ONLY
  - How to react to a BUY/SELL/HOLD signal

Handler contract
-----------------
  on_signal(signal_data, context) is the only method handlers must implement.

  signal_data     Raw dict from Redis trading_signals channel.
  context         HandlerContext — gives access to all PM components without
                  importing them directly (clean dependency injection).

Opposite-signal closing
------------------------
When a BUY arrives and opposite_signal_closes=True:
  1. Check if there is an open SHORT for this strategy+symbol+interval.
  2. If yes → close it first (send CLOSE_SHORT to EG).
  3. Then check mode:
       BOTH      → open a LONG after the close is confirmed
       LONG_ONLY → done after close, do not open SHORT
       SHORT_ONLY→ open LONG is invalid in SHORT_ONLY mode, ignored

The close→open sequencing is handled by the base class method
_flip_position(). Handlers call this instead of managing it themselves.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Optional

from core.candle_store import CandleStore
from core.capital_manager import CapitalManager
from core.circuit_breaker import CircuitBreaker
from core.metrics_tracker import MetricsTracker
from core.position import Position, PositionSide, PositionStatus
from core.position_manager import PositionManager
from core.risk_engine import RiskEngine, TradeSpec
from gateway.redis_gateway import RedisGateway

logger = logging.getLogger(__name__)


@dataclass
class HandlerContext:
    """
    Injected into every handler call.
    Handlers access PM components through this — never import them directly.
    """
    positions   : PositionManager
    capital     : CapitalManager
    risk        : RiskEngine
    gateway     : RedisGateway
    candles     : CandleStore
    metrics     : MetricsTracker
    circuit     : CircuitBreaker


class BaseHandler(ABC):
    """
    Subclass this for each strategy. Override STRATEGY and on_signal().
    """

    STRATEGY: str = ""   # Must match strategy-engine NAME exactly

    @abstractmethod
    def on_signal(self, signal_data: dict, ctx: HandlerContext) -> None:
        """
        Called for every signal from this strategy.
        signal_data is the raw Signal.to_dict() payload from Redis.
        """
        ...

    # ── Shared helpers available to all handlers ──────────────────────────────

    def _get_mode(self, symbol: str, interval: str,
                  strategy_symbol_config: dict) -> Optional[str]:
        """
        Look up the trading mode for this (symbol, interval) combo.
        Returns None if the pair is not configured or disabled.
        """
        cfg = strategy_symbol_config.get(
            self.STRATEGY, {}
        ).get((symbol, interval))
        if not cfg:
            return None
        if not cfg.get("enabled", True):
            return None
        return cfg.get("mode", "BOTH")

    def _get_pair_config(self, symbol: str, interval: str,
                         strategy_symbol_config: dict) -> Optional[dict]:
        return strategy_symbol_config.get(
            self.STRATEGY, {}
        ).get((symbol, interval))

    def _close_existing(self, ctx: HandlerContext,
                        strategy: str, symbol: str, interval: str,
                        side_to_close: str) -> bool:
        """
        Close any active position of the given side.
        Returns True if a close request was sent.
        """
        positions = ctx.positions.get_open_for(strategy, symbol, interval)
        to_close  = [
            p for p in positions
            if p.side == side_to_close
            and p.status in {
                PositionStatus.ACTIVE,
                PositionStatus.PARTIAL_CLOSED,
                PositionStatus.PARTIAL_FILLED,
            }
        ]

        if not to_close:
            return False

        for pos in to_close:
            qty = pos.filled_qty if pos.filled_qty > 0 else pos.requested_qty

            def _on_timeout(req_id: str, _pos=pos):
                logger.error(
                    "⏰ Close timeout for %s — forcing reconcile",
                    _pos.session_id
                )
                # Reconciler will discover and fix the state
                _pos.mark_error("CLOSE_TIMEOUT")
                ctx.positions.update(_pos)

            if side_to_close == PositionSide.LONG:
                req_id = ctx.gateway.send_close_long(pos, qty, _on_timeout)
            else:
                req_id = ctx.gateway.send_close_short(pos, qty, _on_timeout)

            pos.mark_closing(req_id)
            ctx.positions.update(pos)
            logger.info(
                "📤 Close %s sent: %s %s/%s qty=%.4f",
                side_to_close, strategy, symbol, interval, qty
            )

        return True

    def _open_position(self, ctx: HandlerContext,
                       signal_data: dict,
                       side: str,
                       symbol_config: dict,
                       pair_config: dict) -> Optional[Position]:
        """
        Shared open logic:
          1. Build TradeSpec with config values
          2. Run risk checks + sizing
          3. Block capital
          4. Create Position object
          5. Send order to EG
        Returns the Position if successfully sent, else None.
        """
        symbol   = signal_data["symbol"]
        interval = signal_data["interval"]
        sl_pct   = signal_data.get("sl_pct", 0)

        if sl_pct <= 0:
            logger.error("Signal has no valid sl_pct: %s", signal_data)
            return None

        # Build spec — merges SYMBOL_CONFIG and STRATEGY_SYMBOL_CONFIG
        spec = TradeSpec(
            strategy       = self.STRATEGY,
            symbol         = symbol,
            interval       = interval,
            side           = side,
            entry_price    = 0.0,   # filled by risk engine with latest price
            sl_pct         = sl_pct,
            risk_pct       = pair_config["risk_pct"],
            leverage       = symbol_config["leverage"],
            max_positions  = pair_config["max_positions"],
            min_notional   = symbol_config["min_notional_usdt"],
            qty_precision  = symbol_config["qty_precision"],
            step_size      = symbol_config["step_size"],
        )

        # Use latest candle close as entry price estimate
        latest_close = ctx.candles.latest_close(symbol, interval)
        if latest_close is None:
            logger.warning("No candle data for %s/%s — cannot open", symbol, interval)
            return None
        spec.entry_price = latest_close

        # Risk checks and sizing
        result = ctx.risk.can_open(spec)
        if not result.allowed:
            logger.info(
                "🚫 Trade blocked: %s %s/%s — %s",
                side, self.STRATEGY, symbol, result.reason
            )
            return None

        sized = result.spec

        # Build position object
        from core.position import Position
        import uuid
        pos = Position(
            strategy      = self.STRATEGY,
            symbol        = symbol,
            interval      = interval,
            side          = side,
            requested_qty = sized.quantity,
            initial_sl_price  = self._calc_sl_price(
                side, latest_close, sl_pct
            ),
            current_sl_price  = self._calc_sl_price(
                side, latest_close, sl_pct
            ),
            sl_pct            = sl_pct,
            tp_price          = signal_data.get("tp_price"),
            trailing          = signal_data.get("trailing", False),
            trail_type        = signal_data.get("trail_type"),
            trail_atr_mult    = signal_data.get("trail_atr_mult"),
            trail_atr_period  = signal_data.get("trail_atr_period"),
            trail_fixed_pct   = signal_data.get("trail_fixed_pct"),
            partial_exit      = signal_data.get("partial_exit", False),
            partial_at_r      = signal_data.get("partial_at_r"),
            partial_close_pct = signal_data.get("partial_close_pct"),
            capital_blocked_usdt = sized.capital_to_block,
        )

        # Block capital — point of no return before sending to EG
        if not ctx.capital.block(
            self.STRATEGY, pos.session_id, sized.capital_to_block
        ):
            logger.error(
                "Capital block failed after risk check passed — race condition? %s",
                pos.session_id
            )
            return None

        # Register position with CAPITAL_BLOCKED status
        ctx.positions.add(pos)

        # Send to EG
        def _on_timeout(req_id: str, _pos=pos):
            logger.error("⏰ Order timeout req=%s sess=%s", req_id, _pos.session_id)
            _pos.mark_cancelled()
            ctx.positions.update(_pos)
            ctx.capital.release(self.STRATEGY, _pos.session_id, 0.0)

        if side == PositionSide.LONG:
            req_id = ctx.gateway.send_open_long(
                pos, sized.quantity, pos.initial_sl_price,
                _on_timeout, leverage=symbol_config["leverage"]
            )
        else:
            req_id = ctx.gateway.send_open_short(
                pos, sized.quantity, pos.initial_sl_price,
                _on_timeout, leverage=symbol_config["leverage"]
            )

        pos.mark_order_sent(req_id)
        ctx.positions.update(pos)

        logger.info(
            "📤 Order sent: %s %s %s/%s qty=%.4f sl=%.4f margin=$%.2f",
            side, self.STRATEGY, symbol, interval,
            sized.quantity, pos.initial_sl_price, sized.capital_to_block
        )
        return pos

    def _calc_sl_price(self, side: str, entry: float,
                       sl_pct: float) -> float:
        if side == PositionSide.LONG:
            return round(entry * (1 - sl_pct / 100), 8)
        return round(entry * (1 + sl_pct / 100), 8)
