"""
handlers/ema_crossover_v1.py
=============================
Handler for EMA_CROSSOVER_V1 signals.

Per-pair mode is read from STRATEGY_SYMBOL_CONFIG:
  BTCUSDT/4h → mode=BOTH
    BUY  signal: close any open SHORT, then open LONG
    SELL signal: close any open LONG,  then open SHORT

  ETHUSDT/4h → mode=LONG_ONLY
    BUY  signal: close any open LONG (if somehow exists), open LONG
    SELL signal: close any open LONG, do NOT open SHORT

HOLD signals are silently ignored by this handler.

opposite_signal_closes
-----------------------
The signal carries opposite_signal_closes=True (set by strategy-engine).
This handler respects it — it always closes the opposite position first
before opening a new one, regardless of SL/TP state.

The close and open are NOT atomic. There is a window between the close
confirmation and the new open where we are flat. This is intentional —
it avoids being simultaneously long and short during the flip.

Flip persistence
----------------
Pending flips (close confirmed, open queued) are persisted to Redis
under key pm:pending_flips:{STRATEGY} so a PM crash between the close
confirmation and the new open does not silently leave us flat.
On startup, app.py calls restore_pending_flips(redis_client) on each handler.
"""

from __future__ import annotations

import json
import logging
from typing import Optional

import redis

from config import SYMBOL_CONFIG, STRATEGY_SYMBOL_CONFIG
from core.position import PositionSide
from handlers.base_handler import BaseHandler, HandlerContext

logger = logging.getLogger(__name__)

_REDIS_FLIP_KEY = "pm:pending_flips:EMA_CROSSOVER_V1"


class EmaCrossoverV1Handler(BaseHandler):

    STRATEGY = "EMA_CROSSOVER_V1"

    def __init__(self):
        # flip_key → {signal_data, mode, sym_cfg, pair_cfg, open_side}
        self._pending_flips: dict = {}
        self._redis: Optional[redis.Redis] = None

    def restore_pending_flips(self, redis_client: redis.Redis) -> None:
        """
        Called by app.py during startup recovery.
        Restores any flip that was queued before a crash.
        """
        self._redis = redis_client
        try:
            blob = redis_client.get(_REDIS_FLIP_KEY)
            if blob:
                self._pending_flips = json.loads(blob)
                logger.info(
                    "♻️  Restored %d pending flip(s) for %s",
                    len(self._pending_flips), self.STRATEGY
                )
        except Exception as exc:
            logger.error("Failed to restore pending flips: %s", exc)

    def _save_flip(self, flip_key: str, data: dict) -> None:
        self._pending_flips[flip_key] = data
        self._persist_flips()

    def _pop_flip(self, flip_key: str) -> Optional[dict]:
        data = self._pending_flips.pop(flip_key, None)
        if data is not None:
            self._persist_flips()
        return data

    def _persist_flips(self) -> None:
        if not self._redis:
            return
        try:
            self._redis.set(_REDIS_FLIP_KEY, json.dumps(self._pending_flips))
        except Exception as exc:
            logger.error("Failed to persist pending flips: %s", exc)

    def on_signal(self, signal_data: dict, ctx: HandlerContext) -> None:
        symbol   = signal_data.get("symbol", "")
        interval = signal_data.get("interval", "")
        action   = signal_data.get("action", "").upper()

        if action == "HOLD":
            return

        # Validate this (symbol, interval) is configured for this strategy
        pair_cfg = self._get_pair_config(symbol, interval, STRATEGY_SYMBOL_CONFIG)
        if not pair_cfg:
            logger.debug(
                "%s: no config for %s/%s — ignoring",
                self.STRATEGY, symbol, interval
            )
            return

        sym_cfg = SYMBOL_CONFIG.get(symbol)
        if not sym_cfg:
            logger.error(
                "%s: no SYMBOL_CONFIG for %s — cannot trade",
                self.STRATEGY, symbol
            )
            return

        mode = pair_cfg.get("mode", "BOTH")

        if action == "BUY":
            self._handle_buy(signal_data, ctx, mode, sym_cfg, pair_cfg)
        elif action == "SELL":
            self._handle_sell(signal_data, ctx, mode, sym_cfg, pair_cfg)

    # ── BUY ───────────────────────────────────────────────────────────────────

    def _handle_buy(self, signal_data: dict, ctx: HandlerContext,
                    mode: str, sym_cfg: dict, pair_cfg: dict) -> None:
        symbol   = signal_data["symbol"]
        interval = signal_data["interval"]
        osc      = signal_data.get("opposite_signal_closes", True)

        # Close existing SHORT if present (always, regardless of mode)
        if osc:
            had_short = self._close_existing(
                ctx, self.STRATEGY, symbol, interval, PositionSide.SHORT
            )
            if had_short:
                # Queue the LONG open — will fire when close is confirmed
                # via on_position_closed_for_flip() called by app.py
                flip_key = f"{self.STRATEGY}_{symbol}_{interval}_flip"
                self._save_flip(flip_key, {
                    "signal_data": signal_data,
                    "mode":        mode,
                    "sym_cfg":     sym_cfg,
                    "pair_cfg":    pair_cfg,
                    "open_side":   PositionSide.LONG,
                })
                logger.info(
                    "⏳ SHORT close sent for %s/%s — "
                    "LONG open queued after confirmation",
                    symbol, interval
                )
                return

        # No existing short, or osc=False — open LONG directly
        self._open_position(
            ctx, signal_data, PositionSide.LONG, sym_cfg, pair_cfg
        )

    # ── SELL ──────────────────────────────────────────────────────────────────

    def _handle_sell(self, signal_data: dict, ctx: HandlerContext,
                     mode: str, sym_cfg: dict, pair_cfg: dict) -> None:
        symbol   = signal_data["symbol"]
        interval = signal_data["interval"]
        osc      = signal_data.get("opposite_signal_closes", True)

        # Close existing LONG if present
        if osc:
            had_long = self._close_existing(
                ctx, self.STRATEGY, symbol, interval, PositionSide.LONG
            )
            if had_long:
                if mode == "LONG_ONLY":
                    logger.info(
                        "✅ LONG_ONLY mode: closed LONG on SELL signal "
                        "for %s/%s — no short opened",
                        symbol, interval
                    )
                    # Nothing to queue — we are done after close
                    return

                # BOTH or SHORT_ONLY → queue SHORT open
                flip_key = f"{self.STRATEGY}_{symbol}_{interval}_flip"
                self._save_flip(flip_key, {
                    "signal_data": signal_data,
                    "mode":        mode,
                    "sym_cfg":     sym_cfg,
                    "pair_cfg":    pair_cfg,
                    "open_side":   PositionSide.SHORT,
                })
                logger.info(
                    "⏳ LONG close sent for %s/%s — "
                    "SHORT open queued after confirmation",
                    symbol, interval
                )
                return

        if mode == "LONG_ONLY":
            logger.debug(
                "LONG_ONLY mode: SELL signal with no open LONG — ignoring %s/%s",
                symbol, interval
            )
            return

        # No existing long — open SHORT directly
        self._open_position(
            ctx, signal_data, PositionSide.SHORT, sym_cfg, pair_cfg
        )

    # ── Flip completion (called by app.py after close is confirmed) ───────────

    def on_close_confirmed_for_flip(self, symbol: str, interval: str,
                                    ctx: HandlerContext) -> None:
        """
        app.py calls this when it processes a CLOSE confirmation for a
        position that was part of a flip.
        Fires the queued open on the opposite side.
        """
        flip_key = f"{self.STRATEGY}_{symbol}_{interval}_flip"
        pending  = self._pop_flip(flip_key)

        if pending is None:
            return

        open_side  = pending["open_side"]
        signal_data= pending["signal_data"]
        sym_cfg    = pending["sym_cfg"]
        pair_cfg   = pending["pair_cfg"]

        logger.info(
            "🔄 Flip confirmed — opening %s for %s/%s",
            open_side, symbol, interval
        )
        self._open_position(ctx, signal_data, open_side, sym_cfg, pair_cfg)

    def has_pending_flip(self, symbol: str, interval: str) -> bool:
        flip_key = f"{self.STRATEGY}_{symbol}_{interval}_flip"
        return flip_key in self._pending_flips