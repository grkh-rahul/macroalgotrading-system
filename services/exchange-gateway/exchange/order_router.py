"""
exchange/order_router.py
=========================
Translates PM OrderRequest messages into Binance Futures API calls.

The router owns:
  - session_id → {entry_order_id, stop_order_id} mapping
  - The logic of "open long = BUY market + SELL stop_market"
  - Stop modification = cancel old stop + place new stop
  - Close = market order in opposite direction + cancel SL

Session map is persisted to Redis so EG survives restarts.
Redis key: eg:order_map  (hash: session_id → JSON)
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Optional

import redis

from exchange.binance_futures import BinanceFutures, BinanceAPIError
from exchange.precision_cache import PrecisionCache

logger = logging.getLogger(__name__)

_REDIS_MAP_KEY = "eg:order_map"


class OrderRouter:

    def __init__(self, exchange: BinanceFutures,
                 redis_client: redis.Redis,
                 precision_cache: PrecisionCache):
        self._ex        = exchange
        self._redis     = redis_client
        self._precision = precision_cache
        self._lock      = threading.Lock()

        # session_id → {"entry_id": int, "stop_id": int, "symbol": str, "side": str}
        self._map: dict = {}
        self._load_map()

    # ── Open ──────────────────────────────────────────────────────────────────

    def open_long(self, session_id: str, symbol: str,
                  quantity: float, stop_price: float,
                  leverage: int) -> dict:
        """
        1. Set leverage
        2. Place BUY MARKET
        3. Place SELL STOP_MARKET at stop_price

        CRITICAL SAFETY: if step 3 fails after step 2 has filled,
        we immediately place a compensating SELL MARKET to close the
        position rather than leave it live with no stop loss.
        The exception is then re-raised so the listener sends REJECTED
        to PM and PM can clean up its internal state.

        Returns {"entry_order_id": ..., "stop_order_id": ..., "avg_price": ...}
        """
        self._ex.set_leverage(symbol, leverage)

        info     = self._precision.get(symbol)
        qty      = self._round_qty(quantity,    info)
        sl_price = self._round_price(stop_price, info)

        entry     = self._ex.place_market_order(symbol, "BUY", qty)
        entry_id  = entry["orderId"]
        # avg_price resolved from WebSocket fill — REST often returns 0
        avg_price = self._resolve_avg_price(
            symbol, entry_id,
            float(entry.get("avgPrice", 0) or entry.get("price", 0))
        )

        try:
            stop    = self._ex.place_stop_market_order(symbol, "SELL", sl_price)
            stop_id = stop["orderId"]
        except Exception as stop_exc:
            logger.critical(
                "🚨 STOP PLACEMENT FAILED after entry fill: "
                "sess=%s sym=%s qty=%.4f — placing emergency close. Error: %s",
                session_id, symbol, qty, stop_exc
            )
            try:
                self._ex.place_market_order(symbol, "SELL", qty)
                logger.info(
                    "✅ Emergency close placed for %s %s", session_id, symbol
                )
            except Exception as close_exc:
                logger.critical(
                    "🚨🚨 EMERGENCY CLOSE ALSO FAILED: sess=%s sym=%s — "
                    "MANUAL INTERVENTION REQUIRED. Error: %s",
                    session_id, symbol, close_exc
                )
                # Alert channel — downstream monitoring must catch this
                self._redis.publish("alerts", json.dumps({
                    "level":      "CRITICAL",
                    "type":       "EMERGENCY_CLOSE_FAILED",
                    "session_id": session_id,
                    "symbol":     symbol,
                    "message":    f"Live long with NO stop loss. Close manually. {close_exc}",
                }))
            raise stop_exc  # propagates → listener sends REJECTED to PM

        self._save_session(session_id, symbol, "LONG", entry_id, stop_id)
        return {"entry_order_id": entry_id, "stop_order_id": stop_id,
                "avg_price": avg_price}

    def open_short(self, session_id: str, symbol: str,
                   quantity: float, stop_price: float,
                   leverage: int) -> dict:
        """
        Same safety guarantee as open_long.
        If stop placement fails after SELL MARKET fills,
        we place an emergency BUY MARKET to close the short.
        """
        self._ex.set_leverage(symbol, leverage)

        info     = self._precision.get(symbol)
        qty      = self._round_qty(quantity,    info)
        sl_price = self._round_price(stop_price, info)

        entry     = self._ex.place_market_order(symbol, "SELL", qty)
        entry_id  = entry["orderId"]
        avg_price = self._resolve_avg_price(
            symbol, entry_id,
            float(entry.get("avgPrice", 0) or entry.get("price", 0))
        )

        try:
            stop    = self._ex.place_stop_market_order(symbol, "BUY", sl_price)
            stop_id = stop["orderId"]
        except Exception as stop_exc:
            logger.critical(
                "🚨 STOP PLACEMENT FAILED after short entry fill: "
                "sess=%s sym=%s qty=%.4f — placing emergency close. Error: %s",
                session_id, symbol, qty, stop_exc
            )
            try:
                self._ex.place_market_order(symbol, "BUY", qty)
                logger.info(
                    "✅ Emergency close placed for %s %s", session_id, symbol
                )
            except Exception as close_exc:
                logger.critical(
                    "🚨🚨 EMERGENCY CLOSE ALSO FAILED: sess=%s sym=%s — "
                    "MANUAL INTERVENTION REQUIRED. Error: %s",
                    session_id, symbol, close_exc
                )
                self._redis.publish("alerts", json.dumps({
                    "level":      "CRITICAL",
                    "type":       "EMERGENCY_CLOSE_FAILED",
                    "session_id": session_id,
                    "symbol":     symbol,
                    "message":    f"Live short with NO stop loss. Close manually. {close_exc}",
                }))
            raise stop_exc

        self._save_session(session_id, symbol, "SHORT", entry_id, stop_id)
        return {"entry_order_id": entry_id, "stop_order_id": stop_id,
                "avg_price": avg_price}

    # ── Close ─────────────────────────────────────────────────────────────────

    def close_long(self, session_id: str, symbol: str,
                   quantity: float) -> dict:
        """Market sell to close long. Cancel stop order."""
        info = self._precision.get(symbol)
        qty  = self._round_qty(quantity, info)

        order = self._ex.place_market_order(symbol, "SELL", qty)
        avg_price = float(order.get("avgPrice", 0) or order.get("price", 0))

        self._cancel_stop(session_id, symbol)
        self._remove_session(session_id)
        return {"avg_price": avg_price, "order_id": order["orderId"]}

    def close_short(self, session_id: str, symbol: str,
                    quantity: float) -> dict:
        info = self._precision.get(symbol)
        qty  = self._round_qty(quantity, info)

        order = self._ex.place_market_order(symbol, "BUY", qty)
        avg_price = float(order.get("avgPrice", 0) or order.get("price", 0))

        self._cancel_stop(session_id, symbol)
        self._remove_session(session_id)
        return {"avg_price": avg_price, "order_id": order["orderId"]}

    # ── Modify stop ───────────────────────────────────────────────────────────

    def modify_stop(self, session_id: str, symbol: str,
                    new_stop_price: float, side: str) -> dict:
        """
        Update a trailing stop safely.

        ORDER OF OPERATIONS (critical — do NOT revert):
          1. Place NEW stop order first
          2. Only cancel OLD stop after new one is confirmed placed

        This eliminates the no-stop window that would exist if we
        cancelled first. The worst case is briefly having two stop
        orders, which Binance allows (they are separate orders).
        The old stop is then cancelled cleanly.

        side = "LONG" or "SHORT" (the position side, not the stop order side).
        """
        info      = self._precision.get(symbol)
        sl_price  = self._round_price(new_stop_price, info)
        stop_side = "SELL" if side == "LONG" else "BUY"

        # Step 1: Place new stop FIRST
        try:
            new_stop = self._ex.place_stop_market_order(
                symbol, stop_side, sl_price
            )
            new_stop_id = new_stop["orderId"]
        except BinanceAPIError as exc:
            logger.error(
                "Failed to place new stop for sess=%s: %s — "
                "existing stop preserved", session_id, exc
            )
            raise

        # Step 2: Cancel old stop only after new one is live
        with self._lock:
            old_stop_id = self._map.get(session_id, {}).get("stop_id")

        if old_stop_id and old_stop_id != new_stop_id:
            try:
                self._ex.cancel_order(symbol, old_stop_id)
            except BinanceAPIError as exc:
                if exc.code == -2011:
                    # Old stop already triggered (SL hit during the window)
                    # New stop is live — cancel it and let position_event handle close
                    logger.warning(
                        "Old stop already triggered during modify for sess=%s "
                        "— cancelling new stop, position already closed",
                        session_id
                    )
                    try:
                        self._ex.cancel_order(symbol, new_stop_id)
                    except Exception:
                        pass
                    raise BinanceAPIError(
                        -2011, "Stop triggered during modify — position closed"
                    )
                else:
                    logger.warning(
                        "Failed to cancel old stop %d for sess=%s: %s "
                        "— new stop is live, old may double-trigger (harmless)",
                        old_stop_id, session_id, exc
                    )

        # Update session map with new stop id
        with self._lock:
            if session_id in self._map:
                self._map[session_id]["stop_id"] = new_stop_id
                self._persist_map()

        logger.info(
            "🔄 Stop modified safely: sess=%s new_stop=%.4f old_id=%s new_id=%d",
            session_id, sl_price, old_stop_id, new_stop_id
        )
        return {"stop_order_id": new_stop_id, "stop_price": sl_price}

    # ── Cancel ────────────────────────────────────────────────────────────────

    def cancel(self, session_id: str, symbol: str) -> dict:
        """Cancel entry order if not yet filled."""
        with self._lock:
            entry = self._map.get(session_id, {}).get("entry_id")
        if entry:
            try:
                self._ex.cancel_order(symbol, entry)
            except BinanceAPIError as exc:
                if exc.code == -2011:
                    pass  # already filled — ignore
                else:
                    raise
        self._cancel_stop(session_id, symbol)
        self._remove_session(session_id)
        return {"cancelled": True}

    # ── Reconcile ─────────────────────────────────────────────────────────────

    def get_position_state(self, session_id: str) -> Optional[dict]:
        """
        Returns the current exchange state for a session_id.
        Used by the reconcile handler.
        """
        with self._lock:
            mapping = self._map.get(session_id)
        if not mapping:
            return None

        symbol   = mapping["symbol"]
        entry_id = mapping.get("entry_id")
        stop_id  = mapping.get("stop_id")

        state = {"session_id": session_id, "symbol": symbol,
                 "side": mapping.get("side", "")}

        # Check entry order
        if entry_id:
            try:
                order = self._ex.get_order(symbol, entry_id)
                state["status"]          = order["status"]
                state["filled_quantity"] = float(order.get("executedQty", 0))
                state["avg_fill_price"]  = float(order.get("avgPrice", 0))
            except BinanceAPIError:
                state["status"] = "UNKNOWN"

        # Check stop order for current stop price
        if stop_id:
            try:
                stop = self._ex.get_order(symbol, stop_id)
                state["current_stop_price"] = float(stop.get("stopPrice", 0))
            except BinanceAPIError:
                pass

        return state

    def _resolve_avg_price(self, symbol: str, order_id: int,
                           initial: float) -> float:
        """
        Binance market orders return avgPrice=0 in the initial REST response
        because the fill hasn't been processed yet. We poll once after a short
        wait to get the real fill price. If it's still 0, we return 0 and let
        the WebSocket ORDER_TRADE_UPDATE event provide the authoritative price.
        """
        if initial and initial > 0:
            return initial
        import time as _time
        _time.sleep(0.3)   # brief wait for exchange to process the fill
        try:
            order = self._ex.get_order(symbol, order_id)
            price = float(order.get("avgPrice", 0) or order.get("price", 0))
            if price > 0:
                logger.debug(
                    "Resolved avgPrice for order %d: %.4f", order_id, price
                )
            return price
        except Exception as exc:
            logger.warning(
                "Could not resolve avgPrice for order %d: %s — "
                "will rely on WebSocket fill event", order_id, exc
            )
            return 0.0

    def get_all_session_states(self, session_ids: list) -> list:
        """
        Batch state lookup for a list of session_ids.
        Used by OrderRequestsListener to respond to reconcile requests.
        Returns only sessions that exist in the map (skips unknowns).
        """
        return [s for sid in session_ids
                if (s := self.get_position_state(sid)) is not None]

    def find_session_by_order_id(self, order_id: int) -> Optional[str]:
        """Reverse lookup: exchange order_id → session_id."""
        with self._lock:
            for session_id, mapping in self._map.items():
                if (mapping.get("entry_id") == order_id
                        or mapping.get("stop_id") == order_id):
                    return session_id
        return None

    def get_session_side(self, session_id: str) -> str:
        """Returns 'LONG' or 'SHORT' for a session, defaults to 'LONG'."""
        with self._lock:
            return self._map.get(session_id, {}).get("side", "LONG")

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _cancel_stop(self, session_id: str, symbol: str) -> None:
        with self._lock:
            stop_id = self._map.get(session_id, {}).get("stop_id")
        if stop_id:
            try:
                self._ex.cancel_order(symbol, stop_id)
            except BinanceAPIError as exc:
                if exc.code == -2011:
                    pass  # already triggered — normal (SL was hit)
                else:
                    logger.warning(
                        "Failed to cancel stop %d for %s: %s",
                        stop_id, session_id, exc
                    )

    def _save_session(self, session_id: str, symbol: str,
                      side: str, entry_id: int, stop_id: int) -> None:
        with self._lock:
            self._map[session_id] = {
                "symbol":   symbol,
                "side":     side,
                "entry_id": entry_id,
                "stop_id":  stop_id,
            }
            self._persist_map()

    def _remove_session(self, session_id: str) -> None:
        with self._lock:
            self._map.pop(session_id, None)
            self._persist_map()

    def _persist_map(self) -> None:
        """Called within _lock — do not acquire lock here."""
        try:
            self._redis.set(_REDIS_MAP_KEY, json.dumps(self._map))
        except Exception as exc:
            logger.error("Order map persist failed: %s", exc)

    def _load_map(self) -> None:
        try:
            blob = self._redis.get(_REDIS_MAP_KEY)
            if blob:
                self._map = json.loads(blob)
                logger.info("♻️  Loaded %d session mappings from Redis",
                            len(self._map))
        except Exception as exc:
            logger.error("Order map load failed: %s", exc)

    @staticmethod
    def _round_qty(qty: float, info: dict) -> float:
        import math
        step = info.get("step_size", 0.001)
        prec = int(round(-math.log10(step))) if step > 0 else 3
        steps = math.floor(qty / step)
        return round(steps * step, prec)

    @staticmethod
    def _round_price(price: float, info: dict) -> float:
        prec = info.get("price_precision", 2)
        return round(price, prec)