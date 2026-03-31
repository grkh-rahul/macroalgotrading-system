"""
listeners/user_data_stream.py
==============================
Binance Futures user data WebSocket stream.

Events received
----------------
  ORDER_TRADE_UPDATE     Fill, partial fill, cancel, SL/TP trigger
  ACCOUNT_UPDATE         Balance and position changes

On each relevant event, this class publishes to Redis:
  order_confirmations    For fills, partials, rejects
  position_events        For SL/TP hits, liquidations

The EG maintains a session_id ↔ exchange_order_id mapping (in order_router).
This class uses that mapping to translate Binance events into PM-understood
session-based messages.

Auto-reconnect
--------------
If the WebSocket drops, it reconnects with exponential backoff (up to 60s).
The listen key is refreshed every LISTEN_KEY_REFRESH_S seconds.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Optional

import websocket

import config
from exchange.binance_futures import BinanceFutures
from exchange.order_router import OrderRouter
from gateway.message_types import (
    OrderConfirmation, ConfirmationStatus, PositionEvent, EventType
)

logger = logging.getLogger(__name__)


class UserDataStream:

    def __init__(self,
                 exchange     : BinanceFutures,
                 order_router : OrderRouter,
                 redis_client):
        self._ex          = exchange
        self._router      = order_router
        self._redis       = redis_client
        self._listen_key  : Optional[str] = None
        self._ws          : Optional[websocket.WebSocketApp] = None
        self._running     = False
        self._reconnect_delay = 1  # seconds, doubles on each failure up to 60

    def start(self) -> None:
        self._running = True
        self._connect()
        threading.Thread(
            target=self._keepalive_loop,
            daemon=True, name="uds-keepalive"
        ).start()

    def stop(self) -> None:
        self._running = False
        if self._ws:
            self._ws.close()
        if self._listen_key:
            try:
                self._ex.close_listen_key(self._listen_key)
            except Exception:
                pass

    # ── WebSocket management ──────────────────────────────────────────────────

    def _connect(self) -> None:
        threading.Thread(
            target=self._run_ws, daemon=True, name="uds-ws"
        ).start()

    def _run_ws(self) -> None:
        while self._running:
            try:
                self._listen_key = self._ex.get_listen_key()
                url = f"{config.BINANCE_WS_BASE}/ws/{self._listen_key}"
                logger.info("🔌 Connecting to user data stream")

                self._ws = websocket.WebSocketApp(
                    url,
                    on_message = self._on_message,
                    on_error   = self._on_error,
                    on_close   = self._on_close,
                    on_open    = self._on_open,
                )
                self._reconnect_delay = 1  # reset on successful connect
                self._ws.run_forever(ping_interval=20, ping_timeout=10)

            except Exception as exc:
                logger.error("WebSocket error: %s", exc)

            if self._running:
                logger.info(
                    "🔄 Reconnecting user data stream in %ds",
                    self._reconnect_delay
                )
                time.sleep(self._reconnect_delay)
                self._reconnect_delay = min(self._reconnect_delay * 2, 60)

    def _on_open(self, ws) -> None:
        logger.info("✅ User data stream connected")

    def _on_close(self, ws, close_status_code, close_msg) -> None:
        logger.warning(
            "⚠️  User data stream closed: %s %s",
            close_status_code, close_msg
        )

    def _on_error(self, ws, error) -> None:
        logger.error("User data stream error: %s", error)

    def _keepalive_loop(self) -> None:
        """Refresh listen key periodically to prevent expiry."""
        while self._running:
            time.sleep(config.LISTEN_KEY_REFRESH_S)
            if self._listen_key:
                try:
                    self._ex.refresh_listen_key(self._listen_key)
                    logger.debug("Listen key refreshed")
                except Exception as exc:
                    logger.warning("Listen key refresh failed: %s", exc)

    # ── Message handling ──────────────────────────────────────────────────────

    def _on_message(self, ws, raw: str) -> None:
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        event_type = msg.get("e", "")

        if event_type == "ORDER_TRADE_UPDATE":
            self._handle_order_update(msg.get("o", {}))

        elif event_type == "ACCOUNT_UPDATE":
            # Can be used to detect liquidation or balance changes
            reason = msg.get("a", {}).get("m", "")
            if reason == "LIQUIDATION":
                self._handle_liquidation(msg)

    def _handle_order_update(self, order: dict) -> None:
        order_id    = order.get("i", 0)        # exchange order ID
        status      = order.get("X", "")       # order status
        symbol      = order.get("s", "")
        exec_type   = order.get("x", "")       # execution type
        order_type  = order.get("o", "")       # order type
        filled_qty  = float(order.get("z", 0)) # cumulative filled qty
        avg_price   = float(order.get("ap", 0) or order.get("p", 0))
        stop_price  = float(order.get("sp", 0))
        realised_pnl= float(order.get("rp", 0))

        # Translate exchange order_id → session_id
        session_id = self._router.find_session_by_order_id(order_id)
        if session_id is None:
            # Could be a manual order — log and ignore
            logger.debug("No session found for order_id=%d", order_id)
            return

        logger.info(
            "📊 Order update: sess=%s status=%s type=%s "
            "filled=%.4f avg=%.4f",
            session_id, status, order_type, filled_qty, avg_price
        )

        if status == "FILLED" and order_type == "MARKET":
            # Entry order fully filled
            conf = OrderConfirmation(
                request_id        = session_id,   # EG echoes this; PM matches by session_id too
                session_id        = session_id,
                status            = ConfirmationStatus.FILLED,
                filled_quantity   = filled_qty,
                avg_fill_price    = avg_price,
                exchange_order_id = str(order_id),
            )
            self._publish_confirmation(conf)

        elif status == "PARTIALLY_FILLED" and order_type == "MARKET":
            conf = OrderConfirmation(
                request_id        = session_id,
                session_id        = session_id,
                status            = ConfirmationStatus.PARTIAL_FILLED,
                filled_quantity   = filled_qty,
                avg_fill_price    = avg_price,
                exchange_order_id = str(order_id),
            )
            self._publish_confirmation(conf)

        elif status == "CANCELED":
            conf = OrderConfirmation(
                request_id  = session_id,
                session_id  = session_id,
                status      = ConfirmationStatus.CANCELLED,
            )
            self._publish_confirmation(conf)

        elif status == "EXPIRED":
            conf = OrderConfirmation(
                request_id  = session_id,
                session_id  = session_id,
                status      = ConfirmationStatus.REJECTED,
                reason      = "ORDER_EXPIRED",
            )
            self._publish_confirmation(conf)

        elif status == "FILLED" and order_type == "STOP_MARKET":
            # Stop loss was triggered by exchange
            event = PositionEvent(
                session_id    = session_id,
                event_type    = EventType.SL_HIT,
                close_price   = stop_price or avg_price,
                close_quantity= filled_qty,
                realised_pnl  = realised_pnl,
            )
            self._publish_position_event(event)

        elif status == "FILLED" and order_type in {"TAKE_PROFIT_MARKET",
                                                   "TAKE_PROFIT"}:
            event = PositionEvent(
                session_id    = session_id,
                event_type    = EventType.TP_HIT,
                close_price   = avg_price,
                close_quantity= filled_qty,
                realised_pnl  = realised_pnl,
            )
            self._publish_position_event(event)

    def _handle_liquidation(self, msg: dict) -> None:
        # Extract affected positions from ACCOUNT_UPDATE
        for pos in msg.get("a", {}).get("P", []):
            symbol = pos.get("s", "")
            if symbol:
                logger.critical("🚨 LIQUIDATION: %s", symbol)
                # Publish a LIQUIDATED event — PM handles cleanup
                event = PositionEvent(
                    session_id    = f"liquidation_{symbol}",
                    event_type    = EventType.LIQUIDATED,
                    realised_pnl  = float(pos.get("up", 0)),
                )
                self._publish_position_event(event)

    # ── Redis publish ─────────────────────────────────────────────────────────

    def _publish_confirmation(self, conf: OrderConfirmation) -> None:
        self._redis.publish("order_confirmations", conf.to_json())
        logger.debug("Published confirmation: %s %s", conf.status, conf.session_id)

    def _publish_position_event(self, event: PositionEvent) -> None:
        self._redis.publish("position_events", event.to_json())
        logger.info("Published event: %s %s", event.event_type, event.session_id)
