"""
gateway/redis_gateway.py
=========================
All outbound communication from PM to EG.

Exposes clean methods:
  send_open_long(pos, qty, stop_price)    → request_id
  send_open_short(pos, qty, stop_price)   → request_id
  send_close_long(pos, qty)               → request_id
  send_close_short(pos, qty)              → request_id
  send_modify_stop(pos, new_stop_price)   → request_id
  send_cancel(pos)                        → request_id

Every method:
  1. Builds a typed OrderRequest dataclass
  2. Publishes to Redis channel: order_requests
  3. Returns request_id so caller can match the confirmation

Confirmation timeout tracking
-------------------------------
A background thread checks for expired pending requests every second.
If a request has not been confirmed within ORDER_CONFIRM_TIMEOUT_S,
the on_timeout callback is fired so app.py can cancel the position.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone, timedelta
from typing import Callable, Dict, Optional

import redis

from core.position import Position, PositionSide
from gateway.message_types import (
    OrderRequest, RequestType,
    OrderConfirmation, ConfirmationStatus,
    PositionEvent, ReconcileResponse,
)

logger = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


class RedisGateway:
    """
    Thin publish layer: PM → EG via Redis.
    Also owns the subscription loop that receives confirmations and events.
    """

    def __init__(self,
                 redis_client        : redis.Redis,
                 confirm_timeout_s   : int,
                 on_confirmation     : Callable[[OrderConfirmation], None],
                 on_position_event   : Callable[[PositionEvent], None],
                 on_reconcile_resp   : Callable[[dict], None]):
        """
        Parameters
        ----------
        on_confirmation     app.py callback for order confirmations
        on_position_event   app.py callback for exchange-initiated events
        on_reconcile_resp   reconciler callback for reconcile responses
        """
        self._redis          = redis_client
        self._timeout_s      = confirm_timeout_s
        self._on_confirm     = on_confirmation
        self._on_event       = on_position_event
        self._on_reconcile   = on_reconcile_resp

        # request_id → (sent_at, on_timeout_callback)
        self._pending: Dict[str, tuple] = {}
        self._lock    = threading.Lock()

        self._running = False
        self._sub_thread: Optional[threading.Thread]     = None
        self._timeout_thread: Optional[threading.Thread] = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def start(self) -> None:
        self._running = True
        self._sub_thread = threading.Thread(
            target=self._subscription_loop,
            daemon=True, name="gateway-sub"
        )
        self._timeout_thread = threading.Thread(
            target=self._timeout_loop,
            daemon=True, name="gateway-timeout"
        )
        self._sub_thread.start()
        self._timeout_thread.start()
        logger.info("🔌 RedisGateway started")

    def stop(self) -> None:
        self._running = False

    # ── Send methods ──────────────────────────────────────────────────────────

    def send_open_long(self, pos: Position, quantity: float,
                       stop_price: float,
                       on_timeout: Callable,
                       leverage: int = 1) -> str:
        return self._publish(OrderRequest(
            type       = RequestType.OPEN_LONG,
            session_id = pos.session_id,
            symbol     = pos.symbol,
            strategy   = pos.strategy,
            quantity   = quantity,
            stop_price = stop_price,
            leverage   = leverage,
        ), on_timeout)

    def send_open_short(self, pos: Position, quantity: float,
                        stop_price: float,
                        on_timeout: Callable,
                        leverage: int = 1) -> str:
        return self._publish(OrderRequest(
            type       = RequestType.OPEN_SHORT,
            session_id = pos.session_id,
            symbol     = pos.symbol,
            strategy   = pos.strategy,
            quantity   = quantity,
            stop_price = stop_price,
            leverage   = leverage,
        ), on_timeout)

    def send_close_long(self, pos: Position, quantity: float,
                        on_timeout: Callable) -> str:
        return self._publish(OrderRequest(
            type       = RequestType.CLOSE_LONG,
            session_id = pos.session_id,
            symbol     = pos.symbol,
            strategy   = pos.strategy,
            quantity   = quantity,
        ), on_timeout)

    def send_close_short(self, pos: Position, quantity: float,
                         on_timeout: Callable) -> str:
        return self._publish(OrderRequest(
            type       = RequestType.CLOSE_SHORT,
            session_id = pos.session_id,
            symbol     = pos.symbol,
            strategy   = pos.strategy,
            quantity   = quantity,
        ), on_timeout)

    def send_modify_stop(self, pos: Position,
                         new_stop_price: float,
                         on_timeout: Optional[Callable] = None) -> str:
        """
        Trail and BE stop moves. on_timeout is optional —
        if None, timeout just logs a warning (non-critical).
        """
        cb = on_timeout or self._noop_timeout(pos.session_id, "MODIFY_STOP")
        return self._publish(OrderRequest(
            type       = RequestType.MODIFY_STOP,
            session_id = pos.session_id,
            symbol     = pos.symbol,
            strategy   = pos.strategy,
            stop_price = new_stop_price,
        ), cb)

    def send_cancel(self, pos: Position,
                    on_timeout: Callable) -> str:
        return self._publish(OrderRequest(
            type       = RequestType.CANCEL,
            session_id = pos.session_id,
            symbol     = pos.symbol,
            strategy   = pos.strategy,
        ), on_timeout)

    # ── Internal ──────────────────────────────────────────────────────────────

    def _publish(self, req: OrderRequest,
                 on_timeout: Callable) -> str:
        payload = req.to_json()
        self._redis.publish("order_requests", payload)
        with self._lock:
            self._pending[req.request_id] = (_now(), on_timeout)
        logger.debug("📤 Sent %s req=%s sess=%s",
                     req.type, req.request_id, req.session_id)
        return req.request_id

    def _acknowledge(self, request_id: str) -> None:
        with self._lock:
            self._pending.pop(request_id, None)

    def _subscription_loop(self) -> None:
        """Listens on order_confirmations, position_events, reconcile_responses."""
        pubsub = self._redis.pubsub()
        pubsub.subscribe(
            "order_confirmations",
            "position_events",
            "reconcile_responses",
        )
        logger.info("📡 Gateway subscribed to inbound EG channels")

        for message in pubsub.listen():
            if not self._running:
                break
            if message["type"] != "message":
                continue

            channel = message["channel"]
            data    = message["data"]

            try:
                import json
                payload = json.loads(data)

                if channel == "order_confirmations":
                    conf = OrderConfirmation.from_dict(payload)
                    self._acknowledge(conf.request_id)
                    self._on_confirm(conf)

                elif channel == "position_events":
                    event = PositionEvent.from_dict(payload)
                    self._on_event(event)

                elif channel == "reconcile_responses":
                    self._on_reconcile(payload)

            except Exception as exc:
                logger.error("Gateway inbound parse error [%s]: %s",
                             channel, exc, exc_info=True)

    def _timeout_loop(self) -> None:
        """Checks pending requests for expiry every second."""
        while self._running:
            time.sleep(1)
            now = _now()
            expired = []
            with self._lock:
                for req_id, (sent_at, callback) in self._pending.items():
                    if (now - sent_at).total_seconds() >= self._timeout_s:
                        expired.append((req_id, callback))
                for req_id, _ in expired:
                    del self._pending[req_id]

            for req_id, callback in expired:
                logger.warning("⏰ Request timeout: %s", req_id)
                try:
                    callback(req_id)
                except Exception as exc:
                    logger.error("Timeout callback error: %s", exc)

    def _noop_timeout(self, session_id: str, op: str) -> Callable:
        def _cb(req_id: str):
            logger.warning(
                "⚠️  Non-critical timeout (%s) for session %s req %s",
                op, session_id, req_id
            )
        return _cb
