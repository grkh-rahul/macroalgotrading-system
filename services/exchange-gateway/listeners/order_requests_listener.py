"""
listeners/order_requests_listener.py
======================================
Subscribes to order_requests channel and routes each request
to the appropriate OrderRouter method.

After every operation it publishes an OrderConfirmation back to the PM.
On unrecoverable errors it publishes a REJECTED confirmation.

Reconcile requests are also handled here:
  - Reads session_ids from the request
  - Calls order_router.get_all_session_states()
  - Publishes ReconcileResponse
"""

from __future__ import annotations

import json
import logging
import threading

import redis

from exchange.order_router import OrderRouter
from exchange.binance_futures import BinanceAPIError

# Import message types from shared module (copied into EG)
from gateway.message_types import (
    OrderRequest, RequestType,
    OrderConfirmation, ConfirmationStatus,
    ReconcileResponse,
)

logger = logging.getLogger(__name__)


class OrderRequestsListener:

    def __init__(self, redis_client: redis.Redis, order_router: OrderRouter):
        self._redis  = redis_client
        self._router = order_router

    def run(self) -> None:
        """Blocking. Run in its own thread."""
        pubsub = self._redis.pubsub()
        pubsub.subscribe("order_requests", "reconcile_requests")
        logger.info("📡 OrderRequestsListener ready")

        for message in pubsub.listen():
            if message["type"] != "message":
                continue

            channel = message["channel"]
            raw     = message["data"]

            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                logger.warning("Non-JSON on %s", channel)
                continue

            try:
                if channel == "order_requests":
                    self._handle_order_request(payload)
                elif channel == "reconcile_requests":
                    self._handle_reconcile(payload)
            except Exception as exc:
                logger.error(
                    "Unhandled error for request %s: %s",
                    payload.get("request_id", "?"), exc,
                    exc_info=True
                )

    # ── Order requests ────────────────────────────────────────────────────────

    def _handle_order_request(self, payload: dict) -> None:
        req = OrderRequest.from_dict(payload)
        logger.info(
            "📥 OrderRequest: type=%s sess=%s sym=%s qty=%.4f",
            req.type, req.session_id, req.symbol, req.quantity
        )

        try:
            if req.type == RequestType.OPEN_LONG:
                result = self._router.open_long(
                    req.session_id, req.symbol,
                    req.quantity, req.stop_price, req.leverage
                )
                self._publish_confirmation(OrderConfirmation(
                    request_id        = req.request_id,
                    session_id        = req.session_id,
                    status            = ConfirmationStatus.ACCEPTED,
                    exchange_order_id = str(result["entry_order_id"]),
                ))
                # FILLED confirmation comes from UserDataStream

            elif req.type == RequestType.OPEN_SHORT:
                result = self._router.open_short(
                    req.session_id, req.symbol,
                    req.quantity, req.stop_price, req.leverage
                )
                self._publish_confirmation(OrderConfirmation(
                    request_id        = req.request_id,
                    session_id        = req.session_id,
                    status            = ConfirmationStatus.ACCEPTED,
                    exchange_order_id = str(result["entry_order_id"]),
                ))

            elif req.type == RequestType.CLOSE_LONG:
                result = self._router.close_long(
                    req.session_id, req.symbol, req.quantity
                )
                self._publish_confirmation(OrderConfirmation(
                    request_id      = req.request_id,
                    session_id      = req.session_id,
                    status          = ConfirmationStatus.FILLED,
                    filled_quantity = req.quantity,
                    avg_fill_price  = result["avg_price"],
                ))

            elif req.type == RequestType.CLOSE_SHORT:
                result = self._router.close_short(
                    req.session_id, req.symbol, req.quantity
                )
                self._publish_confirmation(OrderConfirmation(
                    request_id      = req.request_id,
                    session_id      = req.session_id,
                    status          = ConfirmationStatus.FILLED,
                    filled_quantity = req.quantity,
                    avg_fill_price  = result["avg_price"],
                ))

            elif req.type == RequestType.MODIFY_STOP:
                # Determine position side from router's session map
                side = self._router.get_session_side(req.session_id)
                result = self._router.modify_stop(
                    req.session_id, req.symbol,
                    req.stop_price, side
                )
                self._publish_confirmation(OrderConfirmation(
                    request_id = req.request_id,
                    session_id = req.session_id,
                    status     = ConfirmationStatus.STOP_MODIFIED,
                ))

            elif req.type == RequestType.CANCEL:
                self._router.cancel(req.session_id, req.symbol)
                self._publish_confirmation(OrderConfirmation(
                    request_id = req.request_id,
                    session_id = req.session_id,
                    status     = ConfirmationStatus.CANCELLED,
                ))

            else:
                logger.warning("Unknown request type: %s", req.type)

        except BinanceAPIError as exc:
            logger.error(
                "BinanceAPIError for req %s: code=%d msg=%s",
                req.request_id, exc.code, exc.message
            )
            self._publish_confirmation(OrderConfirmation(
                request_id = req.request_id,
                session_id = req.session_id,
                status     = ConfirmationStatus.REJECTED,
                reason     = f"BINANCE_{exc.code}: {exc.message}",
            ))

        except Exception as exc:
            logger.error(
                "Unexpected error for req %s: %s",
                req.request_id, exc, exc_info=True
            )
            self._publish_confirmation(OrderConfirmation(
                request_id = req.request_id,
                session_id = req.session_id,
                status     = ConfirmationStatus.ERROR,
                reason     = str(exc),
            ))

    # ── Reconcile ─────────────────────────────────────────────────────────────

    def _handle_reconcile(self, payload: dict) -> None:
        request_id  = payload.get("request_id", "")
        session_ids = payload.get("session_ids", [])

        logger.info(
            "🔍 Reconcile request %s — %d sessions",
            request_id, len(session_ids)
        )

        positions = self._router.get_all_session_states(session_ids)
        resp      = ReconcileResponse(
            request_id = request_id,
            positions  = positions,
        )
        self._redis.publish("reconcile_responses", resp.to_json())

    # ── Publish ───────────────────────────────────────────────────────────────

    def _publish_confirmation(self, conf: OrderConfirmation) -> None:
        self._redis.publish("order_confirmations", conf.to_json())
        logger.debug(
            "Published: %s sess=%s", conf.status, conf.session_id
        )
