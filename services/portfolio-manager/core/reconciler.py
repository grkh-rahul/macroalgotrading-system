"""
core/reconciler.py
===================
Periodic state reconciliation between PM internal state and exchange.

Runs every RECONCILE_INTERVAL_S seconds in a background thread.
Also runs once at startup to recover from any crash that happened mid-trade.

Reconciliation steps
---------------------
  1. Collect all live positions from PositionManager.
  2. Publish ReconcileRequest to EG via Redis.
  3. Wait up to RECONCILE_TIMEOUT_S for ReconcileResponse.
  4. For each position in response:
       PM state == EG state  → no action
       PM thinks PENDING but EG says FILLED  → mark_filled, commit capital
       PM thinks ACTIVE but EG says CLOSED   → mark_closed, release capital
       PM thinks ORDER_SENT but EG unknown   → mark_cancelled (order lost)
       Any other mismatch                    → log as ERROR, alert

PM always defers to EG/exchange as source of truth.
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from typing import Callable, Dict, Optional

import redis

from core.capital_manager import CapitalManager
from core.metrics_tracker import MetricsTracker
from core.position import Position, PositionStatus
from core.position_manager import PositionManager
from gateway.message_types import ReconcileRequest

logger = logging.getLogger(__name__)

_RECONCILE_TIMEOUT_S = 10   # seconds to wait for EG response


class Reconciler:
    """
    Background reconciliation thread.
    """

    def __init__(self,
                 redis_client     : redis.Redis,
                 position_manager : PositionManager,
                 capital_manager  : CapitalManager,
                 metrics_tracker  : MetricsTracker,
                 on_position_closed: Callable[[Position, float, str], None],
                 interval_s       : int = 60):
        """
        Parameters
        ----------
        on_position_closed
            Callback(position, realised_pnl, reason) called when reconciler
            discovers a position was closed on exchange without PM knowing.
        """
        self._redis           = redis_client
        self._positions       = position_manager
        self._capital         = capital_manager
        self._metrics         = metrics_tracker
        self._on_closed       = on_position_closed
        self._interval        = interval_s
        self._running         = False
        self._thread: Optional[threading.Thread] = None

        # Pending reconcile requests: request_id → Event
        self._pending: Dict[str, threading.Event] = {}
        self._responses: Dict[str, dict] = {}
        self._lock = threading.Lock()

    def start(self) -> None:
        self._running = True
        self._thread  = threading.Thread(
            target=self._loop, daemon=True, name="reconciler"
        )
        self._thread.start()
        logger.info("♻️  Reconciler started (interval=%ds)", self._interval)

    def stop(self) -> None:
        self._running = False

    def run_once(self) -> None:
        """Force an immediate reconciliation cycle (used at startup)."""
        self._reconcile()

    def on_reconcile_response(self, response_data: dict) -> None:
        """
        Called by app.py when a reconcile_responses message arrives on Redis.
        """
        request_id = response_data.get("request_id", "")
        with self._lock:
            self._responses[request_id] = response_data
            event = self._pending.get(request_id)
            if event:
                event.set()

    # ── Internal ──────────────────────────────────────────────────────────────

    def _loop(self) -> None:
        while self._running:
            try:
                self._reconcile()
            except Exception as exc:
                logger.error("Reconciler error: %s", exc, exc_info=True)
            time.sleep(self._interval)

    def _reconcile(self) -> None:
        live = self._positions.get_all_live()
        if not live:
            return

        session_ids = [p.session_id for p in live]
        request_id  = f"rec_{uuid.uuid4().hex}"
        event       = threading.Event()

        with self._lock:
            self._pending[request_id] = event

        req = ReconcileRequest(session_ids=session_ids, request_id=request_id)
        self._redis.publish("reconcile_requests", req.to_json())

        got_response = event.wait(timeout=_RECONCILE_TIMEOUT_S)

        with self._lock:
            self._pending.pop(request_id, None)
            response = self._responses.pop(request_id, None)

        if not got_response or response is None:
            logger.warning(
                "⚠️  Reconcile timeout: no response from EG for %d positions",
                len(session_ids)
            )
            return

        self._process_response(response, {p.session_id: p for p in live})

    def _process_response(self, response: dict,
                          local: Dict[str, Position]) -> None:
        eg_positions = {
            p["session_id"]: p for p in response.get("positions", [])
        }

        for session_id, pos in local.items():
            eg = eg_positions.get(session_id)

            if eg is None:
                # EG has no record of this position
                if pos.status == PositionStatus.ORDER_SENT:
                    logger.warning(
                        "♻️  Reconcile: ORDER_SENT but EG unknown — "
                        "cancelling %s", session_id
                    )
                    pos.mark_cancelled()
                    self._positions.update(pos)
                    self._capital.release(pos.strategy, session_id, 0.0)
                continue

            eg_status       = eg.get("status", "")
            eg_filled_qty   = float(eg.get("filled_quantity", 0))
            eg_avg_price    = float(eg.get("avg_fill_price",  0))
            eg_stop         = eg.get("current_stop_price")
            eg_pnl          = float(eg.get("realised_pnl",   0))

            # PM pending → EG says filled
            if (pos.status in {PositionStatus.PENDING_FILL,
                                PositionStatus.PARTIAL_FILLED}
                    and eg_status == "FILLED"):
                logger.info("♻️  Reconcile: marking FILLED for %s", session_id)
                pos.mark_filled(eg_filled_qty, eg_avg_price)
                self._positions.update(pos)
                self._capital.commit(pos.strategy, session_id)

            # PM active → EG says closed
            elif (pos.status in {PositionStatus.ACTIVE,
                                  PositionStatus.PARTIAL_CLOSED,
                                  PositionStatus.CLOSING}
                  and eg_status in {"CLOSED", "CANCELLED"}):
                logger.warning(
                    "♻️  Reconcile: position %s closed on exchange "
                    "(PM was unaware) pnl=%.4f", session_id, eg_pnl
                )
                pos.mark_closed(0.0, eg_pnl, "RECONCILE_DISCOVERED")
                self._positions.update(pos)
                self._on_closed(pos, eg_pnl, "RECONCILE_DISCOVERED")

            # Stop price drift
            elif (pos.status in {PositionStatus.ACTIVE,
                                  PositionStatus.PARTIAL_CLOSED}
                  and eg_stop is not None):
                eg_stop_f = float(eg_stop)
                if abs(eg_stop_f - pos.current_sl_price) > 0.0001:
                    logger.warning(
                        "♻️  Stop price drift for %s: "
                        "PM=%.4f EG=%.4f — deferring to EG",
                        session_id, pos.current_sl_price, eg_stop_f
                    )
                    pos.current_sl_price = eg_stop_f
                    self._positions.update(pos)
