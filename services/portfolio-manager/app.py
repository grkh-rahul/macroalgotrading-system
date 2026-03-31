"""
app.py — Portfolio Manager entry point
========================================
Wires all components together and runs the main event loop.

Responsibilities
-----------------
  1. Subscribe to Redis channels:
       trading_signals:*     — incoming strategy signals
       candle_data:*         — closed candles (for trail + partial managers)
       order_confirmations   — EG confirms/rejects orders
       position_events       — exchange-initiated closes (SL, TP, liquidation)
       reconcile_responses   — EG state sync responses

  2. Route each message to the correct handler / component.

  3. Run background threads:
       Reconciler            — periodic state sync with EG
       Heartbeat             — writes pm:heartbeat TTL key
       Health publisher      — writes pm:health to Redis every 30s

Crash safety
-------------
  On startup, before subscribing to any live channels:
    1. Restore CapitalManager from Redis
    2. Restore CircuitBreaker from Redis
    3. Load all positions from Redis
    4. Run one immediate reconciliation cycle
  Then begin normal operation.
"""

from __future__ import annotations

import json
import logging
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Optional

import redis

import config
from core.alerting import Alerter
from core.candle_store import CandleStore
from core.capital_manager import CapitalManager
from core.circuit_breaker import CircuitBreaker
from core.metrics_tracker import MetricsTracker
from core.partial_manager import PartialManager
from core.position import Position, PositionSide, PositionStatus
from core.position_manager import PositionManager
from core.reconciler import Reconciler
from core.risk_engine import RiskEngine
from gateway.message_types import (
    ConfirmationStatus, OrderConfirmation, PositionEvent, EventType
)
from gateway.redis_gateway import RedisGateway
from handlers.base_handler import HandlerContext
from handlers.ema_crossover_v1 import EmaCrossoverV1Handler
from core.trail_manager import TrailManager

from logging_setup import configure_logging
configure_logging()
logger = logging.getLogger("pm.app")


class PortfolioManager:

    def __init__(self):
        logger.info("=" * 60)
        logger.info("🚀 PORTFOLIO MANAGER — starting up")
        logger.info("=" * 60)

        # ── Redis ─────────────────────────────────────────────────────────────
        self._redis = redis.Redis(
            host=config.REDIS_HOST, port=config.REDIS_PORT,
            db=0, decode_responses=True, retry_on_timeout=True,
            socket_keepalive=True,
        )
        self._redis.ping()   # fail fast if Redis unreachable
        logger.info("✅ Redis connected: %s:%d", config.REDIS_HOST, config.REDIS_PORT)

        self._alerter = Alerter(self._redis, service="portfolio-manager")

        # ── Core components ───────────────────────────────────────────────────
        self._positions = PositionManager(self._redis)

        self._capital = CapitalManager(
            redis_client         = self._redis,
            initial_capital      = config.INITIAL_CAPITAL,
            strategy_allocations = config.STRATEGY_CAPITAL_ALLOCATION,
        )

        self._circuit = CircuitBreaker(
            redis_client           = self._redis,
            max_consecutive_losses = config.MAX_CONSECUTIVE_LOSSES,
            cooldown_minutes       = config.COOLDOWN_PERIOD_MINUTES,
            max_daily_dd_pct       = config.MAX_DAILY_DRAWDOWN_PCT,
            max_overall_dd_pct     = config.MAX_OVERALL_DRAWDOWN_PCT,
        )

        self._metrics = MetricsTracker(
            initial_capital = config.INITIAL_CAPITAL,
            redis_client    = self._redis,
        )
        self._candles = CandleStore()

        self._risk = RiskEngine(
            capital_manager   = self._capital,
            position_manager  = self._positions,
            circuit_breaker   = self._circuit,
            metrics_tracker   = self._metrics,
            max_daily_dd_pct  = config.MAX_DAILY_DRAWDOWN_PCT,
            max_overall_dd_pct= config.MAX_OVERALL_DRAWDOWN_PCT,
        )

        # ── Gateway ───────────────────────────────────────────────────────────
        self._gateway = RedisGateway(
            redis_client      = self._redis,
            confirm_timeout_s = config.ORDER_CONFIRM_TIMEOUT_S,
            on_confirmation   = self._on_confirmation,
            on_position_event = self._on_position_event,
            on_reconcile_resp = self._on_reconcile_response,
        )

        # ── Trail and partial managers ────────────────────────────────────────
        self._trail = TrailManager(
            position_manager = self._positions,
            candle_store     = self._candles,
            send_modify_stop = lambda pos, price: self._gateway.send_modify_stop(
                pos, price
            ),
        )

        self._partial = PartialManager(
            position_manager    = self._positions,
            candle_store        = self._candles,
            send_partial_close  = self._send_partial_close,
            send_modify_stop    = lambda pos, price: self._gateway.send_modify_stop(
                pos, price
            ),
        )

        # ── Reconciler ────────────────────────────────────────────────────────
        self._reconciler = Reconciler(
            redis_client      = self._redis,
            position_manager  = self._positions,
            capital_manager   = self._capital,
            metrics_tracker   = self._metrics,
            on_position_closed= self._handle_position_closed,
            interval_s        = config.RECONCILE_INTERVAL_S,
        )

        # ── Strategy handlers ─────────────────────────────────────────────────
        self._handlers: Dict[str, object] = {
            EmaCrossoverV1Handler.STRATEGY: EmaCrossoverV1Handler(),
        }

        # ── Handler context ───────────────────────────────────────────────────
        self._ctx = HandlerContext(
            positions = self._positions,
            capital   = self._capital,
            risk      = self._risk,
            gateway   = self._gateway,
            candles   = self._candles,
            metrics   = self._metrics,
            circuit   = self._circuit,
        )

        self._running = False
        # Thread pool for concurrent signal and candle processing.
        # max_workers covers simultaneous signals across all pairs.
        self._executor = ThreadPoolExecutor(
            max_workers=10, thread_name_prefix="pm-worker"
        )

    # ── Startup ───────────────────────────────────────────────────────────────

    def _recover(self) -> None:
        """Restore state from Redis after a crash or restart."""
        logger.info("♻️  Starting crash recovery...")

        self._capital.load_from_redis()
        self._circuit.load_from_redis()
        self._metrics.load_from_redis()   # must run before circuit breaker checks

        live = self._positions.load_from_redis()
        logger.info("♻️  Loaded %d live positions — running reconciliation", len(live))

        self._reconciler.run_once()

        # Restore handler state (pending flips)
        for handler in self._handlers.values():
            if hasattr(handler, "restore_pending_flips"):
                handler.restore_pending_flips(self._redis)

        logger.info("✅ Recovery complete")

    # ── Main loop ─────────────────────────────────────────────────────────────

    def run(self) -> None:
        self._recover()
        self._gateway.start()
        self._reconciler.start()

        self._running = True

        # Background threads
        threading.Thread(target=self._heartbeat_loop, daemon=True,
                         name="heartbeat").start()
        threading.Thread(target=self._health_publish_loop, daemon=True,
                         name="health-pub").start()
        threading.Thread(target=self._partial_fill_watchdog, daemon=True,
                         name="partial-fill-watchdog").start()

        # Register OS signal handlers for graceful shutdown
        signal.signal(signal.SIGTERM, lambda s, f: self.stop())
        signal.signal(signal.SIGINT,  lambda s, f: self.stop())

        # Main subscription loop
        pubsub = self._redis.pubsub()
        pubsub.psubscribe(
            "trading_signals:*",
            "candle_data:*",
        )
        logger.info("📡 Subscribed — waiting for signals and candles")

        try:
            for message in pubsub.listen():
                if not self._running:
                    break
                if message["type"] not in {"message", "pmessage"}:
                    continue
                self._dispatch(message)
        except Exception as exc:
            logger.critical("Fatal error in main loop: %s", exc, exc_info=True)
        finally:
            self.stop()

    def stop(self) -> None:
        if not self._running:
            return
        logger.info("🛑 Shutting down Portfolio Manager...")
        self._running = False
        self._executor.shutdown(wait=False)
        self._gateway.stop()
        self._reconciler.stop()
        logger.info("✅ Portfolio Manager stopped")
        sys.exit(0)

    # ── Message dispatch ──────────────────────────────────────────────────────

    def _dispatch(self, message: dict) -> None:
        channel = message.get("channel", "")
        data    = message.get("data", "")

        try:
            payload = json.loads(data)
        except (json.JSONDecodeError, TypeError):
            logger.warning("Non-JSON message on %s — skipping", channel)
            return

        try:
            if channel.startswith("trading_signals:"):
                self._executor.submit(self._on_trading_signal, payload)

            elif channel.startswith("candle_data:"):
                parts    = channel.split(":")
                symbol   = parts[1] if len(parts) > 1 else ""
                interval = parts[2] if len(parts) > 2 else ""
                self._executor.submit(self._on_candle, symbol, interval, payload)

        except Exception as exc:
            logger.error("Dispatch error on %s: %s", channel, exc, exc_info=True)

    # ── Trading signal ────────────────────────────────────────────────────────

    def _on_trading_signal(self, signal_data: dict) -> None:
        strategy  = signal_data.get("strategy", "")
        signal_id = signal_data.get("signal_id", "")

        # ── Deduplication ─────────────────────────────────────────────────────
        # Reject signals we've already acted on (Redis retry / network replay).
        # TTL = 24h — more than enough for any candle interval.
        if signal_id:
            dedup_key = f"pm:seen_signals:{signal_id}"
            was_new   = self._redis.set(dedup_key, "1", nx=True, ex=86400)
            if not was_new:
                logger.debug(
                    "🔁 Duplicate signal ignored: %s signal_id=%s",
                    strategy, signal_id
                )
                return

        # ── Stale signal rejection ────────────────────────────────────────────
        # Reject signals older than one full candle interval.
        # Prevents acting on buffered signals after a PM restart.
        produced_at = signal_data.get("produced_at", "")
        if produced_at:
            try:
                from datetime import datetime, timezone, timedelta
                produced = datetime.fromisoformat(
                    produced_at.replace("Z", "+00:00")
                )
                age_s = (datetime.now(timezone.utc) - produced).total_seconds()
                interval = signal_data.get("interval", "4h")
                max_age  = self._interval_to_seconds(interval)
                if age_s > max_age:
                    logger.warning(
                        "🕐 Stale signal rejected: %s/%s age=%.0fs max=%.0fs",
                        strategy, signal_data.get("symbol"), age_s, max_age
                    )
                    return
            except Exception as exc:
                logger.debug("Could not parse produced_at: %s", exc)

        # ── Portfolio-level circuit check ─────────────────────────────────────
        if not self._circuit.portfolio_trading_allowed():
            logger.warning(
                "🚫 Portfolio circuit breaker active — ignoring signal: %s",
                strategy
            )
            return

        handler = self._handlers.get(strategy)
        if handler is None:
            logger.debug("No handler for strategy: %s", strategy)
            return

        logger.info(
            "📩 Signal: %s %s/%s action=%s",
            strategy,
            signal_data.get("symbol"),
            signal_data.get("interval"),
            signal_data.get("action"),
        )

        handler.on_signal(signal_data, self._ctx)

    @staticmethod
    def _interval_to_seconds(interval: str) -> float:
        """Convert a candle interval string to seconds."""
        units = {"m": 60, "h": 3600, "d": 86400, "w": 604800}
        try:
            return float(interval[:-1]) * units.get(interval[-1], 3600)
        except Exception:
            return 3600.0  # default to 1h if unparseable

    # ── Candle update ─────────────────────────────────────────────────────────

    def _on_candle(self, symbol: str, interval: str, candle: dict) -> None:
        self._candles.on_candle(symbol, interval, candle)
        self._trail.on_candle(symbol, interval)
        self._partial.on_candle(symbol, interval)

        # Update circuit breaker drawdown checks
        daily_dd   = self._metrics.daily_drawdown_pct()
        overall_dd = self._metrics.overall_drawdown_pct()
        was_allowed = self._circuit.portfolio_trading_allowed()
        self._circuit.check_drawdowns(daily_dd, overall_dd)
        if was_allowed and not self._circuit.portfolio_trading_allowed():
            self._alerter.warning(
                "CIRCUIT_BREAKER_TRIPPED",
                f"Portfolio circuit breaker activated — "
                f"daily_dd={daily_dd:.2f}% overall_dd={overall_dd:.2f}%",
                daily_dd=daily_dd,
                overall_dd=overall_dd,
            )

    # ── Order confirmations ───────────────────────────────────────────────────

    def _on_confirmation(self, conf: OrderConfirmation) -> None:
        pos = self._positions.get_by_request_id(conf.request_id)
        if pos is None:
            logger.warning(
                "Confirmation for unknown request_id: %s", conf.request_id
            )
            return

        status = conf.status
        logger.info(
            "📨 Confirmation: %s sess=%s filled_qty=%.4f price=%.4f",
            status, conf.session_id,
            conf.filled_quantity, conf.avg_fill_price
        )

        if status == ConfirmationStatus.ACCEPTED:
            pos.mark_accepted(conf.exchange_order_id)
            self._positions.update(pos)

        elif status == ConfirmationStatus.FILLED:
            pos.mark_filled(conf.filled_quantity, conf.avg_fill_price)
            self._capital.commit(pos.strategy, pos.session_id)
            self._positions.update(pos)
            logger.info("✅ Position ACTIVE: %s", pos)

        elif status == ConfirmationStatus.PARTIAL_FILLED:
            pos.mark_partial_filled(conf.filled_quantity, conf.avg_fill_price)
            self._positions.update(pos)

        elif status == ConfirmationStatus.REJECTED:
            logger.warning(
                "❌ Order rejected: sess=%s reason=%s",
                conf.session_id, conf.reason
            )
            pos.mark_cancelled()
            self._positions.update(pos)
            self._capital.release(pos.strategy, pos.session_id, 0.0)

        elif status == ConfirmationStatus.CANCELLED:
            pos.mark_cancelled()
            self._positions.update(pos)
            self._capital.release(pos.strategy, pos.session_id, 0.0)

        elif status == ConfirmationStatus.STOP_MODIFIED:
            # Trail manager already updated current_sl_price optimistically —
            # nothing to do here except log
            logger.debug("Stop modified confirmed: sess=%s", conf.session_id)

        # Handle flip: if this was a close confirmation, fire the queued open
        if status in {ConfirmationStatus.FILLED, ConfirmationStatus.CANCELLED}:
            if pos.status == PositionStatus.CLOSED or \
               (pos.status == PositionStatus.ACTIVE and
                    pos.side in {PositionSide.LONG, PositionSide.SHORT}):
                # Check if this close was part of a flip
                handler = self._handlers.get(pos.strategy)
                if handler and hasattr(handler, "on_close_confirmed_for_flip"):
                    handler.on_close_confirmed_for_flip(
                        pos.symbol, pos.interval, self._ctx
                    )

        # Handle partial close confirmation → move stop to BE
        if (status == ConfirmationStatus.FILLED
                and pos.status == PositionStatus.PARTIAL_CLOSED
                and not pos.be_stop_set):
            self._partial.on_partial_close_confirmed(pos, conf.avg_fill_price)

    # ── Position events (exchange-initiated) ──────────────────────────────────

    def _on_position_event(self, event: PositionEvent) -> None:
        pos = self._positions.get(event.session_id)
        if pos is None:
            logger.warning(
                "Event for unknown session: %s type=%s",
                event.session_id, event.event_type
            )
            return

        logger.info(
            "⚡ Position event: %s sess=%s pnl=%.4f",
            event.event_type, event.session_id, event.realised_pnl
        )

        if event.event_type in {
            EventType.SL_HIT, EventType.TP_HIT,
            EventType.LIQUIDATED, EventType.FORCED_CLOSE
        }:
            if event.event_type == EventType.LIQUIDATED:
                self._alerter.critical(
                    "LIQUIDATION",
                    f"Position liquidated: {event.session_id} pnl={event.realised_pnl:.2f}",
                    session_id=event.session_id,
                    realised_pnl=event.realised_pnl,
                )
            self._handle_position_closed(
                pos, event.realised_pnl, event.event_type
            )

        elif event.event_type == EventType.FUNDING_FEE:
            # Deduct fee from capital — no position state change
            self._metrics.record_trade(pos.strategy, pos.symbol, -event.fee)
            logger.info(
                "💸 Funding fee: sess=%s fee=%.4f",
                event.session_id, event.fee
            )

    # ── Common close handler ──────────────────────────────────────────────────

    def _handle_position_closed(self, pos: Position,
                                 realised_pnl: float,
                                 reason: str) -> None:
        """
        Single place where all position closes are processed,
        regardless of how the close was triggered.
        """
        pos.mark_closed(pos.close_price or 0.0, realised_pnl, reason)
        self._positions.update(pos)

        # Capital release
        self._capital.release(pos.strategy, pos.session_id, realised_pnl)

        # Metrics
        self._metrics.record_trade(pos.strategy, pos.symbol, realised_pnl)

        # Circuit breaker
        self._circuit.record_outcome(pos.strategy, pos.symbol, realised_pnl)

        logger.info(
            "🏁 Position closed: %s %s/%s %s pnl=%.4f reason=%s",
            pos.strategy, pos.symbol, pos.interval,
            pos.side, realised_pnl, reason
        )

    # ── Partial close helper ──────────────────────────────────────────────────

    def _send_partial_close(self, pos: Position, qty: float) -> str:
        def _on_timeout(req_id: str, _pos=pos):
            logger.error(
                "⏰ Partial close timeout: sess=%s req=%s",
                _pos.session_id, req_id
            )
            # Revert partial_done so it can retry next candle
            _pos.partial_done = False
            self._positions.update(_pos)

        if pos.side == PositionSide.LONG:
            return self._gateway.send_close_long(pos, qty, _on_timeout)
        return self._gateway.send_close_short(pos, qty, _on_timeout)

    # ── Reconciler response ───────────────────────────────────────────────────

    def _on_reconcile_response(self, payload: dict) -> None:
        self._reconciler.on_reconcile_response(payload)

    # ── Background threads ────────────────────────────────────────────────────

    def _partial_fill_watchdog(self) -> None:
        """
        Background thread. Checks every 30s for positions stuck in
        PARTIAL_FILLED or ORDER_SENT beyond their timeout threshold.

        PARTIAL_FILLED: if unfilled remainder hasn't completed within
        PARTIAL_FILL_TIMEOUT_S, cancel the rest and work with what filled.

        ORDER_SENT: covered by gateway's built-in timeout callbacks,
        but we double-check here as a safety net.
        """
        import time as _time
        from datetime import datetime, timezone, timedelta
        from core.position import PositionStatus

        partial_timeout = getattr(config, "PARTIAL_FILL_TIMEOUT_S", 60)

        while self._running:
            _time.sleep(30)
            try:
                now = datetime.now(timezone.utc)
                for pos in self._positions.get_all_live():
                    if pos.status != PositionStatus.PARTIAL_FILLED:
                        continue
                    if not pos.sent_at:
                        continue
                    sent = datetime.fromisoformat(
                        pos.sent_at.replace("Z", "+00:00")
                    )
                    age_s = (now - sent).total_seconds()
                    if age_s < partial_timeout:
                        continue

                    # Escalate: cancel the unfilled remainder
                    logger.warning(
                        "⏰ Partial fill timeout: sess=%s age=%.0fs "
                        "filled=%.4f/%.4f — cancelling remainder",
                        pos.session_id, age_s,
                        pos.filled_qty, pos.requested_qty
                    )

                    def _on_cancel_timeout(req_id, _pos=pos):
                        logger.error(
                            "Cancel timeout for partial fill sess=%s req=%s",
                            _pos.session_id, req_id
                        )

                    req_id = self._gateway.send_cancel(pos, _on_cancel_timeout)
                    pos.last_request_id = req_id
                    self._positions.update(pos)

            except Exception as exc:
                logger.error("Partial fill watchdog error: %s", exc)

    def _heartbeat_loop(self) -> None:
        while self._running:
            try:
                self._redis.set(
                    "pm:heartbeat", "1",
                    ex=config.HEARTBEAT_TTL_S
                )
            except Exception as exc:
                logger.warning("Heartbeat write failed: %s", exc)
            time.sleep(config.HEARTBEAT_INTERVAL_S)

    def _health_publish_loop(self) -> None:
        while self._running:
            try:
                health = {
                    "status":    "healthy",
                    "positions": self._positions.summary(),
                    "capital":   self._capital.summary(),
                    "metrics":   self._metrics.summary(),
                    "breakers":  self._circuit.status(),
                }
                blob = json.dumps(health)
                self._redis.set("pm:health", blob, ex=60)
                self._redis.publish("pm:health_stream", blob)
            except Exception as exc:
                logger.warning("Health publish failed: %s", exc)
            time.sleep(30)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from startup_checks import validate, PM_REQUIRED
    validate(PM_REQUIRED, "portfolio-manager")
    pm = PortfolioManager()
    pm.run()