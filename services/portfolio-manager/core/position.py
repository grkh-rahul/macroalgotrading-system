"""
core/position.py
=================
Position dataclass and state machine.

A Position moves through these states in strict order:

  CAPITAL_BLOCKED
      PM has reserved capital. Request not yet sent to EG.

  ORDER_SENT
      Request published to order_requests channel.
      Confirmation timeout timer running.

  PENDING_FILL
      EG confirmed order is live on exchange (ACCEPTED).
      Awaiting fill event.

  PARTIAL_FILLED
      Exchange filled part of the order.
      Position is live with reduced quantity.

  ACTIVE
      Fully filled. Trail manager and partial manager are running.

  PARTIAL_CLOSED
      Partial exit fired (e.g. 50% closed at 1R).
      Stop moved to breakeven. Remaining position still ACTIVE trail-wise.

  CLOSING
      Close request sent to EG (either from signal or SL/TP hit).

  CLOSED
      Confirmed closed on exchange. Capital released. P&L recorded.

  CANCELLED
      Order cancelled before any fill (timeout or rejection).
      Capital released. No P&L impact.

  ERROR
      Something went wrong that requires manual review.
"""

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional
import json
import uuid


class PositionStatus:
    CAPITAL_BLOCKED = "CAPITAL_BLOCKED"
    ORDER_SENT      = "ORDER_SENT"
    PENDING_FILL    = "PENDING_FILL"
    PARTIAL_FILLED  = "PARTIAL_FILLED"
    ACTIVE          = "ACTIVE"
    PARTIAL_CLOSED  = "PARTIAL_CLOSED"
    CLOSING         = "CLOSING"
    CLOSED          = "CLOSED"
    CANCELLED       = "CANCELLED"
    ERROR           = "ERROR"

    # States where the position still has capital locked
    LIVE_STATES = {
        CAPITAL_BLOCKED, ORDER_SENT, PENDING_FILL,
        PARTIAL_FILLED, ACTIVE, PARTIAL_CLOSED, CLOSING,
    }

    # States where the exchange has an active order/position
    EXCHANGE_ACTIVE = {
        PENDING_FILL, PARTIAL_FILLED, ACTIVE, PARTIAL_CLOSED, CLOSING,
    }


class PositionSide:
    LONG  = "LONG"
    SHORT = "SHORT"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sess_id() -> str:
    return f"pos_{uuid.uuid4().hex}"


@dataclass
class Position:
    """
    All state for one trade, from signal to close.

    Persisted as a JSON blob in Redis hash pm:positions:{session_id}
    so the PM can recover after a crash.
    """

    # ── Identity ──────────────────────────────────────────────────────────────
    session_id      : str   = field(default_factory=_sess_id)
    strategy        : str   = ""
    symbol          : str   = ""
    interval        : str   = ""
    side            : str   = ""    # PositionSide.LONG | SHORT

    # ── Sizing (set at signal time) ───────────────────────────────────────────
    requested_qty   : float = 0.0   # qty PM calculated
    filled_qty      : float = 0.0   # qty actually filled on exchange
    entry_price     : float = 0.0   # avg fill price (set on FILLED confirmation)

    # ── Risk levels (from signal) ─────────────────────────────────────────────
    initial_sl_price    : float           = 0.0
    current_sl_price    : float           = 0.0   # ratchets with trail
    initial_risk_usdt   : float           = 0.0   # (entry - sl) * qty
    sl_pct              : float           = 0.0
    tp_price            : Optional[float] = None

    # ── Trail params (from signal) ────────────────────────────────────────────
    trailing            : bool            = False
    trail_type          : Optional[str]   = None
    trail_atr_mult      : Optional[float] = None
    trail_atr_period    : Optional[int]   = None
    trail_fixed_pct     : Optional[float] = None

    # ── Partial exit params (from signal) ─────────────────────────────────────
    partial_exit        : bool            = False
    partial_at_r        : Optional[float] = None
    partial_close_pct   : Optional[float] = None
    partial_done        : bool            = False   # True after partial fired
    partial_close_price : Optional[float] = None   # price at which partial fired
    be_stop_set         : bool            = False   # True after stop moved to BE

    # ── Capital accounting ────────────────────────────────────────────────────
    capital_blocked_usdt    : float = 0.0   # reserved before order sent
    capital_committed_usdt  : float = 0.0   # allocated after fill

    # ── Exchange linkage ──────────────────────────────────────────────────────
    exchange_order_id   : str = ""
    last_request_id     : str = ""   # last request_id sent to EG (for matching)

    # ── State ─────────────────────────────────────────────────────────────────
    status              : str = PositionStatus.CAPITAL_BLOCKED

    # ── Outcome ───────────────────────────────────────────────────────────────
    realised_pnl        : float = 0.0
    close_price         : float = 0.0
    close_reason        : str   = ""    # SL_HIT | TP_HIT | SIGNAL | LIQUIDATED

    # ── Timestamps ────────────────────────────────────────────────────────────
    created_at      : str = field(default_factory=_now)
    sent_at         : Optional[str] = None
    filled_at       : Optional[str] = None
    closed_at       : Optional[str] = None

    # ─────────────────────────────────────────────────────────────────────────
    # State transitions — all mutations go through these methods so the caller
    # always knows what changed and can persist before/after.
    # ─────────────────────────────────────────────────────────────────────────

    def mark_order_sent(self, request_id: str) -> None:
        self.status         = PositionStatus.ORDER_SENT
        self.last_request_id= request_id
        self.sent_at        = _now()

    def mark_accepted(self, exchange_order_id: str) -> None:
        self.status             = PositionStatus.PENDING_FILL
        self.exchange_order_id  = exchange_order_id

    def mark_filled(self, filled_qty: float, avg_price: float) -> None:
        self.filled_qty     = filled_qty
        self.entry_price    = avg_price
        self.status         = PositionStatus.ACTIVE
        self.filled_at      = _now()
        # Recalculate initial risk using actual fill price
        diff = abs(avg_price - self.initial_sl_price)
        self.initial_risk_usdt = diff * filled_qty
        self.capital_committed_usdt = filled_qty * avg_price

    def mark_partial_filled(self, filled_qty: float, avg_price: float) -> None:
        self.filled_qty     = filled_qty
        self.entry_price    = avg_price
        self.status         = PositionStatus.PARTIAL_FILLED

    def mark_partial_closed(self, close_price: float) -> None:
        self.status                 = PositionStatus.PARTIAL_CLOSED
        self.partial_done           = True
        self.partial_close_price    = close_price

    def mark_stop_moved_to_be(self) -> None:
        self.current_sl_price   = self.entry_price
        self.be_stop_set        = True

    def ratchet_stop(self, new_stop: float) -> bool:
        """
        Move stop only in the profitable direction.
        Returns True if stop was actually moved (caller should send MODIFY_STOP).
        """
        if self.side == PositionSide.LONG:
            if new_stop > self.current_sl_price:
                self.current_sl_price = new_stop
                return True
        else:  # SHORT
            if new_stop < self.current_sl_price:
                self.current_sl_price = new_stop
                return True
        return False

    def mark_closing(self, request_id: str) -> None:
        self.status             = PositionStatus.CLOSING
        self.last_request_id    = request_id

    def mark_closed(self, close_price: float, realised_pnl: float,
                    close_reason: str) -> None:
        self.status         = PositionStatus.CLOSED
        self.close_price    = close_price
        self.realised_pnl   = realised_pnl
        self.close_reason   = close_reason
        self.closed_at      = _now()

    def mark_cancelled(self) -> None:
        self.status     = PositionStatus.CANCELLED
        self.closed_at  = _now()

    def mark_error(self, reason: str) -> None:
        self.status         = PositionStatus.ERROR
        self.close_reason   = reason

    # ── Helpers ───────────────────────────────────────────────────────────────

    @property
    def is_live(self) -> bool:
        return self.status in PositionStatus.LIVE_STATES

    @property
    def is_exchange_active(self) -> bool:
        return self.status in PositionStatus.EXCHANGE_ACTIVE

    @property
    def unrealised_pnl(self) -> float:
        """Approximate unrealised P&L — caller must provide current price."""
        return 0.0  # computed by trail_manager with live price

    def pnl_at_price(self, current_price: float) -> float:
        if self.filled_qty == 0 or self.entry_price == 0:
            return 0.0
        if self.side == PositionSide.LONG:
            return (current_price - self.entry_price) * self.filled_qty
        return (self.entry_price - current_price) * self.filled_qty

    def r_multiple_at_price(self, current_price: float) -> float:
        """How many R (initial risk units) is the current P&L."""
        if self.initial_risk_usdt == 0:
            return 0.0
        return self.pnl_at_price(current_price) / self.initial_risk_usdt

    # ── Serialisation ─────────────────────────────────────────────────────────

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, d: dict) -> "Position":
        known = {k: v for k, v in d.items() if k in cls.__dataclass_fields__}
        return cls(**known)

    @classmethod
    def from_json(cls, s: str) -> "Position":
        return cls.from_dict(json.loads(s))

    def __repr__(self) -> str:
        return (
            f"Position({self.strategy}|{self.symbol} {self.interval}|"
            f"{self.side}|{self.status}|"
            f"qty={self.filled_qty}@{self.entry_price}|"
            f"sl={self.current_sl_price}|pnl={self.realised_pnl:.2f})"
        )
