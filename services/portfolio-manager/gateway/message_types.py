"""
gateway/message_types.py
=========================
Typed message schemas for the PM ↔ EG dual-channel contract.

PM → EG:  order_requests        (open, close, modify_stop, cancel)
EG → PM:  order_confirmations   (accepted, filled, rejected, cancelled, stop_modified)
EG → PM:  position_events       (sl_hit, tp_hit, liquidated, funding_fee)
PM → EG:  reconcile_requests    (startup + periodic state sync)
EG → PM:  reconcile_responses

Every message has a request_id so the PM can match confirmations to requests.
The PM uses session_id as its position identifier.
The EG maps session_id ↔ Binance orderId internally.
"""

from __future__ import annotations
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional
import uuid
import json


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _req_id() -> str:
    return f"req_{uuid.uuid4().hex}"


# ── Request types (PM → EG) ──────────────────────────────────────────────────

class RequestType:
    OPEN_LONG    = "OPEN_LONG"
    OPEN_SHORT   = "OPEN_SHORT"
    CLOSE_LONG   = "CLOSE_LONG"
    CLOSE_SHORT  = "CLOSE_SHORT"
    MODIFY_STOP  = "MODIFY_STOP"
    CANCEL       = "CANCEL"
    RECONCILE    = "RECONCILE"


# ── Confirmation statuses (EG → PM) ──────────────────────────────────────────

class ConfirmationStatus:
    ACCEPTED      = "ACCEPTED"       # order placed on exchange, awaiting fill
    FILLED        = "FILLED"         # fully filled
    PARTIAL_FILLED= "PARTIAL_FILLED" # partially filled
    REJECTED      = "REJECTED"       # exchange rejected the order
    CANCELLED     = "CANCELLED"      # order cancelled successfully
    STOP_MODIFIED = "STOP_MODIFIED"  # stop order updated on exchange
    ERROR         = "ERROR"          # EG internal error


# ── Event types (EG → PM, exchange-initiated) ────────────────────────────────

class EventType:
    SL_HIT       = "SL_HIT"
    TP_HIT       = "TP_HIT"
    LIQUIDATED   = "LIQUIDATED"
    FUNDING_FEE  = "FUNDING_FEE"
    FORCED_CLOSE = "FORCED_CLOSE"


# ── Messages ──────────────────────────────────────────────────────────────────

@dataclass
class OrderRequest:
    """
    PM → EG. Sent to Redis channel: order_requests

    Fields
    ------
    request_id      PM-generated UUID. EG echoes this in the confirmation
                    so PM can match response to request.
    session_id      PM's position identifier (persisted in Redis).
    type            One of RequestType.*
    symbol          "BTCUSDT"
    quantity        Absolute quantity (already sized by PM).
    stop_price      For OPEN_* and MODIFY_STOP.
    strategy        Which strategy owns this position (for EG logging).
    leverage        Exchange leverage to set before opening (EG ensures it).
    """
    type            : str
    session_id      : str
    symbol          : str
    strategy        : str
    quantity        : float             = 0.0
    stop_price      : Optional[float]   = None
    leverage        : int               = 1
    request_id      : str               = field(default_factory=_req_id)
    sent_at         : str               = field(default_factory=_now)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_dict(cls, d: dict) -> "OrderRequest":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


@dataclass
class OrderConfirmation:
    """
    EG → PM. Sent to Redis channel: order_confirmations

    Fields
    ------
    request_id          Echoed from the OrderRequest.
    session_id          PM's position identifier.
    status              One of ConfirmationStatus.*
    filled_quantity     Actual quantity filled on exchange.
    avg_fill_price      Actual average fill price.
    exchange_order_id   Binance order ID (EG keeps this mapping).
    reason              Rejection/cancellation reason if applicable.
    """
    request_id          : str
    session_id          : str
    status              : str
    filled_quantity     : float           = 0.0
    avg_fill_price      : float           = 0.0
    exchange_order_id   : str             = ""
    reason              : Optional[str]   = None
    confirmed_at        : str             = field(default_factory=_now)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_dict(cls, d: dict) -> "OrderConfirmation":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


@dataclass
class PositionEvent:
    """
    EG → PM. Sent to Redis channel: position_events
    Exchange-initiated events (SL hit, liquidation, funding fee).

    Fields
    ------
    session_id      PM's position identifier.
    event_type      One of EventType.*
    close_price     Price at which position was closed (if applicable).
    close_quantity  Quantity closed.
    realised_pnl    P&L reported by exchange (includes fees).
    fee             Fee amount (for FUNDING_FEE events).
    """
    session_id      : str
    event_type      : str
    close_price     : float           = 0.0
    close_quantity  : float           = 0.0
    realised_pnl    : float           = 0.0
    fee             : float           = 0.0
    occurred_at     : str             = field(default_factory=_now)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_dict(cls, d: dict) -> "PositionEvent":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})


@dataclass
class ReconcileRequest:
    """PM → EG. Sent to Redis channel: reconcile_requests"""
    session_ids : list              # list of session_ids to reconcile
    request_id  : str               = field(default_factory=_req_id)
    sent_at     : str               = field(default_factory=_now)

    def to_json(self) -> str:
        return json.dumps(asdict(self))


@dataclass
class ReconcileResponse:
    """
    EG → PM. Sent to Redis channel: reconcile_responses

    positions is a list of dicts:
    {
        session_id, exchange_order_id, status,
        filled_quantity, avg_fill_price,
        current_stop_price, symbol, side
    }
    """
    request_id  : str
    positions   : list              # list of position state dicts
    responded_at: str               = field(default_factory=_now)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_dict(cls, d: dict) -> "ReconcileResponse":
        return cls(**{k: v for k, v in d.items() if k in cls.__dataclass_fields__})
