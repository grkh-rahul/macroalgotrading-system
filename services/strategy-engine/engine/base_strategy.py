"""
engine/base_strategy.py
========================
The contract every strategy must implement.

A strategy is a STATELESS market analyst. It answers one question
on every closed candle:

  Is there a trade signal right now?
    BUY  → enter long   (+ optionally close existing short)
    SELL → enter short  (+ optionally close existing long)
    None → no action this candle

The strategy NEVER:
  - Emits explicit CLOSE signals
  - Tracks whether a position is open
  - Computes trailing stop levels
  - Manages partial exits

How closing works
-----------------
The Signal has a field ``opposite_signal_closes``.

  opposite_signal_closes = True  (default)
    When the PM receives a BUY, it first closes any open SHORT
    from the same strategy on the same symbol, then opens the LONG.
    When it receives a SELL, it closes any open LONG first.
    This is the standard "flip" behaviour for trend-following strategies.

  opposite_signal_closes = False
    The PM opens the new position without touching existing ones.
    Use this for strategies that intentionally run simultaneous
    positions (e.g. a hedging strategy).

This means a new entry signal in the opposite direction IS the exit
signal for the previous trade. The strategy does not need to know
whether a position is currently open — it just reads the market
and fires when conditions are met.

Action vocabulary
-----------------
  BUY    enter a long position
  SELL   enter a short position
  HOLD   informational only, no action (use sparingly)

Quick example
-------------
class MyStrategy(BaseStrategy):
    NAME       = "MY_STRATEGY"
    PAIRS      = [("BTCUSDT", "4h")]
    INDICATORS = ["ema_50", "ema_200", "atr_14"]
    LOOKBACK   = 210

    def on_candle(self, symbol, interval, candle, indicators, candle_df):
        ema_50  = indicators.get("ema_50",  0)
        ema_200 = indicators.get("ema_200", 0)
        atr     = indicators.get("atr_14",  0)
        close   = candle["close"]

        prev_50  = candle_df["ema_50"].iloc[-2]
        prev_200 = candle_df["ema_200"].iloc[-2]

        if prev_50 <= prev_200 and ema_50 > ema_200:      # golden cross
            return self.signal(
                action="BUY", confidence=0.85,
                reason="EMA Golden Cross",
                symbol=symbol, interval=interval,
                sl_price=round(close - 2.5 * atr, 2),
                sl_pct=round(2.5 * atr / close * 100, 4),
                opposite_signal_closes=True,
                trailing=True,  trail_type="atr",
                trail_atr_mult=3.5, trail_atr_period=14,
                partial_exit=True, partial_at_r=1.0, partial_close_pct=0.50,
                candle_open_time=str(candle.get("open_time", "")),
            )

        if prev_50 >= prev_200 and ema_50 < ema_200:      # death cross
            return self.signal(
                action="SELL", confidence=0.85,
                reason="EMA Death Cross",
                symbol=symbol, interval=interval,
                sl_price=round(close + 2.5 * atr, 2),
                sl_pct=round(2.5 * atr / close * 100, 4),
                opposite_signal_closes=True,
                trailing=True,  trail_type="atr",
                trail_atr_mult=3.5, trail_atr_period=14,
                partial_exit=True, partial_at_r=1.0, partial_close_pct=0.50,
                candle_open_time=str(candle.get("open_time", "")),
            )

        return None
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional
import uuid


# ── Signal ───────────────────────────────────────────────────────────────────

@dataclass
class Signal:
    """
    A market opinion produced by a strategy for one closed candle.

    The portfolio-manager reads every typed field directly — no key
    guessing, no parsing a generic metadata dict.

    Action vocabulary
    -----------------
    BUY    enter long
    SELL   enter short
    HOLD   informational, no action

    opposite_signal_closes
    ----------------------
    True  (default) — when the PM receives a BUY it first closes any
          open SHORT from the same strategy+symbol, then opens the LONG.
          A SELL closes any open LONG first.
          Standard behaviour for trend-following / flip strategies.

    False — PM opens the new position without touching existing ones.
            Use for strategies that intentionally run simultaneous
            positions in both directions.

    Mandatory for BUY / SELL
    -------------------------
    sl_price and sl_pct must always be provided.
    sl_pct is used by PM to size the position (risk N% of account).

    Trailing stop fields
    --------------------
    Set trailing=True and choose trail_type.
    PM owns the ratchet logic — it recomputes the stop level every
    candle using trail_atr_mult × ATR(trail_atr_period).

    trail_type options:
      "atr"        stop = close ± trail_atr_mult × ATR(trail_atr_period)
      "fixed_pct"  stop = close ± trail_fixed_pct %
      "chandelier" stop = highest_high(period) - trail_atr_mult × ATR

    Partial exit fields
    -------------------
    Set partial_exit=True.
    PM fires the partial when unrealised P&L = partial_at_r × initial_risk.
    After partial, PM moves stop to breakeven automatically.
    """

    # ── Core ────────────────────────────────────────────────────────────────
    strategy  : str
    symbol    : str
    interval  : str
    action    : str    # "BUY" | "SELL" | "HOLD"
    confidence: float  # 0.0 – 1.0
    reason    : str

    # ── Closing behaviour ────────────────────────────────────────────────────
    # When True, PM closes the opposite position before opening this one.
    # e.g. BUY received → close any open SHORT first → open LONG
    opposite_signal_closes : bool = True

    # ── Risk (required for BUY / SELL) ───────────────────────────────────────
    sl_price  : Optional[float] = None   # absolute stop-loss price
    sl_pct    : Optional[float] = None   # stop distance as % of entry price
    tp_price  : Optional[float] = None   # first take-profit price (optional)
    tp_pct    : Optional[float] = None   # TP as % (optional / informational)

    # ── Trailing stop instructions ────────────────────────────────────────────
    trailing         : bool            = False
    trail_type       : Optional[str]   = None   # "atr" | "fixed_pct" | "chandelier"
    trail_atr_mult   : Optional[float] = None
    trail_atr_period : Optional[int]   = None
    trail_fixed_pct  : Optional[float] = None

    # ── Partial exit instructions ─────────────────────────────────────────────
    partial_exit      : bool            = False
    partial_at_r      : Optional[float] = None   # e.g. 1.0 → partial at 1R profit
    partial_close_pct : Optional[float] = None   # e.g. 0.50 → close 50%

    # ── Housekeeping ──────────────────────────────────────────────────────────
    signal_id        : str = field(default_factory=lambda: uuid.uuid4().hex)
    produced_at      : str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    candle_open_time : str  = ""

    # ── Free-form extras — debug info only, PM does not read this ─────────────
    extras : dict = field(default_factory=dict)

    # ─────────────────────────────────────────────────────────────────────────

    def to_dict(self) -> dict:
        return {
            # core
            "strategy":               self.strategy,
            "symbol":                 self.symbol,
            "interval":               self.interval,
            "action":                 self.action,
            "confidence":             self.confidence,
            "reason":                 self.reason,
            # closing behaviour
            "opposite_signal_closes": self.opposite_signal_closes,
            # risk
            "sl_price":               self.sl_price,
            "sl_pct":                 self.sl_pct,
            "tp_price":               self.tp_price,
            "tp_pct":                 self.tp_pct,
            # trailing
            "trailing":               self.trailing,
            "trail_type":             self.trail_type,
            "trail_atr_mult":         self.trail_atr_mult,
            "trail_atr_period":       self.trail_atr_period,
            "trail_fixed_pct":        self.trail_fixed_pct,
            # partial
            "partial_exit":           self.partial_exit,
            "partial_at_r":           self.partial_at_r,
            "partial_close_pct":      self.partial_close_pct,
            # housekeeping
            "signal_id":              self.signal_id,
            "produced_at":            self.produced_at,
            "candle_open_time":       self.candle_open_time,
            "extras":                 self.extras,
        }

    def __repr__(self) -> str:
        trail_str   = (
            f" trail={self.trail_type}×{self.trail_atr_mult}"
            if self.trailing else ""
        )
        partial_str = (
            f" partial@{self.partial_at_r}R({int((self.partial_close_pct or 0)*100)}%)"
            if self.partial_exit else ""
        )
        osc = " flip" if self.opposite_signal_closes else ""
        return (
            f"Signal({self.strategy} | {self.symbol} {self.interval} | "
            f"{self.action} conf={self.confidence:.2f}"
            f"{trail_str}{partial_str}{osc} | {self.reason})"
        )


# ── BaseStrategy ─────────────────────────────────────────────────────────────

class BaseStrategy(ABC):
    """
    Abstract base class for all trading strategies.

    Required class attributes
    -------------------------
    NAME           str    Unique ID. Used in Redis channel names. No spaces.
    PAIRS          list   [(symbol, interval), ...]
    INDICATORS     list   Feature names the engine pre-computes.
                          Full catalogue: engine/feature_engine.py
    LOOKBACK       int    Min candles before on_candle() is called.
                          Must be >= your longest indicator period.

    Optional tuning
    ---------------
    ENABLED        bool   False = loaded but never executed.
    MIN_CONFIDENCE float  Entry signals below this are dropped by validator.
    COOLDOWN_S     int    Min seconds between BUY/SELL signals per pair.
                          Set 0 to disable.
    """

    NAME          : str   = "BASE"
    PAIRS         : list  = []
    INDICATORS    : list  = []
    LOOKBACK      : int   = 50
    ENABLED       : bool  = True
    MIN_CONFIDENCE: float = 0.60
    COOLDOWN_S    : int   = 60

    @abstractmethod
    def on_candle(
        self,
        symbol    : str,
        interval  : str,
        candle    : dict,
        indicators: dict[str, Any],
        candle_df : Any,
    ) -> Optional[Signal]:
        """
        Called on every closed candle for each pair in PAIRS.

        Parameters
        ----------
        symbol      "BTCUSDT"
        interval    "4h"

        candle      Latest closed candle dict. Always present:
                        open, high, low, close, volume, change %
                        buy_volume, sell_volume, net_volume
                        candle_range, candle_body, body_ratio
                        vwap, trades, open_time

        indicators  Pre-computed values for every name in INDICATORS.
                    Latest candle only. Safe access:
                        indicators.get("ema_50", 0)

        candle_df   Full LOOKBACK window as a pandas DataFrame.
                    Newest = last row. All INDICATORS are columns.
                    Look-back:
                        candle_df["ema_50"].iloc[-2]   ← previous bar
                        candle_df["close"].tail(5)      ← last 5 closes

        Returns
        -------
        Signal    built with self.signal(...)
        None      no action this candle
        """

    def signal(
        self,
        # Core
        action    : str,
        confidence: float,
        reason    : str,
        symbol    : str   = "",
        interval  : str   = "",
        # Closing behaviour
        opposite_signal_closes : bool = True,
        # Risk
        sl_price  : Optional[float] = None,
        sl_pct    : Optional[float] = None,
        tp_price  : Optional[float] = None,
        tp_pct    : Optional[float] = None,
        # Trailing
        trailing         : bool            = False,
        trail_type       : Optional[str]   = None,
        trail_atr_mult   : Optional[float] = None,
        trail_atr_period : Optional[int]   = None,
        trail_fixed_pct  : Optional[float] = None,
        # Partial
        partial_exit      : bool            = False,
        partial_at_r      : Optional[float] = None,
        partial_close_pct : Optional[float] = None,
        # Housekeeping
        candle_open_time : str  = "",
        extras           : dict = None,
    ) -> Signal:
        """
        Convenience factory — builds a Signal with this strategy's NAME.

        Entry signal (flip strategy):
        ------------------------------
        return self.signal(
            action="BUY", confidence=0.85,
            reason="EMA Golden Cross",
            symbol=symbol, interval=interval,
            opposite_signal_closes=True,      # ← PM closes open SHORT first
            sl_price=round(close - 2.5*atr, 2),
            sl_pct=round(2.5*atr/close*100, 4),
            trailing=True, trail_type="atr",
            trail_atr_mult=3.5, trail_atr_period=14,
            partial_exit=True, partial_at_r=1.0, partial_close_pct=0.50,
            candle_open_time=str(candle.get("open_time", "")),
        )

        Entry signal (no auto-close):
        ------------------------------
        return self.signal(
            action="BUY", confidence=0.70,
            reason="RSI oversold",
            symbol=symbol, interval=interval,
            opposite_signal_closes=False,     # ← PM opens without closing anything
            sl_price=..., sl_pct=...,
        )
        """
        return Signal(
            strategy  = self.NAME,
            symbol    = symbol,
            interval  = interval,
            action    = action.upper(),
            confidence= max(0.0, min(1.0, confidence)),
            reason    = reason,

            opposite_signal_closes = opposite_signal_closes,

            sl_price  = sl_price,
            sl_pct    = sl_pct,
            tp_price  = tp_price,
            tp_pct    = tp_pct,

            trailing         = trailing,
            trail_type       = trail_type,
            trail_atr_mult   = trail_atr_mult,
            trail_atr_period = trail_atr_period,
            trail_fixed_pct  = trail_fixed_pct,

            partial_exit      = partial_exit,
            partial_at_r      = partial_at_r,
            partial_close_pct = partial_close_pct,

            candle_open_time  = candle_open_time,
            extras            = extras or {},
        )

    def __repr__(self) -> str:
        pairs_str = ", ".join(f"{s}:{i}" for s, i in self.PAIRS)
        return (
            f"{self.NAME}("
            f"pairs=[{pairs_str}] "
            f"lookback={self.LOOKBACK} "
            f"indicators={len(self.INDICATORS)})"
        )