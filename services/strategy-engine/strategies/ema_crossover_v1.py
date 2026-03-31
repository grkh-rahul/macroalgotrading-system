"""
strategies/ema_crossover_v1.py
==============================
4H EMA 50/200 crossover trend-following strategy.

Fully stateless — no position tracking, no CLOSE signals.

Closing behaviour
-----------------
Both BUY and SELL signals carry opposite_signal_closes=True.
When the portfolio-manager receives a SELL after an open LONG,
it closes the LONG first then opens the SHORT — and vice versa.
The strategy does not need to know whether a position is open.

Entry logic
-----------
Golden Cross (EMA50 crosses above EMA200) → BUY
Death Cross  (EMA50 crosses below EMA200) → SELL

Per-symbol CONFIG is locked — do not change without re-running grid search.

Validated results
-----------------
  BTCUSDT 4H | Sep 2019 – Mar 2026 | 14,206 candles
    PF 2.819 | Sharpe 5.703 | WR 68.8% | MaxDD 17.3%

  ETHUSDT 4H | Nov 2019 – Mar 2026 | 13,730 candles
    PF 1.733 | Sharpe 3.030 | WR 35.4% | MaxDD 65.3%
    NOTE: ETH short PF 0.740 — longs carry this strategy on ETH.
"""

from engine.base_strategy import BaseStrategy, Signal


class EmaCrossoverV1(BaseStrategy):

    # ── Identity ──────────────────────────────────────────────────────────────

    NAME = "EMA_CROSSOVER_V1"

    PAIRS = [
        ("BTCUSDT", "4h"),
        ("ETHUSDT", "4h"),
    ]

    INDICATORS = [
        "ema_50",
        "ema_200",
        "atr_14",
    ]

    LOOKBACK = 215      # 200 (EMA200 warmup) + 14 (ATR warmup) + 1 buffer

    # ── Operational ───────────────────────────────────────────────────────────

    ENABLED        = True
    MIN_CONFIDENCE = 0.80
    COOLDOWN_S     = 0      # Cross detection is its own entry gate

    # ── Per-symbol config ─────────────────────────────────────────────────────
    # LOCKED — do not change without re-running grid search.
    #
    # atr_stop_mult  : initial_risk = atr_stop_mult × ATR14
    #                  sl placed at entry ± initial_risk
    # atr_trail_mult : PM sets trail = close ± atr_trail_mult × ATR14
    # partial_at_r   : PM fires partial when P&L = partial_at_r × initial_risk
    # partial_pct    : fraction of position closed at partial target
    # ─────────────────────────────────────────────────────────────────────────
    CONFIG = {
        "BTCUSDT": {
            "atr_stop_mult":  2.5,
            "atr_trail_mult": 3.5,
            "partial_at_r":   1.0,
            "partial_pct":    0.50,
        },
        "ETHUSDT": {
            "atr_stop_mult":  4.0,
            "atr_trail_mult": 5.0,
            "partial_at_r":   3.0,
            "partial_pct":    0.50,
        },
    }

    # ─────────────────────────────────────────────────────────────────────────
    # MAIN METHOD
    # ─────────────────────────────────────────────────────────────────────────

    def on_candle(self, symbol, interval, candle, indicators, candle_df):
        """
        Called on every closed 4H candle for each pair.

        Returns:
          BUY  on Golden Cross — PM closes any open SHORT, opens LONG
          SELL on Death Cross  — PM closes any open LONG,  opens SHORT
          None when no cross detected
        """

        cfg = self.CONFIG.get(symbol)
        if cfg is None:
            return None

        # ── Read indicators ───────────────────────────────────────────────────

        ema_50  = indicators.get("ema_50",  0)
        ema_200 = indicators.get("ema_200", 0)
        atr     = indicators.get("atr_14",  0)
        close   = candle.get("close", 0)

        if not ema_50 or not ema_200 or not atr or not close:
            return None

        if len(candle_df) < 2:
            return None

        # ── Exact-bar crossover detection ─────────────────────────────────────

        prev_ema_50  = candle_df["ema_50"].iloc[-2]
        prev_ema_200 = candle_df["ema_200"].iloc[-2]

        golden_cross = (prev_ema_50 <= prev_ema_200) and (ema_50 > ema_200)
        death_cross  = (prev_ema_50 >= prev_ema_200) and (ema_50 < ema_200)

        if not golden_cross and not death_cross:
            return None

        # ── Risk levels ───────────────────────────────────────────────────────

        initial_risk  = cfg["atr_stop_mult"] * atr
        sl_pct        = round(initial_risk / close * 100, 4)

        # ── Golden Cross → BUY ────────────────────────────────────────────────

        if golden_cross:
            sl_price = round(close - initial_risk, 2)
            tp_price = round(close + initial_risk * cfg["partial_at_r"], 2)

            return self.signal(
                action     = "BUY",
                confidence = 1.0,
                reason     = (
                    f"Golden Cross | "
                    f"EMA50={round(ema_50, 2)} crossed above "
                    f"EMA200={round(ema_200, 2)} | "
                    f"ATR={round(atr, 2)}"
                ),
                symbol   = symbol,
                interval = interval,

                # PM closes any open SHORT before opening this LONG
                opposite_signal_closes = True,

                # Risk
                sl_price = sl_price,
                sl_pct   = sl_pct,
                tp_price = tp_price,
                tp_pct   = round(initial_risk * cfg["partial_at_r"] / close * 100, 4),

                # Trailing — PM ratchets this every candle
                trailing         = True,
                trail_type       = "atr",
                trail_atr_mult   = cfg["atr_trail_mult"],
                trail_atr_period = 14,

                # Partial — PM fires when P&L reaches partial_at_r × initial_risk
                partial_exit      = True,
                partial_at_r      = cfg["partial_at_r"],
                partial_close_pct = cfg["partial_pct"],

                candle_open_time = str(candle.get("open_time", "")),
                extras = {
                    "ema_50":        round(ema_50,  2),
                    "ema_200":       round(ema_200, 2),
                    "atr":           round(atr,     4),
                    "atr_stop_mult": cfg["atr_stop_mult"],
                },
            )

        # ── Death Cross → SELL ────────────────────────────────────────────────

        if death_cross:
            sl_price = round(close + initial_risk, 2)
            tp_price = round(close - initial_risk * cfg["partial_at_r"], 2)

            return self.signal(
                action     = "SELL",
                confidence = 1.0,
                reason     = (
                    f"Death Cross | "
                    f"EMA50={round(ema_50, 2)} crossed below "
                    f"EMA200={round(ema_200, 2)} | "
                    f"ATR={round(atr, 2)}"
                ),
                symbol   = symbol,
                interval = interval,

                # PM closes any open LONG before opening this SHORT
                opposite_signal_closes = True,

                # Risk
                sl_price = sl_price,
                sl_pct   = sl_pct,
                tp_price = tp_price,
                tp_pct   = round(initial_risk * cfg["partial_at_r"] / close * 100, 4),

                # Trailing
                trailing         = True,
                trail_type       = "atr",
                trail_atr_mult   = cfg["atr_trail_mult"],
                trail_atr_period = 14,

                # Partial
                partial_exit      = True,
                partial_at_r      = cfg["partial_at_r"],
                partial_close_pct = cfg["partial_pct"],

                candle_open_time = str(candle.get("open_time", "")),
                extras = {
                    "ema_50":        round(ema_50,  2),
                    "ema_200":       round(ema_200, 2),
                    "atr":           round(atr,     4),
                    "atr_stop_mult": cfg["atr_stop_mult"],
                },
            )

        return None