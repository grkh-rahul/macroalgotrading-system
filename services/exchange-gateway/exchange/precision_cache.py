"""
exchange/precision_cache.py
============================
Caches symbol precision info fetched from Binance exchangeInfo.
Refreshed every 6 hours (precision rarely changes, but contracts can be updated).

Per symbol returns:
  tick_size       Minimum price movement
  step_size       Minimum quantity increment
  price_precision Decimal places for prices
  qty_precision   Decimal places for quantities
  min_notional    Minimum order value in USDT
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Dict, Optional

logger = logging.getLogger(__name__)

_REFRESH_INTERVAL_S = 6 * 3600   # 6 hours


class PrecisionCache:

    def __init__(self, exchange):
        """
        exchange: BinanceFutures instance
        """
        self._ex      = exchange
        self._cache: Dict[str, dict] = {}
        self._lock    = threading.Lock()
        self._last_refresh = 0.0

    def get(self, symbol: str) -> dict:
        """
        Returns precision info for a symbol.
        Refreshes the full cache if stale.
        Falls back to reasonable defaults if symbol not found.
        """
        self._maybe_refresh()
        with self._lock:
            info = self._cache.get(symbol)
        if info:
            return info
        logger.warning(
            "Precision info not found for %s — using defaults", symbol
        )
        return {
            "tick_size":       0.01,
            "step_size":       0.001,
            "price_precision": 2,
            "qty_precision":   3,
            "min_notional":    5.0,
        }

    def refresh(self) -> None:
        """Force a full refresh from Binance."""
        try:
            data    = self._ex._get("/fapi/v1/exchangeInfo")
            symbols = data.get("symbols", [])
            cache   = {}
            for s in symbols:
                sym = s["symbol"]
                info = self._parse_symbol_info(s)
                cache[sym] = info
            with self._lock:
                self._cache      = cache
                self._last_refresh = time.time()
            logger.info("PrecisionCache refreshed: %d symbols", len(cache))
        except Exception as exc:
            logger.error("PrecisionCache refresh failed: %s", exc)

    # ── Internal ──────────────────────────────────────────────────────────────

    def _maybe_refresh(self) -> None:
        if time.time() - self._last_refresh > _REFRESH_INTERVAL_S:
            self.refresh()

    @staticmethod
    def _parse_symbol_info(symbol_data: dict) -> dict:
        info = {
            "tick_size":       0.01,
            "step_size":       0.001,
            "price_precision": symbol_data.get("pricePrecision", 2),
            "qty_precision":   symbol_data.get("quantityPrecision", 3),
            "min_notional":    5.0,
        }
        for flt in symbol_data.get("filters", []):
            ft = flt.get("filterType", "")
            if ft == "PRICE_FILTER":
                info["tick_size"] = float(flt.get("tickSize", 0.01))
            elif ft == "LOT_SIZE":
                info["step_size"] = float(flt.get("stepSize", 0.001))
            elif ft == "MIN_NOTIONAL":
                info["min_notional"] = float(flt.get("notional", 5.0))
        return info
