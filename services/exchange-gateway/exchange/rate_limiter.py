"""
exchange/rate_limiter.py
=========================
Proactive Binance Futures rate limit tracker.

Binance enforces a rolling 1-minute weight budget of 2400 per IP.
Each endpoint costs a specific weight. If we exhaust the budget,
all requests return 429 and the IP gets a temporary ban.

This tracker maintains a running estimate of weight used in the
current 1-minute window and throttles outgoing requests before
hitting the limit, rather than reacting to 429s after the fact.

Weight costs (Binance USDT-M Futures):
  POST /fapi/v1/order        → 0  (order weight, separate bucket)
  DELETE /fapi/v1/order      → 1
  GET /fapi/v1/order         → 1
  GET /fapi/v2/account       → 5
  GET /fapi/v2/positionRisk  → 5
  POST /fapi/v1/leverage     → 1

Usage
-----
  limiter = RateLimiter(budget=2400, safety_pct=80)
  limiter.acquire(weight=1)   # blocks if budget exhausted, then proceeds
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque

logger = logging.getLogger(__name__)

# Default weight costs for common endpoints
ENDPOINT_WEIGHTS: dict[str, int] = {
    "POST /fapi/v1/order":       0,    # uses order count limit, not weight
    "DELETE /fapi/v1/order":     1,
    "DELETE /fapi/v1/allOpenOrders": 1,
    "GET /fapi/v1/order":        1,
    "GET /fapi/v1/openOrders":   1,
    "GET /fapi/v2/account":      5,
    "GET /fapi/v2/positionRisk": 5,
    "POST /fapi/v1/leverage":    1,
    "GET /fapi/v1/exchangeInfo": 1,
    "POST /fapi/v1/listenKey":   1,
    "PUT /fapi/v1/listenKey":    1,
    "DELETE /fapi/v1/listenKey": 1,
}


class RateLimiter:
    """
    Sliding window rate limiter.

    Tracks weight usage in a 60-second rolling window.
    Blocks (sleeps) when the consumed weight would exceed
    budget * safety_pct / 100 to leave headroom for bursts.
    """

    def __init__(self, budget: int = 2400, safety_pct: float = 80.0):
        self._budget    = budget
        self._threshold = int(budget * safety_pct / 100)
        self._window    = deque()   # (timestamp, weight) pairs
        self._lock      = threading.Lock()
        self._total_throttled = 0

    def acquire(self, weight: int = 1) -> None:
        """
        Block until there is sufficient budget for this request.
        Should be called before every outbound Binance API call.
        """
        while True:
            with self._lock:
                self._evict_old()
                current_weight = sum(w for _, w in self._window)

                if current_weight + weight <= self._threshold:
                    self._window.append((time.monotonic(), weight))
                    return

                # Budget exhausted — calculate how long to wait
                oldest_ts = self._window[0][0] if self._window else time.monotonic()
                wait_s    = max(0.1, 60.0 - (time.monotonic() - oldest_ts))
                self._total_throttled += 1

            logger.warning(
                "⏸️  Rate limit threshold reached (%d/%d weight) — "
                "waiting %.1fs",
                current_weight, self._threshold, wait_s
            )
            time.sleep(min(wait_s, 5.0))   # wake up periodically to re-check

    def record(self, weight: int) -> None:
        """
        Record weight without blocking (for cases where acquire() was
        not called, e.g. fire-and-forget calls in error paths).
        """
        with self._lock:
            self._evict_old()
            self._window.append((time.monotonic(), weight))

    def current_usage(self) -> int:
        with self._lock:
            self._evict_old()
            return sum(w for _, w in self._window)

    def stats(self) -> dict:
        return {
            "budget":           self._budget,
            "threshold":        self._threshold,
            "current_weight":   self.current_usage(),
            "total_throttled":  self._total_throttled,
        }

    def _evict_old(self) -> None:
        """Remove entries older than 60 seconds."""
        cutoff = time.monotonic() - 60.0
        while self._window and self._window[0][0] < cutoff:
            self._window.popleft()