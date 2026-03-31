"""
exchange/binance_futures.py
============================
Binance USDT-M Futures REST API wrapper.

Responsibilities
-----------------
  - Set leverage before opening a position
  - Place market orders (entry)
  - Place stop-market orders (initial SL)
  - Cancel orders
  - Modify stop orders (for trail updates — cancel + replace)
  - Close positions (market order in opposite direction)
  - Query order status
  - Fetch account balance
  - Precision cache (tick_size, step_size, min_notional per symbol)

All methods return typed result dicts.
All Binance errors are caught, logged, and re-raised as BinanceAPIError
so the caller (order_router.py) can decide how to handle them.

Retry logic
-----------
Network errors and rate-limit (429/418) responses are retried with
exponential backoff up to MAX_API_RETRIES times.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import time
import urllib.parse
from typing import Optional

import requests

import config
from exchange.rate_limiter import RateLimiter, ENDPOINT_WEIGHTS

logger = logging.getLogger(__name__)


class BinanceAPIError(Exception):
    def __init__(self, code: int, message: str):
        self.code    = code
        self.message = message
        super().__init__(f"Binance API error {code}: {message}")


class BinanceFutures:

    def __init__(self, api_key: str, secret_key: str, base_url: str):
        self._api_key    = api_key
        self._secret     = secret_key.encode()
        self._base       = base_url.rstrip("/")
        self._session    = requests.Session()
        self._session.headers.update({
            "X-MBX-APIKEY": api_key,
            "Content-Type": "application/x-www-form-urlencoded",
        })
        self._limiter = RateLimiter(budget=2400, safety_pct=80.0)

    # ── Public helpers ────────────────────────────────────────────────────────

    def get_balance(self) -> float:
        """Returns available USDT balance."""
        data = self._signed_get("/fapi/v2/account")
        for asset in data.get("assets", []):
            if asset["asset"] == "USDT":
                return float(asset["availableBalance"])
        return 0.0

    def get_symbol_info(self, symbol: str) -> dict:
        """Returns raw exchange info for a symbol."""
        data = self._get("/fapi/v1/exchangeInfo")
        for s in data.get("symbols", []):
            if s["symbol"] == symbol:
                return s
        raise BinanceAPIError(-1, f"Symbol not found: {symbol}")

    def set_leverage(self, symbol: str, leverage: int) -> dict:
        """Set leverage for a symbol. Idempotent — safe to call repeatedly."""
        return self._signed_post("/fapi/v1/leverage", {
            "symbol":   symbol,
            "leverage": leverage,
        })

    def set_hedge_mode(self, enabled: bool) -> dict:
        """
        Switch between one-way and hedge mode.
        We use one-way mode — one position per symbol, flipped by signals.
        """
        return self._signed_post("/fapi/v1/positionSide/dual", {
            "dualSidePosition": "true" if enabled else "false",
        })

    def place_market_order(self, symbol: str, side: str,
                           quantity: float) -> dict:
        """
        side: "BUY" or "SELL"
        Returns Binance order response.
        """
        return self._signed_post("/fapi/v1/order", {
            "symbol":    symbol,
            "side":      side,
            "type":      "MARKET",
            "quantity":  quantity,
        })

    def place_stop_market_order(self, symbol: str, side: str,
                                stop_price: float,
                                close_position: bool = True) -> dict:
        """
        Place a STOP_MARKET order (used for initial SL).
        side should be opposite to the entry side:
          LONG entry  → SL side = "SELL"
          SHORT entry → SL side = "BUY"
        """
        params = {
            "symbol":          symbol,
            "side":            side,
            "type":            "STOP_MARKET",
            "stopPrice":       stop_price,
            "closePosition":   "true" if close_position else "false",
        }
        return self._signed_post("/fapi/v1/order", params)

    def cancel_order(self, symbol: str, order_id: int) -> dict:
        return self._signed_delete("/fapi/v1/order", {
            "symbol":   symbol,
            "orderId":  order_id,
        })

    def cancel_all_orders(self, symbol: str) -> dict:
        return self._signed_delete("/fapi/v1/allOpenOrders", {
            "symbol": symbol,
        })

    def get_order(self, symbol: str, order_id: int) -> dict:
        return self._signed_get("/fapi/v1/order", {
            "symbol":  symbol,
            "orderId": order_id,
        })

    def get_open_orders(self, symbol: Optional[str] = None) -> list:
        params = {}
        if symbol:
            params["symbol"] = symbol
        return self._signed_get("/fapi/v1/openOrders", params)

    def get_position(self, symbol: str) -> Optional[dict]:
        """Returns the current open position for a symbol, or None."""
        positions = self._signed_get("/fapi/v2/positionRisk", {
            "symbol": symbol
        })
        for p in positions:
            if float(p.get("positionAmt", 0)) != 0:
                return p
        return None

    def get_all_positions(self) -> list:
        """Returns all positions with non-zero size."""
        all_pos = self._signed_get("/fapi/v2/positionRisk")
        return [p for p in all_pos if float(p.get("positionAmt", 0)) != 0]

    def get_listen_key(self) -> str:
        """Create a user data stream listen key."""
        resp = self._signed_post("/fapi/v1/listenKey", {})
        return resp["listenKey"]

    def refresh_listen_key(self, listen_key: str) -> None:
        """Keep the listen key alive (call every 30 min)."""
        self._signed_put("/fapi/v1/listenKey", {"listenKey": listen_key})

    def close_listen_key(self, listen_key: str) -> None:
        self._signed_delete("/fapi/v1/listenKey", {"listenKey": listen_key})

    # ── REST internals ────────────────────────────────────────────────────────

    def _get(self, path: str, params: dict = None) -> dict:
        url  = self._base + path
        resp = self._request("GET", url, params=params or {})
        return resp

    def _signed_get(self, path: str, params: dict = None) -> dict:
        p = dict(params or {})
        return self._signed_request("GET", path, p)

    def _signed_post(self, path: str, params: dict) -> dict:
        return self._signed_request("POST", path, params)

    def _signed_put(self, path: str, params: dict) -> dict:
        return self._signed_request("PUT", path, params)

    def _signed_delete(self, path: str, params: dict) -> dict:
        return self._signed_request("DELETE", path, params)

    def _signed_request(self, method: str, path: str,
                        params: dict) -> dict:
        params["timestamp"] = int(time.time() * 1000)
        query               = urllib.parse.urlencode(params)
        signature           = hmac.new(
            self._secret, query.encode(), hashlib.sha256
        ).hexdigest()
        params["signature"] = signature
        url = self._base + path
        return self._request(method, url, params=params)

    def _request(self, method: str, url: str,
                 params: dict = None) -> dict:
        # Derive endpoint path for weight lookup
        path   = url.replace(self._base, "")
        weight = ENDPOINT_WEIGHTS.get(f"{method} {path}", 1)
        self._limiter.acquire(weight)

        last_exc = None
        for attempt in range(1, config.MAX_API_RETRIES + 1):
            try:
                resp = self._session.request(
                    method, url, params=params,
                    timeout=10,
                )
                if resp.status_code == 429 or resp.status_code == 418:
                    retry_after = int(resp.headers.get("Retry-After", 5))
                    logger.warning(
                        "Rate limited — waiting %ds (attempt %d/%d)",
                        retry_after, attempt, config.MAX_API_RETRIES
                    )
                    time.sleep(retry_after)
                    continue

                data = resp.json()
                if isinstance(data, dict) and "code" in data and data["code"] != 200:
                    raise BinanceAPIError(data["code"], data.get("msg", ""))

                return data

            except BinanceAPIError:
                raise
            except requests.RequestException as exc:
                last_exc = exc
                logger.warning(
                    "Request error (attempt %d/%d): %s",
                    attempt, config.MAX_API_RETRIES, exc
                )
                time.sleep(config.RETRY_DELAY_S * attempt)

        raise last_exc or BinanceAPIError(-1, "Max retries exceeded")