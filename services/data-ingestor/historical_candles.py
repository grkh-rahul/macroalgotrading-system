from binance.client import Client
from binance import ThreadedWebsocketManager
from datetime import datetime, timezone, timedelta
import pandas as pd
import time
import json
import os
import math
import numpy as np
import heapq
import threading
import logging

# Module-level logger — consumers can configure handlers/level externally
logger = logging.getLogger(__name__)

def load_keys(api_file_path: str = "api.json"):
    try:
        with open(api_file_path, "r") as api_file:
            api_keys = json.load(api_file)
            return api_keys["API_Key"], api_keys["Secret_Key"]
    except FileNotFoundError:
        raise RuntimeError("❌ api.json not found.")

class BinanceHistoricalData:
    # Maps interval string → milliseconds, used by the live stream scheduler
    _INTERVAL_MS: dict = {
        "1m":   60_000,
        "3m":   180_000,
        "5m":   300_000,
        "15m":  900_000,
        "30m":  1_800_000,
        "1h":   3_600_000,
        "2h":   7_200_000,
        "4h":   14_400_000,
        "6h":   21_600_000,
        "8h":   28_800_000,
        "12h":  43_200_000,
        "1d":   86_400_000,
        "3d":   259_200_000,
        "1w":   604_800_000,
    }

    def __init__(self, api_key: str, secret_key: str):
        self.client = Client(api_key, secret_key)
        self.symbol_info_cache: dict = {}

        # ── Clock synchronisation ──────────────────────────────────────────
        self._clock_offset_ms: int = 0

        # ── WebSocket primary stream ───────────────────────────────────────
        # Raw websocket-client connection thread
        self._ws_thread: threading.Thread | None = None
        self._ws_app = None   # websocket.WebSocketApp instance

        # socket_key returned by TWM per pair — needed to stop individual sockets
        # key: "BTCUSDT_1m"  value: socket_key str
        self._ws_socket_keys: dict[str, str] = {}

        # tracks whether each pair's WS is currently healthy
        # key: "BTCUSDT_1m"  value: True / False
        self._ws_healthy: dict[str, bool] = {}

        # reconnection attempt counter per pair
        self._ws_reconnect_attempts: dict[str, int] = {}

        # ── REST fallback ──────────────────────────────────────────────────
        # pairs currently being served by REST fallback threads
        # key: "BTCUSDT_1m"  value: threading.Thread
        self._rest_fallback_threads: dict[str, threading.Thread] = {}

        # stop-events for individual REST fallback threads
        # key: "BTCUSDT_1m"  value: threading.Event
        self._rest_fallback_stop: dict[str, threading.Event] = {}

        # ── Shared state ───────────────────────────────────────────────────
        # previous close price per pair — used to compute change %
        # key: "BTCUSDT_1m"  value: float
        self._prev_close: dict[str, float] = {}

        # master stop flag — set by stop_live_stream()
        self._stop_event: threading.Event = threading.Event()

        # cache registered pairs + callback so reconnect logic can reuse them
        self._registered_pairs: list[tuple[str, str]] = []
        self._registered_callback = None
        self._registered_buffer_ms: int = 800

        # lock protecting all shared dicts above
        self._state_lock: threading.Lock = threading.Lock()
    
    def get_server_time(self):
        """Get current Binance server time"""
        try:
            server_time = self.client.get_server_time()
            return server_time['serverTime']
        except Exception as e:
            print(f"❌ Error getting server time: {e}")
            return int(time.time() * 1000)  # Fallback to local time
    
    def get_symbol_info(self, symbol: str):
        """
        Fetch symbol information including tick size and step size with caching
        """
        if symbol in self.symbol_info_cache:
            return self.symbol_info_cache[symbol]
        
        try:
            exchange_info = self.client.futures_exchange_info()
            for symbol_info in exchange_info['symbols']:
                if symbol_info['symbol'] == symbol:
                    self.symbol_info_cache[symbol] = symbol_info
                    return symbol_info
            return None
        except Exception as e:
            print(f"❌ Error fetching symbol info: {e}")
            return None

    def get_tick_size(self, symbol_info: dict):
        """Extract tick size from symbol info"""
        for filter in symbol_info['filters']:
            if filter['filterType'] == 'PRICE_FILTER':
                return float(filter['tickSize'])
        return 0.01  # default fallback

    def get_step_size(self, symbol_info: dict):
        """Extract step size from symbol info"""
        for filter in symbol_info['filters']:
            if filter['filterType'] == 'LOT_SIZE':
                return float(filter['stepSize'])
        return 0.001  # default fallback

    def round_to_tick(self, value: float, tick_size: float):
        """Round value to the appropriate tick size with NaN handling"""
        if pd.isna(value) or math.isnan(value):
            return value  # Return NaN as is
        
        if tick_size <= 0:
            return value
        
        try:
            # More precise rounding using the same method as your live data fetcher
            if tick_size > 0:
                rounded = round(value / tick_size) * tick_size
            else:
                rounded = value
            
            # Calculate decimal places from tick size
            tick_str = format(float(tick_size), '.10f')
            decimals = len(tick_str.rstrip('0').split('.')[1]) if '.' in tick_str else 0
            return round(rounded, decimals)
        except (ValueError, TypeError) as e:
            print(f"⚠️ Rounding error for value {value} with tick {tick_size}: {e}")
            return value

    def round_to_step(self, value: float, step_size: float):
        """Round value to the appropriate step size with NaN handling"""
        if pd.isna(value) or math.isnan(value):
            return value  # Return NaN as is
        
        if step_size <= 0:
            return value
        
        try:
            # More precise rounding using the same method as your live data fetcher
            if step_size > 0:
                rounded = round(value / step_size) * step_size
            else:
                rounded = value
            
            # Calculate decimal places from step size
            step_str = format(float(step_size), '.10f')
            decimals = len(step_str.rstrip('0').split('.')[1]) if '.' in step_str else 0
            return round(rounded, decimals)
        except (ValueError, TypeError) as e:
            print(f"⚠️ Rounding error for value {value} with step {step_size}: {e}")
            return value

    def get_completed_candle_timestamps(self, interval: str, reference_time_ms: int = None):
        """
        Get start and end timestamps for completed candles
        Uses Binance server time to ensure accuracy
        """
        if reference_time_ms is None:
            reference_time_ms = self.get_server_time()
        
        reference_time = datetime.fromtimestamp(reference_time_ms / 1000, tz=timezone.utc)
        
        unit = interval[-1]
        amount = int(interval[:-1])
        
        if unit == "m":
            # Calculate the most recent completed candle
            total_minutes = reference_time.minute
            completed_minutes = (total_minutes // amount) * amount
            candle_end = reference_time.replace(minute=completed_minutes, second=0, microsecond=0)
            candle_start = candle_end - timedelta(minutes=amount)
        elif unit == "h":
            total_hours = reference_time.hour
            completed_hours = (total_hours // amount) * amount
            candle_end = reference_time.replace(hour=completed_hours, minute=0, second=0, microsecond=0)
            candle_start = candle_end - timedelta(hours=amount)
        elif unit == "d":
            candle_end = reference_time.replace(hour=0, minute=0, second=0, microsecond=0)
            candle_start = candle_end - timedelta(days=amount)
        else:
            raise ValueError(f"Unsupported interval {interval}")
        
        return int(candle_start.timestamp() * 1000), int(candle_end.timestamp() * 1000)

    # ------------------------------------------------------------------
    # Server-clock synchronisation
    # ------------------------------------------------------------------

    def sync_server_clock(self) -> int:
        """
        Measure the offset between Binance server time and local system time.

        The offset is stored in ``self._clock_offset_ms`` and is applied
        by every timing calculation inside the live-stream engine, so that
        candle-boundary math is always relative to Binance's clock — not
        the host machine's potentially drifted clock.

        If the server time call fails (e.g. no internet), the existing
        offset is preserved unchanged — a stale-but-correct offset is
        far safer than a corrupted one derived from a fallback local time.

        Returns
        -------
        int
            The measured offset in milliseconds (server_time − local_time).
            Returns the previously stored offset if the sync fails.
        """
        local_before = int(time.time() * 1000)
        raw_server   = self.get_server_time()   # returns local time on failure
        local_after  = int(time.time() * 1000)
        local_mid    = (local_before + local_after) // 2

        candidate_offset = raw_server - local_mid

        # Sanity check: if the candidate offset differs from the previous one
        # by more than 5 seconds, the server call almost certainly fell back
        # to local time (get_server_time returns int(time.time()*1000) on error)
        # which produces an offset near 0.  Preserve the previous value.
        if abs(candidate_offset - self._clock_offset_ms) > 5_000 and self._clock_offset_ms != 0:
            logger.warning(
                "⚠️  Clock sync produced suspicious offset (%+d ms vs previous %+d ms). "
                "Keeping previous offset — server call likely failed due to no connectivity.",
                candidate_offset, self._clock_offset_ms,
            )
            return self._clock_offset_ms

        self._clock_offset_ms = candidate_offset
        logger.info(
            "🕐 Clock sync: server=%d  local_mid=%d  offset=%+d ms",
            raw_server, local_mid, self._clock_offset_ms,
        )
        return self._clock_offset_ms

    def _corrected_time_ms(self) -> int:
        """
        Return the current Binance server time estimated from local clock.

        This avoids an extra HTTP round-trip on every candle boundary
        calculation.  The offset must first be established via
        :meth:`sync_server_clock`.

        Returns
        -------
        int
            Estimated server time in milliseconds.
        """
        return int(time.time() * 1000) + self._clock_offset_ms

    # ------------------------------------------------------------------
    # Candle-boundary arithmetic
    # ------------------------------------------------------------------

    def _interval_to_ms(self, interval: str) -> int:
        """
        Convert a Binance interval string (e.g. ``'15m'``, ``'1h'``) to
        its duration in milliseconds.

        Parameters
        ----------
        interval : str
            Binance kline interval string.

        Returns
        -------
        int
            Duration in milliseconds.

        Raises
        ------
        ValueError
            If the interval string is not recognised.
        """
        if interval not in self._INTERVAL_MS:
            raise ValueError(
                f"Unsupported interval '{interval}'. "
                f"Supported: {list(self._INTERVAL_MS)}"
            )
        return self._INTERVAL_MS[interval]

    def _next_candle_close_ms(self, interval: str, reference_ms: int | None = None) -> int:
        """
        Calculate the exact Binance server timestamp (ms) at which the
        *next* candle for ``interval`` will close.

        Binance aligns candle boundaries to UTC epoch multiples of the
        interval duration.  For example, 15-minute candles close at
        00:00, 00:15, 00:30 … UTC every day.

        Parameters
        ----------
        interval : str
            Binance kline interval (e.g. ``'5m'``, ``'1h'``).
        reference_ms : int, optional
            Server-time reference in ms.  Defaults to
            :meth:`_corrected_time_ms`.

        Returns
        -------
        int
            The open-time of the *next* candle boundary, which equals the
            close-time of the candle that is currently forming, in ms.
        """
        if reference_ms is None:
            reference_ms = self._corrected_time_ms()

        interval_ms = self._interval_to_ms(interval)

        # Floor-divide to find the start of the current candle period,
        # then add one full interval to get the next close boundary.
        current_boundary = (reference_ms // interval_ms) * interval_ms
        return current_boundary + interval_ms

    # ------------------------------------------------------------------
    # Single closed-candle fetch — bulletproof edition
    # ------------------------------------------------------------------

    def _fetch_single_closed_candle(
        self,
        symbol: str,
        interval: str,
        expected_close_ms: int,
    ) -> dict | None:
        """
        Fetch and validate the just-closed candle using three independent
        guarantees that together make accidental live-candle delivery
        practically impossible.

        Core design principle
        ---------------------
        Instead of fetching the last N candles and guessing by index
        (fragile — depends on exact timing relative to Binance's publish
        cycle), we pin the request to an **explicit open-time timestamp**:

            startTime = expected_close_ms − interval_ms

        Binance will return at most one candle: exactly the one whose open
        equals ``startTime``.  There is no ambiguity about which candle we
        receive regardless of when the request arrives.

        Three-layer validation
        ----------------------
        1. **Not-empty guard** — if Binance returns an empty list the
           candle is not yet published.  Return ``None`` to retry.

        2. **Exact open-time check** — ``candle.open_time`` must equal
           ``expected_close_ms − interval_ms``.  A mismatch means Binance
           returned a completely different candle; abort immediately.

        3. **Server-time guard** — ``candle.close_time`` must be strictly
           in the past according to our server-synced clock.  Rejects any
           candle whose close boundary has not yet elapsed, which is the
           final safety net against a still-forming candle slipping through.

        Parameters
        ----------
        symbol : str
            Binance futures symbol, e.g. ``'BTCUSDT'``.
        interval : str
            Binance kline interval string, e.g. ``'1m'``, ``'5m'``.
        expected_close_ms : int
            The candle-close boundary we are targeting (ms epoch).
            The candle's open_time = ``expected_close_ms − interval_ms``.
            The candle's close_time = ``expected_close_ms − 1`` (Binance
            stores close_time as the last ms of the period).

        Returns
        -------
        dict or None
            Validated candle dict with the 15 standard keys, or ``None``
            if any guarantee fails (caller should retry with back-off).
        """
        interval_ms     = self._interval_to_ms(interval)
        expected_open_ms = expected_close_ms - interval_ms

        # --- Fetch by exact open timestamp (no index guessing) -------------
        # endTime = expected_close_ms pins the window to exactly one candle.
        klines = self.client.futures_klines(
            symbol    = symbol,
            interval  = interval,
            startTime = expected_open_ms,
            endTime   = expected_close_ms,
            limit     = 1,
        )

        # --- Guarantee 1: candle must exist --------------------------------
        if not klines:
            logger.debug(
                "🕐 [%s %s] Candle not yet published by Binance (startTime=%d). Will retry.",
                symbol, interval, expected_open_ms,
            )
            return None

        raw = klines[0]
        candle_open_time_ms  = int(raw[0])
        candle_close_time_ms = int(raw[6])

        # --- Guarantee 2: exact open-time match ----------------------------
        # The returned candle must be precisely the one we asked for.
        # Any mismatch is a hard logic error — log and abort.
        if candle_open_time_ms != expected_open_ms:
            logger.error(
                "🚨 [%s %s] Open-time mismatch: got=%d expected=%d (diff=%+d ms). "
                "This should never happen — check interval arithmetic.",
                symbol, interval,
                candle_open_time_ms, expected_open_ms,
                candle_open_time_ms - expected_open_ms,
            )
            return None

        # --- Guarantee 3: server-time guard --------------------------------
        # close_time must be strictly in the past.  This is the final
        # firewall against a still-forming candle.
        now_ms = self._corrected_time_ms()
        if candle_close_time_ms >= now_ms:
            logger.warning(
                "⚠️  [%s %s] close_time=%d is not yet past (server_now≈%d, diff=%+d ms). "
                "Candle still forming — will retry.",
                symbol, interval,
                candle_close_time_ms, now_ms,
                candle_close_time_ms - now_ms,
            )
            return None

        # --- All guarantees passed — parse and enrich ----------------------
        symbol_info = self.get_symbol_info(symbol)
        tick_size   = self.get_tick_size(symbol_info) if symbol_info else 0.01
        step_size   = self.get_step_size(symbol_info) if symbol_info else 0.001

        open_          = float(raw[1])
        high           = float(raw[2])
        low            = float(raw[3])
        close          = float(raw[4])
        volume         = float(raw[5])
        quote_volume   = float(raw[7])
        trades         = int(raw[8])
        taker_buy_base = float(raw[9])

        buy_volume   = taker_buy_base
        sell_volume  = volume - taker_buy_base
        net_volume   = buy_volume - sell_volume
        vwap         = quote_volume / volume if volume > 0 else 0.0
        candle_range = high - low
        candle_body  = close - open_
        body_ratio   = candle_body / candle_range if candle_range > 0 else 0.0

        # change % vs. previous close cannot be computed from a single
        # candle fetch.  Set to 0.0; the strategy/Redis layer derives it
        # from its own rolling close history.
        change_pct = 0.0

        r_tick = lambda v: self.round_to_tick(v, tick_size)
        r_step = lambda v: self.round_to_step(v, step_size)

        candle: dict = {
            "open_time":    datetime.fromtimestamp(candle_open_time_ms / 1000, tz=timezone.utc),
            "open":         r_tick(open_),
            "high":         r_tick(high),
            "low":          r_tick(low),
            "close":        r_tick(close),
            "volume":       r_step(volume),
            "change %":     round(change_pct, 4),
            "buy_volume":   r_step(buy_volume),
            "sell_volume":  r_step(sell_volume),
            "net_volume":   r_step(net_volume),
            "candle_range": r_tick(candle_range),
            "candle_body":  r_tick(candle_body),
            "body_ratio":   round(body_ratio, 4),
            "vwap":         r_tick(vwap),
            "trades":       trades,
        }

        logger.info(
            "✅ [%s %s] Confirmed closed candle → open_time=%s  O=%.4f H=%.4f L=%.4f C=%.4f  vol=%s",
            symbol, interval,
            candle["open_time"].strftime("%H:%M:%S UTC"),
            candle["open"], candle["high"], candle["low"], candle["close"],
            candle["volume"],
        )
        return candle

    # ------------------------------------------------------------------
    # Retry wrapper — adaptive back-off
    # ------------------------------------------------------------------

    def _fetch_with_retry(
        self,
        symbol: str,
        interval: str,
        expected_close_ms: int,
        retries: int = 5,
        initial_wait_s: float = 0.2,
    ) -> dict | None:
        """
        Fetch a confirmed closed candle with adaptive exponential back-off.

        Retry strategy
        --------------
        The most common transient failure is Binance not having published
        the candle yet (empty response from ``_fetch_single_closed_candle``).
        This typically resolves within 100–400 ms.  We therefore start with
        a very short wait (``initial_wait_s = 0.2 s``) and double on each
        attempt:

            attempt 1 fails → wait 0.2 s
            attempt 2 fails → wait 0.4 s
            attempt 3 fails → wait 0.8 s
            attempt 4 fails → wait 1.6 s
            attempt 5 fails → log MISS, return None

        Total maximum wait before giving up: ~3 s — well within any
        reasonable candle interval.

        Parameters
        ----------
        symbol : str
            Binance futures symbol.
        interval : str
            Binance kline interval.
        expected_close_ms : int
            The boundary timestamp we are fetching for (ms epoch).
        retries : int
            Maximum fetch attempts (default 5).
        initial_wait_s : float
            Base back-off in seconds; doubles each attempt (default 0.2 s).

        Returns
        -------
        dict or None
            Validated closed candle dict, or ``None`` if all attempts fail.
        """
        wait_s = initial_wait_s

        for attempt in range(1, retries + 1):
            try:
                candle = self._fetch_single_closed_candle(
                    symbol, interval, expected_close_ms
                )
                if candle is not None:
                    if attempt > 1:
                        logger.info(
                            "✅ [%s %s] Fetched on attempt %d/%d.",
                            symbol, interval, attempt, retries,
                        )
                    return candle

                # Soft failure — candle not yet published or validation failed
                reason = "candle not yet published / validation pending"

            except Exception as exc:
                reason = str(exc)

            if attempt < retries:
                logger.debug(
                    "🔁 [%s %s] Attempt %d/%d — %s. Retrying in %.2f s…",
                    symbol, interval, attempt, retries, reason, wait_s,
                )
                time.sleep(wait_s)
                wait_s *= 2  # exponential back-off
            else:
                close_dt = datetime.fromtimestamp(
                    expected_close_ms / 1000, tz=timezone.utc
                ).strftime("%Y-%m-%d %H:%M:%S UTC")
                logger.error(
                    "❌ [%s %s] All %d attempts exhausted — candle at %s is MISSED. "
                    "Last failure: %s",
                    symbol, interval, retries, close_dt, reason,
                )

        return None

    # ------------------------------------------------------------------
    # Candle dict builder — shared by WS handler and REST fallback
    # ------------------------------------------------------------------

    def _build_candle_dict(
        self,
        symbol: str,
        interval: str,
        open_time_ms: int,
        o: float, h: float, l: float, c: float,
        volume: float,
        quote_volume: float,
        trades: int,
        taker_buy_base: float,
    ) -> dict:
        """
        Build and return the standard 15-key candle dict, applying symbol
        precision rounding and computing all derived fields including
        ``change %`` from the rolling ``_prev_close`` registry.

        This is the single source of truth for candle construction —
        both the WebSocket handler and the REST fallback call this method,
        guaranteeing identical output regardless of data source.

        Parameters
        ----------
        symbol : str
            Binance futures symbol.
        interval : str
            Binance kline interval string.
        open_time_ms : int
            Candle open timestamp in milliseconds (epoch).
        o, h, l, c : float
            Open, high, low, close prices.
        volume : float
            Base asset volume.
        quote_volume : float
            Quote asset volume (used for VWAP).
        trades : int
            Number of trades in the candle.
        taker_buy_base : float
            Taker buy base asset volume (used for buy/sell split).

        Returns
        -------
        dict
            Candle with keys: open_time, open, high, low, close, volume,
            change %, buy_volume, sell_volume, net_volume, candle_range,
            candle_body, body_ratio, vwap, trades.
        """
        symbol_info = self.get_symbol_info(symbol)
        tick_size   = self.get_tick_size(symbol_info) if symbol_info else 0.01
        step_size   = self.get_step_size(symbol_info) if symbol_info else 0.001

        r_tick = lambda v: self.round_to_tick(v, tick_size)
        r_step = lambda v: self.round_to_step(v, step_size)

        buy_volume   = taker_buy_base
        sell_volume  = volume - taker_buy_base
        net_volume   = buy_volume - sell_volume
        vwap         = quote_volume / volume if volume > 0 else 0.0
        candle_range = h - l
        candle_body  = c - o
        body_ratio   = candle_body / candle_range if candle_range > 0 else 0.0

        # ── change % ───────────────────────────────────────────────────────
        pair_key = f"{symbol}_{interval}"
        with self._state_lock:
            prev = self._prev_close.get(pair_key)

        if prev is not None and prev != 0:
            change_pct = ((c - prev) / prev) * 100
        else:
            change_pct = 0.0   # first candle after stream start — no history yet

        # Update rolling prev_close
        with self._state_lock:
            self._prev_close[pair_key] = c

        candle = {
            "open_time":    datetime.fromtimestamp(open_time_ms / 1000, tz=timezone.utc),
            "open":         r_tick(o),
            "high":         r_tick(h),
            "low":          r_tick(l),
            "close":        r_tick(c),
            "volume":       r_step(volume),
            "change %":     round(change_pct, 4),
            "buy_volume":   r_step(buy_volume),
            "sell_volume":  r_step(sell_volume),
            "net_volume":   r_step(net_volume),
            "candle_range": r_tick(candle_range),
            "candle_body":  r_tick(candle_body),
            "body_ratio":   round(body_ratio, 4),
            "vwap":         r_tick(vwap),
            "trades":       trades,
        }
        return candle

    # ------------------------------------------------------------------
    # WebSocket handler — one per (symbol, interval) pair
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # WebSocket engine — raw websockets-client, no python-binance TWM
    # ------------------------------------------------------------------
    # Both start_kline_futures_socket() and start_futures_multiplex_socket()
    # in python-binance are confirmed broken for futures klines across
    # versions 1.0.14-1.0.16.  We bypass the library entirely and connect
    # directly to Binance's futures combined stream endpoint:
    #
    #   wss://fstream.binance.com/stream?streams=btcusdt@kline_1m/ethusdt@kline_5m
    #
    # This is a stable, official Binance endpoint. Requires: pip install websocket-client
    # ------------------------------------------------------------------

    def _build_ws_url(self, pairs: list[tuple[str, str]]) -> str:
        """Build the Binance futures combined stream URL for all pairs."""
        streams = "/".join(
            f"{symbol.lower()}@kline_{interval}"
            for symbol, interval in pairs
        )
        return f"wss://fstream.binance.com/stream?streams={streams}"

    def _process_ws_message(self, raw: str, stream_to_pair: dict, callback):
        """
        Parse one raw WebSocket message and deliver a closed candle to
        ``callback`` when ``x=true``.
        """
        import json as _json
        msg    = _json.loads(raw)
        stream = msg.get("stream", "")
        data   = msg.get("data", msg)
        pair   = stream_to_pair.get(stream)

        # Fallback: resolve via kline fields
        if pair is None:
            kl  = data.get("k", {})
            key = f"{kl.get('s','').lower()}@kline_{kl.get('i','')}"
            pair = stream_to_pair.get(key)

        if pair is None:
            return

        symbol, interval = pair
        pair_key = f"{symbol}_{interval}"
        kline    = data.get("k", {})

        if not kline or not kline.get("x", False):
            return   # candle still forming — ignore

        candle = self._build_candle_dict(
            symbol         = symbol,
            interval       = interval,
            open_time_ms   = int(kline["t"]),
            o              = float(kline["o"]),
            h              = float(kline["h"]),
            l              = float(kline["l"]),
            c              = float(kline["c"]),
            volume         = float(kline["v"]),
            quote_volume   = float(kline["q"]),
            trades         = int(kline["n"]),
            taker_buy_base = float(kline["V"]),
        )

        logger.info(
            "\u2705 [WS] [%s %s] Closed \u2192 open_time=%s  O=%.4f H=%.4f L=%.4f C=%.4f  vol=%s  chg=%.4f%%",
            symbol, interval,
            candle["open_time"].strftime("%H:%M:%S UTC"),
            candle["open"], candle["high"], candle["low"], candle["close"],
            candle["volume"], candle["change %"],
        )

        with self._state_lock:
            self._ws_healthy[pair_key]            = True
            self._ws_reconnect_attempts[pair_key] = 0

        try:
            callback(symbol, interval, candle)
        except Exception as cb_exc:
            logger.error("\u274c Callback raised for [%s %s]: %s", symbol, interval, cb_exc, exc_info=True)

    def _ws_loop(self, pairs: list[tuple[str, str]], callback):
        """
        Main WebSocket receive loop running in a daemon thread.

        Connects to the Binance futures combined stream URL and processes
        messages via ``_process_ws_message``.  On disconnect, activates
        REST fallback and retries reconnection after 3s, 10s, 30s.
        After 3 failures logs a warning and REST fallback continues.
        """
        stream_to_pair = {
            f"{sym.lower()}@kline_{ivl}": (sym, ivl)
            for sym, ivl in pairs
        }
        url              = self._build_ws_url(pairs)
        _RECONNECT_DELAYS = [3, 10, 30]
        attempt          = 0

        while not self._stop_event.is_set():
            try:
                import websocket as _ws_lib   # websocket-client package

                logger.info("\U0001f50c [WS] Connecting to %s", url)

                attempt_counter = [attempt]

                def _on_open(ws):
                    logger.info("\U0001f4e1 [WS] Connected \u2014 listening for closed candles.")
                    attempt_counter[0] = 0
                    # Tear down any REST fallback now that WS is healthy
                    for sym, ivl in pairs:
                        self._stop_rest_fallback(sym, ivl)

                def _on_message(ws, message):
                    try:
                        self._process_ws_message(message, stream_to_pair, callback)
                    except Exception as exc:
                        logger.error("\u274c [WS] Error processing message: %s", exc, exc_info=True)

                def _on_error(ws, error):
                    logger.warning("\u26a0\ufe0f  [WS] Connection error: %s", error)

                def _on_close(ws, close_status_code, close_msg):
                    if not self._stop_event.is_set():
                        logger.warning(
                            "\u26a0\ufe0f  [WS] Connection closed (code=%s msg=%s). Will reconnect.",
                            close_status_code, close_msg,
                        )

                ws = _ws_lib.WebSocketApp(
                    url,
                    on_open    = _on_open,
                    on_message = _on_message,
                    on_error   = _on_error,
                    on_close   = _on_close,
                )

                with self._state_lock:
                    self._ws_app = ws

                # Blocks until socket closes
                ws.run_forever(ping_interval=20, ping_timeout=10)

                if self._stop_event.is_set():
                    break

                # Socket dropped — schedule reconnect
                attempt += 1
                if attempt <= len(_RECONNECT_DELAYS):
                    delay = _RECONNECT_DELAYS[attempt - 1]
                    logger.info(
                        "\U0001f504 [WS] Reconnect attempt %d/%d in %d s\u2026",
                        attempt, len(_RECONNECT_DELAYS), delay,
                    )
                    for sym, ivl in pairs:
                        self._start_rest_fallback(sym, ivl, callback)

                    # Interruptible sleep
                    for _ in range(delay * 10):
                        if self._stop_event.is_set():
                            break
                        time.sleep(0.1)
                else:
                    logger.warning(
                        "\u26a0\ufe0f  [WS] All %d reconnect attempts failed. "
                        "REST fallback is active. Starting connectivity watchdog — "
                        "stream will resume automatically when internet is restored.",
                        len(_RECONNECT_DELAYS),
                    )
                    self._start_connectivity_watchdog()
                    break   # REST fallbacks keep running; watchdog will revive WS

            except ImportError:
                logger.error(
                    "\u274c \'websocket-client\' not found. Install: pip install websocket-client"
                )
                break
            except Exception as exc:
                logger.error("\u274c [WS] Unexpected error: %s", exc, exc_info=True)
                if not self._stop_event.is_set():
                    time.sleep(3)

        logger.info("\U0001f6d1 [WS] Loop exited.")

    # ------------------------------------------------------------------
    # Connectivity watchdog — auto-restarts stream after full WS failure
    # ------------------------------------------------------------------

    def _start_connectivity_watchdog(self):
        """
        Spawn a daemon thread that polls for internet connectivity every
        15 seconds and automatically restarts the live stream once
        connectivity is restored.

        Activation
        ----------
        Called only after all 3 WebSocket reconnect attempts have been
        exhausted.  At that point the REST fallback is already running so
        no candles are missed while the watchdog waits.

        Connectivity test
        -----------------
        Opens a raw TCP socket to ``8.8.8.8:53`` (Google DNS) with a 3s
        timeout.  This is OS-agnostic, requires no external tools, and
        works even in restricted environments where ICMP ping is blocked.

        Recovery sequence
        -----------------
        1. Connectivity confirmed.
        2. ``stop_live_stream()`` called to cleanly tear down REST fallback
           threads and reset all state.
        3. ``start_live_stream()`` called with the original ``pairs``,
           ``callback``, and ``buffer_ms`` — fully transparent to the caller.
        4. Watchdog thread exits — the normal WS reconnect logic takes over.

        The watchdog itself respects ``_stop_event`` so calling
        ``stop_live_stream()`` manually will kill it immediately.
        """
        def _watchdog_worker():
            import socket as _socket

            logger.info(
                "🐕 [Watchdog] Started — checking connectivity every 15s. "
                "Stream will resume automatically when internet is restored."
            )

            while not self._stop_event.is_set():
                # Interruptible 15s sleep in 0.5s increments
                for _ in range(30):
                    if self._stop_event.is_set():
                        break
                    time.sleep(0.5)

                if self._stop_event.is_set():
                    break

                # TCP connectivity probe — fast, OS-agnostic, no ICMP needed
                connected = False
                try:
                    sock = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
                    sock.settimeout(3)
                    sock.connect(("8.8.8.8", 53))
                    sock.close()
                    connected = True
                except OSError:
                    connected = False

                if not connected:
                    logger.debug("🐕 [Watchdog] No connectivity yet — will retry in 15s.")
                    continue

                # Internet is back — restart the full stream
                logger.info(
                    "🐕 [Watchdog] Connectivity restored! "
                    "Restarting live stream for %d pair(s)…",
                    len(self._registered_pairs),
                )

                try:
                    # Tear down REST fallback threads cleanly
                    self.stop_live_stream(timeout_s=5.0)

                    # Brief pause to let sockets fully close
                    time.sleep(1.0)

                    # Restart with identical configuration
                    self.start_live_stream(
                        pairs      = self._registered_pairs,
                        callback   = self._registered_callback,
                        buffer_ms  = self._registered_buffer_ms,
                    )

                    logger.info("🐕 [Watchdog] Stream restarted successfully. Watchdog exiting.")

                except Exception as exc:
                    logger.error(
                        "❌ [Watchdog] Failed to restart stream: %s. "
                        "Will retry in 15s.",
                        exc, exc_info=True,
                    )
                    # Don't exit — keep trying until it works or stop_event fires
                    continue

                break   # Success — watchdog's job is done

            logger.info("🐕 [Watchdog] Exited.")

        t = threading.Thread(
            target = _watchdog_worker,
            name   = "ConnectivityWatchdog",
            daemon = True,
        )
        t.start()

    # ------------------------------------------------------------------
    # REST fallback — per-pair scheduler
    # ------------------------------------------------------------------

    def _start_rest_fallback(self, symbol: str, interval: str, callback):
        """
        Start a REST-based candle fetcher for one pair in a daemon thread.
        Safe to call multiple times — no-ops if already running.
        """
        pair_key = f"{symbol}_{interval}"

        with self._state_lock:
            existing = self._rest_fallback_threads.get(pair_key)
            if existing and existing.is_alive():
                return

        stop_ev = threading.Event()

        def _rest_worker():
            logger.info(
                "\U0001f501 [REST fallback] Starting for [%s %s] (buffer_ms=%d).",
                symbol, interval, self._registered_buffer_ms,
            )
            self.sync_server_clock()
            next_close_ms = self._next_candle_close_ms(interval)

            while not stop_ev.is_set() and not self._stop_event.is_set():
                wake_at_ms = next_close_ms + self._registered_buffer_ms

                while not stop_ev.is_set() and not self._stop_event.is_set():
                    remaining = (wake_at_ms - self._corrected_time_ms()) / 1000
                    if remaining <= 0:
                        break
                    time.sleep(min(remaining, 1.0))

                if stop_ev.is_set() or self._stop_event.is_set():
                    break

                candle = self._fetch_with_retry(
                    symbol            = symbol,
                    interval          = interval,
                    expected_close_ms = next_close_ms,
                )

                if candle is not None:
                    pk = f"{symbol}_{interval}"
                    with self._state_lock:
                        prev = self._prev_close.get(pk)
                    c = candle["close"]
                    if prev is not None and prev != 0:
                        candle["change %"] = round(((c - prev) / prev) * 100, 4)
                    with self._state_lock:
                        self._prev_close[pk] = c

                    logger.info(
                        "\u2705 [REST fallback] [%s %s] \u2192 open_time=%s  C=%.4f  chg=%.4f%%",
                        symbol, interval,
                        candle["open_time"].strftime("%H:%M:%S UTC"),
                        candle["close"], candle["change %"],
                    )
                    try:
                        callback(symbol, interval, candle)
                    except Exception as cb_exc:
                        logger.error("\u274c Callback raised for [%s %s]: %s", symbol, interval, cb_exc, exc_info=True)

                next_close_ms += self._interval_to_ms(interval)

            logger.info("\U0001f6d1 [REST fallback] Stopped for [%s %s].", symbol, interval)

        with self._state_lock:
            self._rest_fallback_stop[pair_key]    = stop_ev
            self._rest_fallback_threads[pair_key] = threading.Thread(
                target = _rest_worker,
                name   = f"RESTFallback-{pair_key}",
                daemon = True,
            )
            self._rest_fallback_threads[pair_key].start()

        logger.warning("\u26a0\ufe0f  [REST fallback] Activated for [%s %s].", symbol, interval)

    def _stop_rest_fallback(self, symbol: str, interval: str):
        """Signal and join the REST fallback thread for a pair, if running."""
        pair_key = f"{symbol}_{interval}"
        with self._state_lock:
            stop_ev = self._rest_fallback_stop.pop(pair_key, None)
            thread  = self._rest_fallback_threads.pop(pair_key, None)
        if stop_ev:
            stop_ev.set()
        if thread and thread.is_alive():
            thread.join(timeout=3.0)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start_live_stream(
        self,
        pairs: list[tuple[str, str]],
        callback,
        buffer_ms: int = 800,
    ) -> None:
        """
        Start the live candle stream for all ``pairs``.

        Primary source: raw Binance futures combined WebSocket stream
        (``wss://fstream.binance.com/stream``).  Delivers candles via
        Binance's ``x=true`` is_closed event — fully authoritative.

        Requires: ``pip install websocket-client``

        REST fallback activates automatically on WS disconnect.
        Reconnection: 3s, 10s, 30s. After 3 failures REST continues.

        ``change %`` computed from rolling ``_prev_close`` per pair.
        First candle after startup always shows ``0.0`` (no history yet).

        Parameters
        ----------
        pairs : list of (symbol, interval)
        callback : callable — ``callback(symbol, interval, candle)``
        buffer_ms : int — REST fallback boundary wait. Default 800 ms. Min 500 ms.
        """
        if not pairs:
            raise ValueError("'pairs' must contain at least one (symbol, interval) tuple.")

        for symbol, interval in pairs:
            self._interval_to_ms(interval)

        _BUFFER_FLOOR_MS = 500
        if buffer_ms < _BUFFER_FLOOR_MS:
            logger.warning(
                "\u26a0\ufe0f  buffer_ms=%d is below the recommended minimum of %d ms.",
                buffer_ms, _BUFFER_FLOOR_MS,
            )

        with self._state_lock:
            already = self._ws_thread is not None and self._ws_thread.is_alive()
        if already:
            raise RuntimeError("A live stream is already running. Call stop_live_stream() first.")

        self._registered_pairs     = list(pairs)
        self._registered_callback  = callback
        self._registered_buffer_ms = buffer_ms
        self._stop_event.clear()
        self._ws_app    = None
        self._ws_thread = None

        self.sync_server_clock()

        # ── Concurrent prev_close seeding ─────────────────────────────────
        # Fetch the last closed candle for all pairs in parallel so startup
        # time is O(1 REST call) not O(N REST calls).  10 workers saturates
        # the Binance rate limit safely while keeping startup under ~2s for
        # up to 200 pairs.  Failures are non-fatal — affected pairs show
        # change%=0.0 on their first candle only.
        logger.info("🌱 Seeding prev_close for %d pair(s) concurrently…", len(pairs))

        def _seed_one(symbol: str, interval: str):
            pair_key = f"{symbol}_{interval}"
            try:
                klines = self.client.futures_klines(
                    symbol   = symbol,
                    interval = interval,
                    limit    = 2,
                )
                if klines and len(klines) >= 2:
                    prev_close = float(klines[0][4])
                    with self._state_lock:
                        self._prev_close[pair_key] = prev_close
                    logger.info(
                        "🌱 [%s %s] prev_close seeded → %.4f",
                        symbol, interval, prev_close,
                    )
            except Exception as exc:
                logger.warning(
                    "⚠️  [%s %s] Could not seed prev_close: %s. "
                    "First candle will show change%%=0.0.",
                    symbol, interval, exc,
                )

        from concurrent.futures import ThreadPoolExecutor, as_completed
        seed_workers = min(10, len(pairs))   # cap at 10 to respect rate limits
        with ThreadPoolExecutor(max_workers=seed_workers, thread_name_prefix="Seed") as pool:
            futures = [pool.submit(_seed_one, sym, ivl) for sym, ivl in pairs]
            for f in as_completed(futures):
                try:
                    f.result()
                except Exception as exc:
                    logger.error("❌ Unexpected seed error: %s", exc)

        logger.info("🌱 prev_close seeding complete.")

        self._ws_thread = threading.Thread(
            target = self._ws_loop,
            args   = (pairs, callback),
            name   = "BinanceWSLoop",
            daemon = True,
        )
        self._ws_thread.start()

        logger.info(
            "\U0001f680 Live stream started \u2014 %d pair(s) via raw WebSocket "
            "(buffer_ms=%d for REST fallback).",
            len(pairs), buffer_ms,
        )

    def stop_live_stream(self, timeout_s: float = 10.0) -> None:
        """Gracefully stop all WebSocket and REST fallback activity."""
        with self._state_lock:
            running = self._ws_thread is not None and self._ws_thread.is_alive()

        if not running:
            logger.info("\u2139\ufe0f  No active live stream to stop.")
            return

        logger.info("\u23f9\ufe0f  Stopping live stream\u2026")
        self._stop_event.set()

        with self._state_lock:
            ws_app = self._ws_app
        if ws_app is not None:
            try:
                ws_app.close()
            except Exception:
                pass

        self._ws_thread.join(timeout=timeout_s)

        with self._state_lock:
            fallback_keys = list(self._rest_fallback_stop.keys())
        for pair_key in fallback_keys:
            sym, ivl = pair_key.rsplit("_", 1)
            self._stop_rest_fallback(sym, ivl)

        with self._state_lock:
            self._ws_socket_keys.clear()
            self._ws_healthy.clear()
            self._ws_reconnect_attempts.clear()
            self._ws_thread = None
            self._ws_app    = None

        logger.info("\u2705 Live stream stopped cleanly.")

    def is_stream_running(self) -> bool:
        """Return True if the live stream is active."""
        with self._state_lock:
            return self._ws_thread is not None and self._ws_thread.is_alive()

    # ------------------------------------------------------------------
    # Historical data (unchanged below this line)
    # ------------------------------------------------------------------

    def get_historical_data(self, symbol: str, years: int = 1, interval: str = "15m", save_csv: bool = True):
        """
        Fetch historical data for specified number of years with proper time handling
        """
        print(f"📊 Fetching {years} year(s) of historical data for {symbol} ({interval})...")
        
        # Get symbol info for tick sizes
        symbol_info = self.get_symbol_info(symbol)
        if symbol_info:
            tick_size = self.get_tick_size(symbol_info)
            step_size = self.get_step_size(symbol_info)
            print(f"🔧 Symbol precision - Tick: {tick_size}, Step: {step_size}")
        else:
            tick_size = 0.01
            step_size = 0.001
            print(f"⚠️ Using default precision - Tick: {tick_size}, Step: {step_size}")
        
        # Use Binance server time for accurate end date
        server_time_ms = self.get_server_time()
        end_date = datetime.fromtimestamp(server_time_ms / 1000, tz=timezone.utc)
        
        # Ensure we end at a completed candle
        end_date_ms = self.get_completed_candle_timestamps(interval, server_time_ms)[1]
        end_date = datetime.fromtimestamp(end_date_ms / 1000, tz=timezone.utc)
        
        start_date = end_date - timedelta(days=int(years * 365))
        
        print(f"📅 Period: {start_date.strftime('%Y-%m-%d %H:%M:%S UTC')} to {end_date.strftime('%Y-%m-%d %H:%M:%S UTC')}")
        
        all_klines = []
        
        # Convert to milliseconds for Binance API
        start_ms = int(start_date.timestamp() * 1000)
        end_ms = end_date_ms
        
        current_start = start_ms
        batch_count = 0
        
        while current_start < end_ms:
            try:
                # Fetch klines with limit of 1000 (Binance max per request)
                klines = self.client.futures_klines(
                    symbol=symbol,
                    interval=interval,
                    startTime=current_start,
                    endTime=end_ms,
                    limit=1000
                )
                
                if not klines:
                    print("ℹ️ No more data available")
                    break
                
                # Verify we're getting completed candles
                current_time_ms = self.get_server_time()
                completed_klines = [k for k in klines if k[6] <= current_time_ms]
                
                if len(completed_klines) < len(klines):
                    print(f"⚠️ Filtered out {len(klines) - len(completed_klines)} incomplete candles")
                
                all_klines.extend(completed_klines)
                
                # Update start time for next batch (use last kline's close time + 1ms)
                current_start = klines[-1][6] + 1
                batch_count += 1
                
                print(f"✅ Batch {batch_count}: {len(completed_klines)} completed candles, total: {len(all_klines)}")
                
                # Rate limiting to avoid API restrictions
                time.sleep(0.2)
                
            except Exception as e:
                print(f"❌ Error fetching data batch: {e}")
                time.sleep(1)  # Wait before retry
                continue
        
        if not all_klines:
            print("❌ No data fetched")
            return None
        
        # Remove duplicates based on open_time
        seen_times = set()
        unique_klines = []
        for kline in all_klines:
            if kline[0] not in seen_times:
                seen_times.add(kline[0])
                unique_klines.append(kline)
        
        print(f"🔍 Removed {len(all_klines) - len(unique_klines)} duplicate candles")
        all_klines = unique_klines
        
        # Sort by open_time to ensure chronological order
        all_klines.sort(key=lambda x: x[0])
        
        # Convert to DataFrame
        df = pd.DataFrame(all_klines, columns=[
            'open_time', 'open', 'high', 'low', 'close', 'volume',
            'close_time', 'quote_volume', 'trades', 'taker_buy_base',
            'taker_buy_quote', 'ignore'
        ])
        
        # Convert data types with error handling
        numeric_columns = ['open', 'high', 'low', 'close', 'volume', 'quote_volume', 
                          'taker_buy_base', 'taker_buy_quote']
        for col in numeric_columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')  # Convert errors to NaN
        
        df['trades'] = pd.to_numeric(df['trades'], errors='coerce')
        
        # Check for NaN values in critical columns
        nan_check = df[['open', 'high', 'low', 'close', 'volume']].isna().sum()
        if nan_check.any():
            print(f"⚠️ Found NaN values in data: {nan_check.to_dict()}")
            # Remove rows with NaN in critical price columns
            initial_count = len(df)
            df = df.dropna(subset=['open', 'high', 'low', 'close', 'volume'])
            print(f"🔍 Removed {initial_count - len(df)} rows with NaN values")
        
        # Convert timestamp to datetime
        df['open_time'] = pd.to_datetime(df['open_time'], unit='ms')

        # Calculate additional metrics with proper rounding
        df = self.calculate_technical_indicators(df, tick_size, step_size)
        
        # Reorder columns for better readability
        column_order = [
            'open_time', 'open', 'high', 'low', 'close', 'volume', 'change %',
            'buy_volume', 'sell_volume', 'net_volume', 'candle_range',
            'candle_body', 'body_ratio', 'vwap', 'trades'
        ]

        # Only include columns that exist
        final_columns = [col for col in column_order if col in df.columns]
        df = df[final_columns]
        df = df.sort_values('open_time')
        
        # Add data quality info
        start_date = df['open_time'].min()
        end_date = df['open_time'].max()
        print(f"📈 Final dataset: {len(df)} candles")
        print(f"📅 Date range: {start_date} to {end_date}")

        years = (end_date - start_date).days / 365.25
        years = round(years, 1)

        # Save to CSV if requested
        if save_csv:
            filename = self.save_to_csv(df, symbol, interval, years)
            print(f"💾 Data saved to: {filename}")
        
        return df

    def calculate_technical_indicators(self, df, tick_size: float, step_size: float):
        """Calculate additional technical indicators with proper NaN handling"""
        try:
            # Price change from previous close to current close with NaN handling
            df['change %'] = ((df['close'] - df['close'].shift(1)) / df['close'].shift(1) * 100).fillna(0)
            
            # Volume metrics
            df['buy_volume'] = df['taker_buy_base'].fillna(0)
            df['sell_volume'] = (df['volume'] - df['taker_buy_base']).fillna(0)
            df['net_volume'] = (df['buy_volume'] - df['sell_volume']).fillna(0)
            
            # VWAP for each candle with zero division protection
            df['vwap'] = np.where(
                df['volume'] > 0, 
                df['quote_volume'] / df['volume'], 
                0  # Default value when volume is zero
            )
            
            # Candle range, Candle body and ratios with NaN handling
            df['candle_range'] = (df['high'] - df['low']).fillna(0)
            df['candle_body'] = (df['close'] - df['open']).fillna(0)
            
            # Body ratio with zero division protection
            df['body_ratio'] = np.where(
                df['candle_range'] > 0,
                df['candle_body'] / df['candle_range'],
                0  # Default value when range is zero
            )
            
            # Apply rounding based on symbol's tick size and step size
            df = self.apply_rounding(df, tick_size, step_size)
            
            return df
            
        except Exception as e:
            print(f"❌ Error in technical indicators: {e}")
            # Return the dataframe without technical indicators if calculation fails
            return df

    def apply_rounding(self, df, tick_size: float, step_size: float):
        """Apply proper rounding to all numeric columns based on symbol precision"""
        try:
            # Round price-related columns to tick size
            price_columns = ['open', 'high', 'low', 'close', 'candle_range', 'candle_body', 'vwap']
            for col in price_columns:
                if col in df.columns:
                    df[col] = df[col].apply(lambda x: self.round_to_tick(x, tick_size))
            
            # Round volume-related columns to step size
            volume_columns = ['volume', 'buy_volume', 'sell_volume', 'net_volume']
            for col in volume_columns:
                if col in df.columns:
                    df[col] = df[col].apply(lambda x: self.round_to_step(x, step_size))
            
            # Round percentage columns to appropriate decimal places
            percentage_columns = ['change %', 'body_ratio']
            for col in percentage_columns:
                if col in df.columns:
                    # For percentages, use 4 decimal places for better precision
                    df[col] = df[col].round(4)
            
            # Round trades to integer with NaN handling
            if 'trades' in df.columns:
                df['trades'] = df['trades'].fillna(0).round(0).astype(int)
            
            return df
            
        except Exception as e:
            print(f"❌ Error in rounding: {e}")
            return df

    def save_to_csv(self, df, symbol, interval, years):
        """Save DataFrame to CSV file"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"historical_{symbol}_{interval}_{years:g}y_{timestamp}.csv"
        
        # Create historical_data directory if it doesn't exist
        os.makedirs("historical_data", exist_ok=True)
        filepath = os.path.join("historical_data", filename)
        
        df.to_csv(filepath, index=False)
        return filepath

    def get_multiple_timeframes(self, symbol: str, years: int = 1, selected_timeframes: list = None, save_csv: bool = True):
        """
        Fetch data for multiple timeframes at once
        """
        if selected_timeframes is None:
            selected_timeframes = ['1d', '4h', '1h', '15m', '5m']
        
        results = {}
        
        for tf in selected_timeframes:
            print(f"\n🔄 Fetching {tf} data...")
            try:
                df = self.get_historical_data(symbol, years, tf, save_csv=save_csv)
                results[tf] = df
                time.sleep(1)  # Rate limiting between timeframes
            except Exception as e:
                print(f"❌ Failed to fetch {tf} data: {e}")
                continue
        
        return results

def select_timeframes():
    """Let user select which timeframes to download"""
    print("\n📊 Available timeframes:")
    all_timeframes = ['1m', '5m', '15m', '1h', '4h', '1d']
    
    for i, tf in enumerate(all_timeframes, 1):
        print(f"{i}. {tf}")
    
    print("\nOptions:")
    print("1. All timeframes")
    print("2. Custom selection")
    
    choice = input("\nSelect timeframe option (1-8): ").strip()
    
    if choice == "1":
        return all_timeframes
    elif choice == "2":
        print("\nSelect multiple timeframes (e.g., 1,3,5):")
        for i, tf in enumerate(all_timeframes, 1):
            print(f"{i}. {tf}")
        selected = input("Enter choices (comma-separated): ").strip().split(',')
        selected_tf = [all_timeframes[int(idx.strip()) - 1] for idx in selected if idx.strip().isdigit() and 1 <= int(idx.strip()) <= 6]
        return selected_tf if selected_tf else ['15m']  # default
    elif choice.isdigit() and 1 <= int(choice) <= 6:
        return [all_timeframes[int(choice) - 1]]
    else:
        print("⚠️ Invalid choice, defaulting to 15m")
        return ['15m']  # default

def main():
    """Main function to run historical data fetcher"""
    API_KEY, SECRET_KEY = load_keys("api.json")
    historical_fetcher = BinanceHistoricalData(API_KEY, SECRET_KEY)
    
    print("🚀 Binance Historical Data Fetcher (Improved)")
    print("="*50)
    
    # User input
    symbol = input("Enter symbol (e.g., BTCUSDT, ETHUSDT): ").strip().upper()
    
    print("\nAvailable periods:")
    print("1. 1 Year")
    print("2. 2 Years") 
    print("3. 5 Years")
    print("4. All Data")
    print("5. Custom")
    
    choice = input("\nSelect period (1-5): ").strip()
    
    if choice == "1":
        years = 1
    elif choice == "2":
        years = 2
    elif choice == "3":
        years = 5
    elif choice == "4":
        years = 100  # Arbitrary large number to fetch all available data
    elif choice == "5":
        years = float(input("Enter number of years: "))
    else:
        years = 1
    
    # Ask about timeframes upfront
    print("\n📊 Timeframe Selection:")
    print("1. Single timeframe")
    print("2. Multiple timeframes")
    
    timeframe_choice = input("Select option (1-2): ").strip()
    
    if timeframe_choice == "1":
        # Single timeframe selection
        print("\nAvailable intervals:")
        intervals = ['1m', '5m', '15m', '1h', '4h', '1d']
        for i, tf in enumerate(intervals, 1):
            print(f"{i}. {tf}")
        
        tf_choice = input("\nSelect interval (1-6): ").strip()
        interval = intervals[int(tf_choice) - 1] if tf_choice.isdigit() and 1 <= int(tf_choice) <= 6 else '15m'
        
        # Fetch single timeframe
        df = historical_fetcher.get_historical_data(symbol, years, interval, save_csv=True)
        
    else:
        # Multiple timeframe selection
        selected_timeframes = select_timeframes()
        print(f"\n🎯 Downloading {len(selected_timeframes)} timeframes: {', '.join(selected_timeframes)}")
        
        results = historical_fetcher.get_multiple_timeframes(symbol, years, selected_timeframes, save_csv=True)
    
    print("\n✅ Historical data fetch completed!")

if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    API_KEY, SECRET_KEY = load_keys("api.json")
    fetcher = BinanceHistoricalData(API_KEY, SECRET_KEY)

    def on_candle_closed(symbol: str, interval: str, candle: dict):
        print(f"\n🕯️  [{symbol} | {interval}] Candle closed:")
        for key, value in candle.items():
            print(f"   {key:<15} {value}")

    fetcher.start_live_stream(
        pairs=[
            ("BTCUSDT", "1m"),
            ("ETHUSDT", "5m"),
        ],
        callback=on_candle_closed,
        buffer_ms=1500,
    )

    # Keep the main thread alive using a simple Event rather than
    # is_stream_running() — the WS thread may legitimately exit and be
    # restarted by the watchdog, so we must not tie main-thread lifetime
    # to the WS thread's lifetime.
    _shutdown = threading.Event()
    try:
        while not _shutdown.is_set():
            _shutdown.wait(timeout=1.0)
    except KeyboardInterrupt:
        print("\n🛑 Shutting down…")
        fetcher.stop_live_stream()
        print("✅ Done.")