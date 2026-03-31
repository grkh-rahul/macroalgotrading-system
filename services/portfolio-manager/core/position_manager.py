"""
core/position_manager.py
=========================
Thread-safe position store with Redis persistence for crash recovery.

Every state-changing operation:
  1. Updates in-memory dict
  2. Persists to Redis hash pm:positions (JSON blob per session_id)

On PM startup, load_from_redis() is called first. Any positions found
that are not yet CLOSED/CANCELLED are handed to the reconciler which
queries the EG for their current exchange status.

Redis keys
----------
  pm:positions          Hash — session_id → Position JSON
  pm:positions:closed   Separate hash for closed positions (audit log)
"""

from __future__ import annotations

import json
import logging
import threading
from collections import defaultdict
from typing import Dict, List, Optional

import redis

from core.position import Position, PositionStatus

logger = logging.getLogger(__name__)

_REDIS_HASH          = "pm:positions"
_REDIS_HASH_CLOSED   = "pm:positions:closed"


class PositionManager:
    """
    Single source of truth for all positions.

    All public methods are thread-safe.
    All mutations persist to Redis before returning.
    """

    def __init__(self, redis_client: redis.Redis):
        self._redis = redis_client
        self._lock  = threading.RLock()
        # session_id → Position
        self._positions: Dict[str, Position] = {}

    # ── Startup ───────────────────────────────────────────────────────────────

    def load_from_redis(self) -> List[Position]:
        """
        Called once at startup. Loads all positions from Redis.
        Returns a list of positions that are still live (not CLOSED/CANCELLED)
        so the reconciler can verify their exchange status.
        """
        raw = self._redis.hgetall(_REDIS_HASH)
        live = []
        with self._lock:
            for session_id, blob in raw.items():
                try:
                    pos = Position.from_json(blob)
                    self._positions[session_id] = pos
                    if pos.status not in {PositionStatus.CLOSED,
                                          PositionStatus.CANCELLED,
                                          PositionStatus.ERROR}:
                        live.append(pos)
                        logger.info("♻️  Recovered position: %s", pos)
                except Exception as exc:
                    logger.error("Failed to load position %s: %s", session_id, exc)
        logger.info("Loaded %d positions from Redis (%d live)", len(raw), len(live))
        return live

    # ── CRUD ──────────────────────────────────────────────────────────────────

    def add(self, position: Position) -> None:
        """Register a new position (status = CAPITAL_BLOCKED)."""
        with self._lock:
            self._positions[position.session_id] = position
            self._persist(position)
        logger.info("➕ Position added: %s", position)

    def get(self, session_id: str) -> Optional[Position]:
        with self._lock:
            return self._positions.get(session_id)

    def update(self, position: Position) -> None:
        """Persist any mutation already applied to the Position object."""
        with self._lock:
            self._positions[position.session_id] = position
            if position.status in {PositionStatus.CLOSED,
                                   PositionStatus.CANCELLED}:
                self._archive(position)
            else:
                self._persist(position)

    def remove(self, session_id: str) -> None:
        """Remove from in-memory dict (position already archived in Redis)."""
        with self._lock:
            self._positions.pop(session_id, None)

    # ── Queries ───────────────────────────────────────────────────────────────

    def get_all_live(self) -> List[Position]:
        """All positions that still have capital locked."""
        with self._lock:
            return [p for p in self._positions.values() if p.is_live]

    def get_active(self) -> List[Position]:
        """Positions currently live on the exchange."""
        with self._lock:
            return [p for p in self._positions.values()
                    if p.is_exchange_active]

    def get_by_strategy(self, strategy: str) -> List[Position]:
        with self._lock:
            return [p for p in self._positions.values()
                    if p.strategy == strategy and p.is_live]

    def get_by_symbol_interval(self, symbol: str, interval: str,
                               strategy: str) -> List[Position]:
        with self._lock:
            return [
                p for p in self._positions.values()
                if p.symbol == strategy and p.symbol == symbol
                and p.interval == interval and p.is_live
            ]

    def get_open_for(self, strategy: str, symbol: str,
                     interval: str) -> List[Position]:
        """Live positions for a specific strategy+pair combo."""
        with self._lock:
            return [
                p for p in self._positions.values()
                if p.strategy == strategy
                and p.symbol == symbol
                and p.interval == interval
                and p.is_live
            ]

    def get_active_side(self, strategy: str, symbol: str,
                        interval: str) -> Optional[str]:
        """
        Returns "LONG", "SHORT", or None.
        Used by handlers to decide whether to close before opening.
        """
        positions = self.get_open_for(strategy, symbol, interval)
        active = [p for p in positions
                  if p.status in {PositionStatus.ACTIVE,
                                  PositionStatus.PARTIAL_CLOSED,
                                  PositionStatus.PARTIAL_FILLED}]
        if not active:
            return None
        return active[0].side

    def count_open_for(self, strategy: str, symbol: str,
                       interval: str) -> int:
        return len(self.get_open_for(strategy, symbol, interval))

    def get_by_request_id(self, request_id: str) -> Optional[Position]:
        """Find position waiting for a specific confirmation request_id."""
        with self._lock:
            for p in self._positions.values():
                if p.last_request_id == request_id:
                    return p
        return None

    def get_by_exchange_order_id(self, exchange_order_id: str) -> Optional[Position]:
        with self._lock:
            for p in self._positions.values():
                if p.exchange_order_id == exchange_order_id:
                    return p
        return None

    def summary(self) -> dict:
        with self._lock:
            by_status: Dict[str, int] = defaultdict(int)
            for p in self._positions.values():
                by_status[p.status] += 1
            return {
                "total_tracked":  len(self._positions),
                "live":           len([p for p in self._positions.values()
                                       if p.is_live]),
                "by_status":      dict(by_status),
            }

    # ── Redis persistence ─────────────────────────────────────────────────────

    def _persist(self, position: Position) -> None:
        """Write position to main Redis hash."""
        try:
            self._redis.hset(_REDIS_HASH, position.session_id, position.to_json())
        except Exception as exc:
            logger.error("Redis persist failed for %s: %s",
                         position.session_id, exc)

    def _archive(self, position: Position) -> None:
        """Move closed/cancelled position to archive hash, remove from main."""
        try:
            pipe = self._redis.pipeline()
            pipe.hdel(_REDIS_HASH, position.session_id)
            pipe.hset(_REDIS_HASH_CLOSED, position.session_id, position.to_json())
            pipe.execute()
        except Exception as exc:
            logger.error("Redis archive failed for %s: %s",
                         position.session_id, exc)
