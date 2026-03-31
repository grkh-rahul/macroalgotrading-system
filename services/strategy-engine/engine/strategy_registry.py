"""
engine/strategy_registry.py
=============================
Auto-discovers, loads, and hot-reloads strategy plugins from a directory.

How it works
------------
On startup ``load_all()`` scans ``strategies/`` for every ``*.py`` file,
imports it, and registers any class that:
  - Subclasses BaseStrategy
  - Has ENABLED = True
  - Is not BaseStrategy itself

The registry maps each (symbol, interval) pair to the list of strategies
that subscribe to it, enabling O(1) dispatch per candle.

Hot-reload
----------
``reload_if_changed()`` is called periodically by a background thread.
It compares the mtime of each strategy file to what was seen on last load.
Changed files are re-imported and the registry is updated atomically.
New files are picked up.  Deleted files are unregistered.

Thread safety
-------------
All reads and writes to the registry go through ``_lock``.
``get_strategies_for_pair()`` returns a snapshot list — callers hold no
reference to internal state.
"""

from __future__ import annotations

import importlib
import importlib.util
import inspect
import logging
import os
import threading
from pathlib import Path
from typing import Optional

from engine.base_strategy import BaseStrategy

logger = logging.getLogger(__name__)


class StrategyRegistry:
    """
    Discovers, loads, and maintains all active strategy instances.
    """

    def __init__(self, strategies_dir: str):
        self._dir    = Path(strategies_dir)
        self._lock   = threading.RLock()

        # strategy_name → BaseStrategy instance
        self._strategies: dict[str, BaseStrategy] = {}

        # (symbol, interval) key → [BaseStrategy, ...]
        self._pair_index: dict[str, list[BaseStrategy]] = {}

        # filename → mtime, for hot-reload change detection
        self._mtimes: dict[str, float] = {}

    # ── public API ──────────────────────────────────────────────────────────

    def load_all(self) -> int:
        """
        Scan strategies_dir and load all valid strategy files.
        Returns the number of strategies registered.
        """
        if not self._dir.exists():
            logger.warning("Strategies directory not found: %s", self._dir)
            self._dir.mkdir(parents=True, exist_ok=True)
            return 0

        loaded = 0
        for path in sorted(self._dir.glob("*.py")):
            if path.name.startswith("_"):
                continue
            count = self._load_file(path)
            loaded += count

        self._rebuild_pair_index()
        logger.info(
            "StrategyRegistry: loaded %d strategy/ies from %d file(s)",
            len(self._strategies), loaded,
        )
        return len(self._strategies)

    def reload_if_changed(self) -> bool:
        """
        Check all strategy files for modifications.  Re-load changed files
        and pick up new files.  Returns True if any change was found.
        """
        changed = False

        # Check existing and new files
        current_files = {p for p in self._dir.glob("*.py") if not p.name.startswith("_")}

        for path in current_files:
            mtime = path.stat().st_mtime
            if self._mtimes.get(str(path)) != mtime:
                logger.info("🔄 Strategy file changed: %s — reloading", path.name)
                self._unload_file(path)
                self._load_file(path)
                changed = True

        # Check for deleted files
        for filepath in list(self._mtimes.keys()):
            if not Path(filepath).exists():
                logger.info("🗑️  Strategy file removed: %s — unregistering", filepath)
                self._unload_file(Path(filepath))
                del self._mtimes[filepath]
                changed = True

        if changed:
            self._rebuild_pair_index()

        return changed

    def get_strategies_for_pair(
        self, symbol: str, interval: str
    ) -> list[BaseStrategy]:
        """Return a snapshot list of enabled strategies for this pair."""
        key = f"{symbol}_{interval}"
        with self._lock:
            return list(self._pair_index.get(key, []))

    def all_pairs(self) -> list[tuple[str, str]]:
        """All unique (symbol, interval) pairs across all active strategies."""
        with self._lock:
            pairs = set()
            for s in self._strategies.values():
                for sym, ivl in s.PAIRS:
                    pairs.add((sym, ivl))
            return sorted(pairs)

    def all_strategies(self) -> list[BaseStrategy]:
        with self._lock:
            return list(self._strategies.values())

    def required_indicators_for_pair(
        self, symbol: str, interval: str
    ) -> list[str]:
        """
        Return the UNION of all INDICATORS declared by strategies on this pair.
        The FeatureEngine uses this to compute features in one pass.
        """
        indicators: set[str] = set()
        for strategy in self.get_strategies_for_pair(symbol, interval):
            indicators.update(strategy.INDICATORS)
        return sorted(indicators)

    def max_lookback_for_pair(self, symbol: str, interval: str) -> int:
        """
        Return the maximum LOOKBACK declared by any strategy on this pair.
        The CandleBuffer uses this to size its window.
        """
        strategies = self.get_strategies_for_pair(symbol, interval)
        if not strategies:
            return 100
        return max(s.LOOKBACK for s in strategies)

    def stats(self) -> dict:
        with self._lock:
            return {
                "total_strategies": len(self._strategies),
                "strategies": [
                    {
                        "name":        s.NAME,
                        "pairs":       s.PAIRS,
                        "lookback":    s.LOOKBACK,
                        "indicators":  len(s.INDICATORS),
                        "min_conf":    s.MIN_CONFIDENCE,
                        "cooldown_s":  s.COOLDOWN_S,
                    }
                    for s in self._strategies.values()
                ],
            }

    # ── private helpers ──────────────────────────────────────────────────────

    def _load_file(self, path: Path) -> int:
        """Import one file, find BaseStrategy subclasses, register them."""
        module_name = f"strategies.{path.stem}"
        try:
            spec   = importlib.util.spec_from_file_location(module_name, path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)

            registered = 0
            for name, obj in inspect.getmembers(module, inspect.isclass):
                if (
                    issubclass(obj, BaseStrategy)
                    and obj is not BaseStrategy
                    and obj.ENABLED
                ):
                    instance = obj()
                    with self._lock:
                        old = self._strategies.get(instance.NAME)
                        if old and type(old).__module__ != module_name:
                            logger.warning(
                                "Strategy name collision: %s already registered "
                                "from different file — skipping %s",
                                instance.NAME, path.name,
                            )
                            continue
                        self._strategies[instance.NAME] = instance
                        logger.info(
                            "✅ Registered strategy: %s (pairs=%s lookback=%d)",
                            instance.NAME,
                            [(s, i) for s, i in instance.PAIRS],
                            instance.LOOKBACK,
                        )
                        registered += 1

            self._mtimes[str(path)] = path.stat().st_mtime
            return registered

        except Exception as exc:
            logger.error("❌ Failed to load strategy file %s: %s", path.name, exc, exc_info=True)
            return 0

    def _unload_file(self, path: Path) -> None:
        """Remove all strategies that came from this file."""
        module_name = f"strategies.{path.stem}"
        with self._lock:
            to_remove = [
                name for name, s in self._strategies.items()
                if type(s).__module__ == module_name
            ]
            for name in to_remove:
                del self._strategies[name]
                logger.info("🗑️  Unregistered strategy: %s", name)

    def _rebuild_pair_index(self) -> None:
        """Rebuild the (symbol, interval) → strategies lookup table."""
        index: dict[str, list[BaseStrategy]] = {}
        with self._lock:
            for strategy in self._strategies.values():
                for sym, ivl in strategy.PAIRS:
                    key = f"{sym}_{ivl}"
                    index.setdefault(key, []).append(strategy)
            self._pair_index = index