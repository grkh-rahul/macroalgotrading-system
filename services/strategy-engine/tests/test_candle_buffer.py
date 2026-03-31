"""
tests/test_candle_buffer.py
============================
Unit tests for CandleBuffer and BufferRegistry.

Covers:
  - append() stores candles, increments total_received
  - ready() returns False below threshold, True at/above
  - size property tracks count correctly
  - maxsize evicts oldest candle when full
  - to_dataframe() returns correct shape and numeric types
  - DataFrame cache invalidates after new append
  - latest property returns most recent candle
  - BufferRegistry returns same instance for same pair
  - BufferRegistry creates separate instances for different pairs
  - Thread safety — concurrent appends from multiple threads
"""

import sys
import os
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from engine.candle_buffer import CandleBuffer, BufferRegistry
from tests.helpers import make_candle, make_candle_series


class TestCandleBufferBasic(unittest.TestCase):

    def setUp(self):
        self.buf = CandleBuffer(symbol="BTCUSDT", interval="4h", max_size=10)

    def test_empty_buffer_size_zero(self):
        self.assertEqual(self.buf.size, 0)

    def test_empty_buffer_not_ready(self):
        self.assertFalse(self.buf.ready(1))

    def test_latest_is_none_when_empty(self):
        self.assertIsNone(self.buf.latest)

    def test_append_increments_size(self):
        self.buf.append(make_candle(close=50000))
        self.assertEqual(self.buf.size, 1)

    def test_append_increments_total_received(self):
        self.buf.append(make_candle())
        self.buf.append(make_candle())
        self.assertEqual(self.buf.total_received, 2)

    def test_ready_false_below_threshold(self):
        for _ in range(4):
            self.buf.append(make_candle())
        self.assertFalse(self.buf.ready(5))

    def test_ready_true_at_threshold(self):
        for _ in range(5):
            self.buf.append(make_candle())
        self.assertTrue(self.buf.ready(5))

    def test_ready_true_above_threshold(self):
        for _ in range(8):
            self.buf.append(make_candle())
        self.assertTrue(self.buf.ready(5))

    def test_latest_returns_most_recent(self):
        self.buf.append(make_candle(close=50000))
        self.buf.append(make_candle(close=51000))
        self.assertEqual(self.buf.latest["close"], 51000)

    def test_maxsize_evicts_oldest(self):
        # Fill to max (10)
        for i in range(10):
            self.buf.append(make_candle(close=float(i)))
        # Add one more — oldest (close=0) should be evicted
        self.buf.append(make_candle(close=99.0))
        self.assertEqual(self.buf.size, 10)
        df = self.buf.to_dataframe()
        # close=0 should no longer be present
        self.assertNotIn(0.0, df["close"].tolist())
        # close=99 should be the last
        self.assertAlmostEqual(df["close"].iloc[-1], 99.0)


class TestCandleBufferDataFrame(unittest.TestCase):

    def setUp(self):
        self.buf = CandleBuffer("BTCUSDT", "4h", max_size=50)
        candles = make_candle_series(20)
        for c in candles:
            self.buf.append(c)

    def test_dataframe_shape(self):
        df = self.buf.to_dataframe()
        self.assertEqual(len(df), 20)

    def test_dataframe_has_ohlcv_columns(self):
        df = self.buf.to_dataframe()
        for col in ["open", "high", "low", "close", "volume"]:
            self.assertIn(col, df.columns, f"Missing column: {col}")

    def test_dataframe_close_is_numeric(self):
        import pandas as pd
        df = self.buf.to_dataframe()
        self.assertTrue(pd.api.types.is_numeric_dtype(df["close"]))

    def test_dataframe_newest_is_last_row(self):
        candles = make_candle_series(5, start_price=60000)
        buf = CandleBuffer("BTCUSDT", "1m", max_size=10)
        for c in candles:
            buf.append(c)
        df = buf.to_dataframe()
        # Last candle's close should match latest
        self.assertAlmostEqual(df["close"].iloc[-1], buf.latest["close"])

    def test_dataframe_cache_invalidated_after_append(self):
        df1 = self.buf.to_dataframe()
        self.buf.append(make_candle(close=99999.0))
        df2 = self.buf.to_dataframe()
        # New dataframe should have one more row
        self.assertEqual(len(df2), len(df1) + 1)
        self.assertAlmostEqual(df2["close"].iloc[-1], 99999.0)

    def test_empty_dataframe_returns_empty(self):
        buf = CandleBuffer("BTCUSDT", "1m")
        df = buf.to_dataframe()
        self.assertEqual(len(df), 0)


class TestCandleBufferThreadSafety(unittest.TestCase):

    def test_concurrent_appends(self):
        """Multiple threads appending simultaneously should not corrupt size."""
        buf    = CandleBuffer("BTCUSDT", "1m", max_size=1000)
        n      = 200
        errors = []

        def worker():
            try:
                for _ in range(n):
                    buf.append(make_candle())
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(5)]
        for t in threads: t.start()
        for t in threads: t.join()

        self.assertEqual(len(errors), 0, f"Thread errors: {errors}")
        self.assertEqual(buf.total_received, 5 * n)

    def test_read_during_write(self):
        """to_dataframe() during concurrent appends should not raise."""
        buf    = CandleBuffer("BTCUSDT", "1m", max_size=500)
        errors = []

        def writer():
            for _ in range(100):
                buf.append(make_candle())

        def reader():
            for _ in range(50):
                try:
                    buf.to_dataframe()
                except Exception as e:
                    errors.append(e)

        threads = (
            [threading.Thread(target=writer) for _ in range(3)] +
            [threading.Thread(target=reader) for _ in range(2)]
        )
        for t in threads: t.start()
        for t in threads: t.join()

        self.assertEqual(len(errors), 0, f"Read errors: {errors}")


class TestBufferRegistry(unittest.TestCase):

    def setUp(self):
        self.registry = BufferRegistry()

    def test_get_or_create_returns_buffer(self):
        buf = self.registry.get_or_create("BTCUSDT", "1m")
        self.assertIsInstance(buf, CandleBuffer)

    def test_same_pair_returns_same_instance(self):
        buf1 = self.registry.get_or_create("BTCUSDT", "1m")
        buf2 = self.registry.get_or_create("BTCUSDT", "1m")
        self.assertIs(buf1, buf2)

    def test_different_pairs_return_different_instances(self):
        buf1 = self.registry.get_or_create("BTCUSDT", "1m")
        buf2 = self.registry.get_or_create("ETHUSDT", "1m")
        self.assertIsNot(buf1, buf2)

    def test_different_intervals_return_different_instances(self):
        buf1 = self.registry.get_or_create("BTCUSDT", "1m")
        buf2 = self.registry.get_or_create("BTCUSDT", "4h")
        self.assertIsNot(buf1, buf2)

    def test_get_returns_none_for_unknown_pair(self):
        result = self.registry.get("XRPUSDT", "1m")
        self.assertIsNone(result)

    def test_get_returns_buffer_after_create(self):
        self.registry.get_or_create("BTCUSDT", "4h")
        buf = self.registry.get("BTCUSDT", "4h")
        self.assertIsNotNone(buf)

    def test_stats_returns_dict(self):
        self.registry.get_or_create("BTCUSDT", "1m")
        stats = self.registry.stats()
        self.assertIn("BTCUSDT_1m", stats)

    def test_all_pairs_returns_registered_pairs(self):
        self.registry.get_or_create("BTCUSDT", "1m")
        self.registry.get_or_create("ETHUSDT", "4h")
        pairs = self.registry.all_pairs()
        self.assertIn(("BTCUSDT", "1m"), pairs)
        self.assertIn(("ETHUSDT", "4h"), pairs)


if __name__ == "__main__":
    unittest.main(verbosity=2)
