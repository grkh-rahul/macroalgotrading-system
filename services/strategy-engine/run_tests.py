"""
run_tests.py
=============
Run the complete strategy-engine test suite.

Usage
-----
    python run_tests.py           # run all tests
    python run_tests.py -v        # verbose (show each test name)
    python run_tests.py signal    # run only tests matching "signal"
"""

import sys
import os
import unittest

# Ensure project root is on path
ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

MODULES = [
    "tests.test_signal",
    "tests.test_candle_buffer",
    "tests.test_feature_engine",
    "tests.test_signal_validator",
    "tests.test_strategy_ema_crossover_v1",
    "tests.test_integration",
    "tests.test_order_publisher",
]


def run(filter_str=None, verbosity=1):
    loader = unittest.TestLoader()
    suite  = unittest.TestSuite()

    for module_name in MODULES:
        try:
            module = __import__(module_name, fromlist=[""])
            tests  = loader.loadTestsFromModule(module)

            if filter_str:
                # Only include tests whose name contains the filter string
                filtered = unittest.TestSuite()
                for test in tests:
                    for case in test:
                        if filter_str.lower() in str(case).lower():
                            filtered.addTest(case)
                suite.addTests(filtered)
            else:
                suite.addTests(tests)

        except Exception as e:
            print(f"❌ Could not load {module_name}: {e}")
            import traceback
            traceback.print_exc()

    runner = unittest.TextTestRunner(verbosity=verbosity, stream=sys.stdout)
    result = runner.run(suite)

    print()
    print("=" * 60)
    total    = result.testsRun
    failures = len(result.failures)
    errors   = len(result.errors)
    skipped  = len(result.skipped)
    passed   = total - failures - errors - skipped

    print(f"  Total:   {total}")
    print(f"  ✅ Pass:  {passed}")
    if failures: print(f"  ❌ Fail:  {failures}")
    if errors:   print(f"  💥 Error: {errors}")
    if skipped:  print(f"  ⏭  Skip:  {skipped}")
    print("=" * 60)

    if result.failures:
        print("\nFAILURES:")
        for test, traceback in result.failures:
            print(f"\n  {test}")
            print(f"  {traceback}")

    if result.errors:
        print("\nERRORS:")
        for test, traceback in result.errors:
            print(f"\n  {test}")
            print(f"  {traceback}")

    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    filter_str = None
    verbosity  = 1

    for arg in sys.argv[1:]:
        if arg == "-v":
            verbosity = 2
        else:
            filter_str = arg

    sys.exit(run(filter_str=filter_str, verbosity=verbosity))