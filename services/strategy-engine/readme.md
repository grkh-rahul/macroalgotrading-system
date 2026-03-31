# Full suite
python run_tests.py

# Verbose — shows every individual test name
python run_tests.py -v

# Run only tests matching a keyword
python run_tests.py signal       # only Signal tests
python run_tests.py validator    # only SignalValidator tests
python run_tests.py crossover    # only EmaCrossoverV1 tests
python run_tests.py integration  # only integration tests