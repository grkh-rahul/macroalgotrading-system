import os

# Redis Configuration
REDIS_HOST = os.getenv('REDIS_HOST', 'redis-broker')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))

# Database Configuration
DB_HOST = os.getenv('DB_HOST', 'postgres-db')
DB_PORT = int(os.getenv('DB_PORT', 5432))
DB_NAME = os.getenv('DB_NAME', 'trading_db')
DB_USER = os.getenv('DB_USER', 'trader')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'password123')

# Data Collection Configuration
BUFFER_SIZE = int(os.getenv('BUFFER_SIZE', '1000'))  # Records per symbol
FLUSH_INTERVAL = int(os.getenv('FLUSH_INTERVAL', '5'))  # Seconds
MAX_RETRIES = int(os.getenv('MAX_RETRIES', '3'))
BATCH_SIZE = int(os.getenv('BATCH_SIZE', '100'))

# Symbols to monitor
SYMBOLS = os.getenv('TRADING_SYMBOLS', 'BTCUSDT,ETHUSDT,SOLUSDT').split(',')