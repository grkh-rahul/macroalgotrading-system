import threading
import time
import logging
from collections import defaultdict, deque
from datetime import datetime
from config import BUFFER_SIZE, FLUSH_INTERVAL, BATCH_SIZE, SYMBOLS

logger = logging.getLogger(__name__)

class SymbolBufferedManager:
    """
    Manages separate buffers for each symbol to handle data bursts efficiently
    """
    
    def __init__(self, db_manager):
        self.db = db_manager
        self.buffers = {
            'strategy': defaultdict(lambda: deque(maxlen=BUFFER_SIZE)),
            'trade': defaultdict(lambda: deque(maxlen=BUFFER_SIZE))
        }
        self.buffer_locks = {
            'strategy': defaultdict(threading.Lock),
            'trade': defaultdict(threading.Lock)
        }
        self.flush_interval = FLUSH_INTERVAL
        self.batch_size = BATCH_SIZE
        self.is_running = True
        
        # Statistics
        self.stats = {
            'strategy_received': 0,
            'trade_received': 0,
            'strategy_flushed': 0,
            'trade_flushed': 0,
            'last_flush': datetime.now()
        }
        self.stats_lock = threading.Lock()
    
    def add_strategy_decision(self, symbol, data):
        """Add strategy decision to symbol-specific buffer"""
        with self.buffer_locks['strategy'][symbol]:
            self.buffers['strategy'][symbol].append(data)
        
        with self.stats_lock:
            self.stats['strategy_received'] += 1
        
        # Auto-flush if buffer reaches batch size
        if len(self.buffers['strategy'][symbol]) >= self.batch_size:
            self.flush_symbol_strategy(symbol)
    
    def add_trade_outcome(self, symbol, data):
        """Add trade outcome to symbol-specific buffer"""
        with self.buffer_locks['trade'][symbol]:
            self.buffers['trade'][symbol].append(data)
        
        with self.stats_lock:
            self.stats['trade_received'] += 1
        
        # Auto-flush if buffer reaches batch size
        if len(self.buffers['trade'][symbol]) >= self.batch_size:
            self.flush_symbol_trade(symbol)
    
    def flush_symbol_strategy(self, symbol):
        """Flush strategy buffer for a specific symbol"""
        with self.buffer_locks['strategy'][symbol]:
            if not self.buffers['strategy'][symbol]:
                return
            
            records = list(self.buffers['strategy'][symbol])
            self.buffers['strategy'][symbol].clear()
        
        if records:
            try:
                self.db.batch_insert_strategy_decisions(records)
                with self.stats_lock:
                    self.stats['strategy_flushed'] += len(records)
                logger.debug(f"📤 Flushed {len(records)} strategy records for {symbol}")
            except Exception as e:
                logger.error(f"❌ Failed to flush strategy data for {symbol}: {e}")
                # Re-add records to buffer on failure
                with self.buffer_locks['strategy'][symbol]:
                    self.buffers['strategy'][symbol].extend(records)
    
    def flush_symbol_trade(self, symbol):
        """Flush trade buffer for a specific symbol"""
        with self.buffer_locks['trade'][symbol]:
            if not self.buffers['trade'][symbol]:
                return
            
            records = list(self.buffers['trade'][symbol])
            self.buffers['trade'][symbol].clear()
        
        if records:
            try:
                self.db.batch_insert_trade_outcomes(records)
                with self.stats_lock:
                    self.stats['trade_flushed'] += len(records)
                logger.debug(f"📤 Flushed {len(records)} trade records for {symbol}")
            except Exception as e:
                logger.error(f"❌ Failed to flush trade data for {symbol}: {e}")
                # Re-add records to buffer on failure
                with self.buffer_locks['trade'][symbol]:
                    self.buffers['trade'][symbol].extend(records)
    
    def flush_all(self):
        """Flush all buffers for all symbols"""
        logger.info("🔄 Flushing all buffers...")
        
        for symbol in list(self.buffers['strategy'].keys()):
            self.flush_symbol_strategy(symbol)
        
        for symbol in list(self.buffers['trade'].keys()):
            self.flush_symbol_trade(symbol)
        
        with self.stats_lock:
            self.stats['last_flush'] = datetime.now()
    
    def background_flusher(self):
        """Background thread that periodically flushes buffers"""
        while self.is_running:
            time.sleep(self.flush_interval)
            self.flush_all()
            
            # Log statistics periodically
            with self.stats_lock:
                if self.stats['strategy_received'] > 0 or self.stats['trade_received'] > 0:
                    logger.info(
                        f"📊 Data Stats - Strategy: {self.stats['strategy_received']} received, "
                        f"{self.stats['strategy_flushed']} flushed | "
                        f"Trade: {self.stats['trade_received']} received, "
                        f"{self.stats['trade_flushed']} flushed"
                    )
    
    def get_stats(self):
        """Get current statistics"""
        with self.stats_lock:
            return self.stats.copy()
    
    def stop(self):
        """Stop the buffer manager"""
        self.is_running = False
        self.flush_all()  # Final flush
        logger.info("✅ Buffer manager stopped")