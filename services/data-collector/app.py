import json
import redis
import logging
import signal
import sys
import threading
from datetime import datetime
from config import REDIS_HOST, REDIS_PORT, SYMBOLS
from database import DatabaseManager
from buffer_manager import SymbolBufferedManager

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DataCollector:
    def __init__(self):
        self.redis = redis.Redis(
            host=REDIS_HOST, 
            port=REDIS_PORT, 
            decode_responses=True,
            socket_connect_timeout=5,
            retry_on_timeout=True
        )
        self.db = DatabaseManager()
        self.buffer_manager = SymbolBufferedManager(self.db)
        self.is_running = True
        
        logger.info("🚀 Data Collector initialized")
    
    def handle_strategy_decision(self, message):
        """Handle strategy decision messages"""
        try:
            data = json.loads(message['data'])
            
            # Validate required fields
            symbol = data.get('symbol')
            session_id = data.get('session_id')
            
            if not symbol or not session_id:
                logger.warning(f"⚠️ Invalid strategy data: missing symbol or session_id")
                return
            
            # Convert to database format
            db_record = (
                session_id,
                datetime.fromisoformat(data['timestamp'].replace('Z', '+00:00')),
                symbol,
                data.get('price'), data.get('volatility'), data.get('buy_volume'),
                data.get('sell_volume'), data.get('buysell_ratio'), data.get('cvd'),
                data.get('delta'), data.get('volume_spike'), data.get('imbalance_score'),
                data.get('tps'), data.get('vps'), data.get('large_market_order_side'),
                data.get('large_market_order_qty'), data.get('large_limit_order_side'),
                data.get('large_limit_order_qty'), data.get('spread'), data.get('spread_vol_ratio'),
                data.get('vwap_slope'), data.get('micro_momentum'), data.get('micro_momentum_slope'),
                data.get('orderbook_pressure'), data.get('depth_ratio'), data.get('delta_spike'),
                data.get('bid_slope'), data.get('ask_slope'), data.get('trade_imbalance'),
                data.get('cluster'), json.dumps(data.get('rl_output_raw', [])),
                data.get('strategy_version', 'unknown'), data.get('processing_latency_ms', 0)
            )
            
            # Add to symbol-specific buffer
            self.buffer_manager.add_strategy_decision(symbol, db_record)
            
        except json.JSONDecodeError as e:
            logger.error(f"❌ JSON decode error in strategy decision: {e}")
        except Exception as e:
            logger.error(f"❌ Error processing strategy decision: {e}")
    
    def handle_trade_outcome(self, message):
        """Handle trade outcome messages"""
        try:
            data = json.loads(message['data'])
            
            # Validate required fields
            symbol = data.get('symbol')
            session_id = data.get('session_id')
            
            if not symbol or not session_id:
                logger.warning(f"⚠️ Invalid trade data: missing symbol or session_id")
                return
            
            # Calculate slippage if possible
            intended_price = data.get('intended_entry_price')
            actual_price = data.get('actual_entry_price')
            entry_slippage = 0
            if intended_price and actual_price:
                entry_slippage = actual_price - intended_price
            
            # Convert to database format
            db_record = (
                session_id,
                symbol,
                intended_price,
                actual_price,
                entry_slippage,
                data.get('side'),
                data.get('quantity'),
                data.get('stop_loss_price'),
                data.get('take_profit_price'),
                data.get('actual_sl_price'),
                data.get('actual_tp_price'),
                data.get('exit_type'),
                data.get('exit_price'),
                datetime.fromisoformat(data['exit_timestamp'].replace('Z', '+00:00')) if data.get('exit_timestamp') else None,
                data.get('trade_duration_seconds'),
                data.get('realized_pnl'),
                data.get('pnl_percentage'),
                json.dumps(data.get('order_ids', [])),
                data.get('error_messages', '')
            )
            
            # Add to symbol-specific buffer
            self.buffer_manager.add_trade_outcome(symbol, db_record)
            
        except json.JSONDecodeError as e:
            logger.error(f"❌ JSON decode error in trade outcome: {e}")
        except Exception as e:
            logger.error(f"❌ Error processing trade outcome: {e}")
    
    def run(self):
        """Main execution loop"""
        try:
            # Start background flusher
            flusher_thread = threading.Thread(target=self.buffer_manager.background_flusher, daemon=True)
            flusher_thread.start()
            logger.info("✅ Background flusher started")
            
            # Subscribe to data channels
            pubsub = self.redis.pubsub()
            pubsub.subscribe(
                data_strategy_decisions=self.handle_strategy_decision,
                data_trade_outcomes=self.handle_trade_outcome
            )
            
            logger.info("👂 Listening for data messages...")
            logger.info("   📊 data_strategy_decisions")
            logger.info("   💰 data_trade_outcomes")
            
            # Handle messages
            for message in pubsub.listen():
                if not self.is_running:
                    break
                    
                if message['type'] == 'message':
                    # Handled by callbacks above
                    pass
                    
        except Exception as e:
            logger.error(f"💥 Fatal error in data collector: {e}")
        finally:
            self.stop()
    
    def stop(self):
        """Clean shutdown"""
        logger.info("🛑 Stopping data collector...")
        self.is_running = False
        self.buffer_manager.stop()
        self.db.close()
        logger.info("✅ Data collector stopped gracefully")

def signal_handler(signum, frame):
    """Handle shutdown signals"""
    print("\n🛑 Received shutdown signal...")
    sys.exit(0)

if __name__ == "__main__":
    # Register signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    collector = DataCollector()
    try:
        collector.run()
    except Exception as e:
        logger.error(f"💥 Failed to start data collector: {e}")
        collector.stop()
        sys.exit(1)