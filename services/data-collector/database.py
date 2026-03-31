import psycopg2
import logging
from config import DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD

logger = logging.getLogger(__name__)

class DatabaseManager:
    def __init__(self):
        self.conn = None
        self.connect()
        self.create_tables()
    
    def connect(self):
        """Establish database connection with retry logic"""
        max_retries = 3
        for attempt in range(max_retries):
            try:
                self.conn = psycopg2.connect(
                    host=DB_HOST,
                    port=DB_PORT,
                    dbname=DB_NAME,
                    user=DB_USER,
                    password=DB_PASSWORD,
                    connect_timeout=5
                )
                logger.info("✅ Connected to PostgreSQL database")
                return
            except Exception as e:
                logger.warning(f"⚠️ Database connection attempt {attempt + 1} failed: {e}")
                if attempt == max_retries - 1:
                    raise
                import time
                time.sleep(2 ** attempt)  # Exponential backoff
    
    def create_tables(self):
        """Create required tables if they don't exist"""
        try:
            with self.conn.cursor() as cursor:
                # Strategy Decisions Table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS strategy_decisions (
                        session_id VARCHAR(100) PRIMARY KEY,
                        timestamp TIMESTAMPTZ NOT NULL,
                        symbol VARCHAR(20) NOT NULL,
                        
                        -- Market Features
                        price FLOAT,
                        volatility FLOAT,
                        buy_volume FLOAT,
                        sell_volume FLOAT,
                        buysell_ratio FLOAT,
                        cvd FLOAT,
                        delta FLOAT,
                        volume_spike FLOAT,
                        imbalance_score FLOAT,
                        tps FLOAT,
                        vps FLOAT,
                        large_market_order_side FLOAT,
                        large_market_order_qty FLOAT,
                        large_limit_order_side FLOAT,
                        large_limit_order_qty FLOAT,
                        spread FLOAT,
                        spread_vol_ratio FLOAT,
                        vwap_slope FLOAT,
                        micro_momentum FLOAT,
                        micro_momentum_slope FLOAT,
                        orderbook_pressure FLOAT,
                        depth_ratio FLOAT,
                        delta_spike FLOAT,
                        bid_slope FLOAT,
                        ask_slope FLOAT,
                        trade_imbalance FLOAT,
                        
                        -- RL System
                        cluster INTEGER,
                        rl_output_raw JSONB,
                        
                        -- Metadata
                        strategy_version VARCHAR(50),
                        processing_latency_ms INTEGER,
                        
                        -- Indexes for performance
                        CONSTRAINT fk_session_id UNIQUE (session_id)
                    );
                    
                    CREATE INDEX IF NOT EXISTS idx_strategy_symbol_time 
                    ON strategy_decisions (symbol, timestamp);
                    
                    CREATE INDEX IF NOT EXISTS idx_strategy_cluster 
                    ON strategy_decisions (cluster);
                """)
                
                # Trade Outcomes Table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS trade_outcomes (
                        session_id VARCHAR(100) PRIMARY KEY,
                        symbol VARCHAR(20) NOT NULL,
                        
                        -- Trade Execution
                        intended_entry_price FLOAT,
                        actual_entry_price FLOAT,
                        entry_slippage FLOAT,
                        side VARCHAR(10),
                        quantity FLOAT,
                        
                        -- Risk Management
                        stop_loss_price FLOAT,
                        take_profit_price FLOAT,
                        actual_sl_price FLOAT,
                        actual_tp_price FLOAT,
                        
                        -- Exit Information
                        exit_type VARCHAR(20),
                        exit_price FLOAT,
                        exit_timestamp TIMESTAMPTZ,
                        trade_duration_seconds INTEGER,
                        
                        -- Performance
                        realized_pnl FLOAT,
                        pnl_percentage FLOAT,
                        
                        -- Metadata
                        order_ids JSONB,
                        error_messages TEXT,
                        
                        -- Indexes for performance
                        CONSTRAINT fk_trade_session_id UNIQUE (session_id),
                        FOREIGN KEY (session_id) REFERENCES strategy_decisions(session_id)
                    );
                    
                    CREATE INDEX IF NOT EXISTS idx_trade_symbol_time 
                    ON trade_outcomes (symbol, exit_timestamp);
                    
                    CREATE INDEX IF NOT EXISTS idx_trade_side 
                    ON trade_outcomes (side);
                    
                    CREATE INDEX IF NOT EXISTS idx_trade_exit_type 
                    ON trade_outcomes (exit_type);
                """)
                
                self.conn.commit()
                logger.info("✅ Database tables created/verified")
                
        except Exception as e:
            logger.error(f"❌ Error creating tables: {e}")
            self.conn.rollback()
            raise
    
    def batch_insert_strategy_decisions(self, records):
        """Batch insert strategy decisions"""
        if not records:
            return
            
        try:
            with self.conn.cursor() as cursor:
                # Use executemany for batch insertion
                insert_query = """
                    INSERT INTO strategy_decisions (
                        session_id, timestamp, symbol, price, volatility, buy_volume,
                        sell_volume, buysell_ratio, cvd, delta, volume_spike, imbalance_score,
                        tps, vps, large_market_order_side, large_market_order_qty,
                        large_limit_order_side, large_limit_order_qty, spread, spread_vol_ratio,
                        vwap_slope, micro_momentum, micro_momentum_slope, orderbook_pressure,
                        depth_ratio, delta_spike, bid_slope, ask_slope, trade_imbalance,
                        cluster, rl_output_raw, strategy_version, processing_latency_ms
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (session_id) DO NOTHING
                """
                
                cursor.executemany(insert_query, records)
                self.conn.commit()
                logger.info(f"📥 Inserted {len(records)} strategy decisions")
                
        except Exception as e:
            logger.error(f"❌ Error inserting strategy decisions: {e}")
            self.conn.rollback()
            raise
    
    def batch_insert_trade_outcomes(self, records):
        """Batch insert trade outcomes"""
        if not records:
            return
            
        try:
            with self.conn.cursor() as cursor:
                insert_query = """
                    INSERT INTO trade_outcomes (
                        session_id, symbol, intended_entry_price, actual_entry_price,
                        entry_slippage, side, quantity, stop_loss_price, take_profit_price,
                        actual_sl_price, actual_tp_price, exit_type, exit_price,
                        exit_timestamp, trade_duration_seconds, realized_pnl,
                        pnl_percentage, order_ids, error_messages
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (session_id) DO NOTHING
                """
                
                cursor.executemany(insert_query, records)
                self.conn.commit()
                logger.info(f"📥 Inserted {len(records)} trade outcomes")
                
        except Exception as e:
            logger.error(f"❌ Error inserting trade outcomes: {e}")
            self.conn.rollback()
            raise
    
    def close(self):
        """Close database connection"""
        if self.conn:
            self.conn.close()
            logger.info("✅ Database connection closed")