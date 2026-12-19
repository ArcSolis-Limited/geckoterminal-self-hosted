-- GeckoTerminal Self-Hosted Database Schema

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- Candles table (OHLCV data)
CREATE TABLE IF NOT EXISTS candles (
    id SERIAL PRIMARY KEY,
    chain VARCHAR(50) NOT NULL,
    pool VARCHAR(66) NOT NULL,
    resolution INTEGER NOT NULL DEFAULT 5,
    timestamp BIGINT NOT NULL,
    open NUMERIC(78, 18) NOT NULL,
    high NUMERIC(78, 18) NOT NULL,
    low NUMERIC(78, 18) NOT NULL,
    close NUMERIC(78, 18) NOT NULL,
    volume NUMERIC(78, 18) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Create indexes for candle queries
CREATE INDEX IF NOT EXISTS idx_candles_chain_pool ON candles(chain, pool);
CREATE INDEX IF NOT EXISTS idx_candles_chain_pool_res_time ON candles(chain, pool, resolution, timestamp DESC);

-- Add unique constraint for candle deduplication
CREATE UNIQUE INDEX IF NOT EXISTS idx_candles_unique ON candles(chain, pool, resolution, timestamp);

-- Trades table
CREATE TABLE IF NOT EXISTS trades (
    id VARCHAR(128) PRIMARY KEY,
    chain VARCHAR(50) NOT NULL,
    pool VARCHAR(66) NOT NULL,
    timestamp BIGINT NOT NULL,
    side VARCHAR(10) NOT NULL,
    tx_hash VARCHAR(66) NOT NULL,
    amount NUMERIC(78, 18),
    usd NUMERIC(78, 18),
    token_price NUMERIC(78, 18),
    maker VARCHAR(66),
    created_at TIMESTAMP DEFAULT NOW()
);

-- Create indexes for trade queries
CREATE INDEX IF NOT EXISTS idx_trades_chain_pool ON trades(chain, pool, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_trades_hash ON trades(tx_hash);

-- Pools table (cached pool info)
CREATE TABLE IF NOT EXISTS pools (
    pool VARCHAR(66) PRIMARY KEY,
    chain VARCHAR(50) NOT NULL,
    base_token VARCHAR(66),
    quote_token VARCHAR(66),
    name VARCHAR(200),
    price NUMERIC(78, 18),
    liquidity NUMERIC(78, 18),
    market_cap NUMERIC(78, 18),
    fdv NUMERIC(78, 18),
    volume_24h NUMERIC(78, 18),
    txns_24h INTEGER,
    fee VARCHAR(20),
    dex_id VARCHAR(50),
    image_url TEXT,
    updated_at TIMESTAMP DEFAULT NOW(),
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pools_chain ON pools(chain);
CREATE INDEX IF NOT EXISTS idx_pools_base ON pools(base_token);
CREATE INDEX IF NOT EXISTS idx_pools_quote ON pools(quote_token);
CREATE INDEX IF NOT EXISTS idx_pools_created ON pools(created_at DESC);

-- Last sync tracking
CREATE TABLE IF NOT EXISTS sync_status (
    chain VARCHAR(50) PRIMARY KEY,
    last_candle_sync TIMESTAMP,
    last_trade_sync TIMESTAMP,
    last_pool_sync TIMESTAMP,
    sync_errors INTEGER DEFAULT 0
);

-- Upsert function for candles
CREATE OR REPLACE FUNCTION upsert_candle(
    p_chain VARCHAR(50),
    p_pool VARCHAR(66),
    p_resolution INTEGER,
    p_timestamp BIGINT,
    p_open NUMERIC(78, 18),
    p_high NUMERIC(78, 18),
    p_low NUMERIC(78, 18),
    p_close NUMERIC(78, 18),
    p_volume NUMERIC(78, 18)
) RETURNS VOID AS $$
BEGIN
    INSERT INTO candles (chain, pool, resolution, timestamp, open, high, low, close, volume, updated_at)
    VALUES (p_chain, p_pool, p_resolution, p_timestamp, p_open, p_high, p_low, p_close, p_volume, NOW())
    ON CONFLICT DO NOTHING;
END;
$$ LANGUAGE plpgsql;

-- Cleanup old data (keep 30 days of candles, 7 days of trades)
CREATE OR REPLACE FUNCTION cleanup_old_data() RETURNS VOID AS $$
BEGIN
    DELETE FROM candles WHERE created_at < NOW() - INTERVAL '30 days';
    DELETE FROM trades WHERE created_at < NOW() - INTERVAL '7 days';
END;
$$ LANGUAGE plpgsql;
